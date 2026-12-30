//! `gitaly.ObjectPoolService`: object pools, reduced to what GitLab's bookkeeping needs.
//!
//! On a Gitaly disk, a pool (`@pools/ab/cd/<sha256>.git`) holds the objects a fork network
//! shares, and each member borrows them through `objects/info/alternates`. In walgit every
//! repository is a self-contained set of packs in the bucket, so sharing buys nothing, and a
//! member that depended on another repository's objects would break the "one prefix is one
//! repository" invariant. Still, GitLab drives pools through a state machine
//! (`PoolRepository`: none → scheduled → ready → obsolete, `ObjectPool::{Create,Join,Destroy}
//! Worker`, `Projects::GitDeduplicationService`) that must see every step succeed, and it checks
//! `object_pool.exists?` (RepositoryExists on the pool path) when reinitializing. So:
//!
//! * **Pools are real walgit repositories** at their `@pools/...` path (walgit id
//!   `pools/<hex>`). `CreateObjectPool` creates one and fills it from the origin;
//!   `FetchIntoObjectPool` refreshes it. Like Gitaly's `FetchFromOrigin`, the origin's refs land
//!   under `refs/remotes/origin/*` (pruned), with the objects they need. This costs one extra
//!   copy of the origin per pool in the bucket; it keeps pools inspectable (`RepositoryExists`,
//!   `RepositorySize`, ref listing) exactly where GitLab expects them.
//! * **Members never borrow objects.** `LinkRepositoryToObjectPool` only records the pool's
//!   relative path in a small object next to the member's manifest (`gitaly/object-pool` under
//!   its store prefix, removed with the repository), so `GetObjectPool` can answer like Gitaly
//!   reading `objects/info/alternates`. `DisconnectGitAlternates` deletes that record; there is
//!   nothing to copy back because the member already holds all its objects.
//! * `GetObjectPool` returns the recorded pool while that pool exists, otherwise an empty
//!   response (Gitaly's answer for a repository without alternates).
//! * `DeleteObjectPool` deletes the pool repository; a missing pool succeeds (as in Gitaly).
//!
//! No GitLab hooks run: pool updates are internal, as in Gitaly.

use std::sync::{Arc, LazyLock};

use gitaly_proto::object_pool_service_server::ObjectPoolService;
use gitaly_proto::{
    CreateObjectPoolRequest, CreateObjectPoolResponse, DeleteObjectPoolRequest,
    DeleteObjectPoolResponse, DisconnectGitAlternatesRequest, DisconnectGitAlternatesResponse,
    FetchIntoObjectPoolRequest, FetchIntoObjectPoolResponse, GetObjectPoolRequest,
    GetObjectPoolResponse, LinkRepositoryToObjectPoolRequest, LinkRepositoryToObjectPoolResponse,
    ObjectPool, Repository,
};
use regex::Regex;
use tonic::{Request, Response, Status};
use walgit_git::ObjectFormat;
use walgit_store::{ObjectStore, ObjectStoreExt, PutMode};
use walgit_wal::WalError;

use crate::git::{self, GitDir};
use crate::state::{AppState, OpenRepo, RepoRef, wal_status};
use crate::write::{self, Scratch, Update};

/// Key (under the member repository's store prefix) recording the pool it is linked to.
pub const POOL_LINK_KEY: &str = crate::sidecar::POOL_LINK;
/// Where a pool keeps its origin's refs (Gitaly's `git.ObjectPoolRefNamespace`).
const POOL_REF_NAMESPACE: &str = "refs/remotes/origin/";

const INVALID_POOL_DIR: &str = "invalid object pool directory";
const INVALID_POOL_REPOSITORY: &str = "object pool is not a valid git repository";

static RAILS_POOL: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"@pools/([0-9a-f]{2})/([0-9a-f]{2})/([0-9a-f]{64})\.git$").ok());
static PRAEFECT_POOL: LazyLock<Option<Regex>> =
    LazyLock::new(|| Regex::new(r"@cluster/pools/[0-9a-f]{2}/[0-9a-f]{2}/[0-9]+$").ok());

/// Gitaly's `storage.IsPoolRepository`.
pub fn is_pool_path(relative_path: &str) -> bool {
    let rails = RAILS_POOL
        .as_ref()
        .and_then(|r| r.captures(relative_path))
        .is_some_and(|c| {
            let (a, b, hex) = (&c[1], &c[2], &c[3]);
            hex.starts_with(&format!("{a}{b}"))
        });
    rails
        || PRAEFECT_POOL
            .as_ref()
            .is_some_and(|r| r.is_match(relative_path))
}

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }

    /// The pool repository of a request, validated like Gitaly's `ExtractPool` +
    /// `IsPoolRepository` (no I/O).
    fn pool_ref(&self, pool: Option<&ObjectPool>) -> Result<RepoRef, Status> {
        let repo = pool
            .and_then(|p| p.repository.as_ref())
            .ok_or_else(|| Status::invalid_argument("no object pool repository"))?;
        let r = self.state.resolve(Some(repo))?;
        if !is_pool_path(&repo.relative_path) {
            return Err(Status::invalid_argument(INVALID_POOL_DIR));
        }
        Ok(r)
    }
}

#[tonic::async_trait]
impl ObjectPoolService for Service {
    async fn create_object_pool(
        &self,
        request: Request<CreateObjectPoolRequest>,
    ) -> Result<Response<CreateObjectPoolResponse>, Status> {
        let req = request.into_inner();
        let origin = req
            .origin
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("no origin repository"))?;
        let pool = self.pool_ref(req.object_pool.as_ref())?;
        let origin = self.state.open(Some(origin)).await?;
        let format = object_format(&origin);
        // `Registry::create` hands back a cached handle for an existing repository; the CAS
        // on the manifest still catches a concurrent create on another instance.
        let _lock = pool.storage.lifecycle_lock(&pool.id).await;
        if pool.exists().await? {
            return Err(Status::already_exists(
                "creating object pool: repository exists already",
            ));
        }
        let handle = pool
            .storage
            .registry
            .create(&pool.id, format)
            .await
            .map_err(|e| match e {
                WalError::AlreadyExists => {
                    Status::already_exists("creating object pool: repository exists already")
                }
                other => wal_status(other),
            })?;
        let pool_open = OpenRepo {
            r: pool.clone(),
            handle,
        };
        if let Err(e) = fetch_from_origin(&origin, &pool_open).await {
            // Gitaly creates pools atomically; don't leave a half-filled one behind.
            if let Err(del) = pool.storage.registry.delete(&pool.id).await {
                tracing::warn!(error = %del, pool = %pool.relative_path, "removing failed pool");
            }
            return Err(Status::new(
                e.code(),
                format!("creating object pool: {}", e.message()),
            ));
        }
        Ok(Response::new(CreateObjectPoolResponse {}))
    }

    async fn delete_object_pool(
        &self,
        request: Request<DeleteObjectPoolRequest>,
    ) -> Result<Response<DeleteObjectPoolResponse>, Status> {
        let req = request.into_inner();
        let pool = self.pool_ref(req.object_pool.as_ref())?;
        let _lock = pool.storage.lifecycle_lock(&pool.id).await;
        match pool.storage.registry.delete(&pool.id).await {
            Ok(()) | Err(WalError::NotFound) => Ok(Response::new(DeleteObjectPoolResponse {})),
            Err(e) => Err(Status::internal(format!("remove: {e}"))),
        }
    }

    async fn link_repository_to_object_pool(
        &self,
        request: Request<LinkRepositoryToObjectPoolRequest>,
    ) -> Result<Response<LinkRepositoryToObjectPoolResponse>, Status> {
        let req = request.into_inner();
        let member = self.state.open(req.repository.as_ref()).await?;
        let pool = self.pool_ref(req.object_pool.as_ref())?;
        if !pool.exists().await? {
            return Err(Status::failed_precondition(INVALID_POOL_REPOSITORY));
        }
        member
            .handle
            .store()
            .put_bytes(
                POOL_LINK_KEY,
                pool.relative_path.clone().into_bytes(),
                PutMode::Overwrite,
            )
            .await
            .map_err(|e| Status::internal(format!("recording pool link: {e}")))?;
        Ok(Response::new(LinkRepositoryToObjectPoolResponse {}))
    }

    async fn disconnect_git_alternates(
        &self,
        request: Request<DisconnectGitAlternatesRequest>,
    ) -> Result<Response<DisconnectGitAlternatesResponse>, Status> {
        let req = request.into_inner();
        let member = self.state.open(req.repository.as_ref()).await?;
        match member.handle.store().delete(POOL_LINK_KEY, None).await {
            Ok(()) | Err(walgit_store::StoreError::NotFound { .. }) => {}
            Err(e) => return Err(Status::internal(format!("removing pool link: {e}"))),
        }
        Ok(Response::new(DisconnectGitAlternatesResponse {}))
    }

    async fn fetch_into_object_pool(
        &self,
        request: Request<FetchIntoObjectPoolRequest>,
    ) -> Result<Response<FetchIntoObjectPoolResponse>, Status> {
        let req = request.into_inner();
        let origin = req
            .origin
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("origin is empty"))?;
        let pool_proto = req
            .object_pool
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("object pool is empty"))?;
        let pool_repo = pool_proto.repository.clone().unwrap_or_default();
        if origin.storage_name != pool_repo.storage_name {
            return Err(Status::invalid_argument(
                "origin has different storage than object pool",
            ));
        }
        let pool = self.pool_ref(Some(pool_proto)).map_err(|e| {
            if e.message() == INVALID_POOL_DIR {
                Status::invalid_argument(format!("object pool invalid: {INVALID_POOL_DIR}"))
            } else {
                e
            }
        })?;
        let pool = match pool.open().await {
            Ok(p) => p,
            Err(e) if e.code() == tonic::Code::NotFound => {
                return Err(Status::invalid_argument(format!(
                    "object pool invalid: {INVALID_POOL_REPOSITORY}"
                )));
            }
            Err(e) => return Err(e),
        };
        let origin = self.state.open(Some(origin)).await?;
        fetch_from_origin(&origin, &pool)
            .await
            .map_err(|e| Status::internal(e.message().to_owned()))?;
        Ok(Response::new(FetchIntoObjectPoolResponse {}))
    }

    async fn get_object_pool(
        &self,
        request: Request<GetObjectPoolRequest>,
    ) -> Result<Response<GetObjectPoolResponse>, Status> {
        let req = request.into_inner();
        let member = self.state.open(req.repository.as_ref()).await?;
        let Some(pool_path) = linked_pool(&member).await? else {
            return Ok(Response::new(GetObjectPoolResponse { object_pool: None }));
        };
        let pool_repo = Repository {
            storage_name: member.r.storage.name.clone(),
            relative_path: pool_path,
            ..Repository::default()
        };
        let valid = match self.state.resolve(Some(&pool_repo)) {
            Ok(r) => r.exists().await?,
            Err(_) => false,
        };
        if !valid {
            tracing::warn!(
                relative_path = %member.r.relative_path,
                pool = %pool_repo.relative_path,
                "recorded object pool does not exist"
            );
            return Ok(Response::new(GetObjectPoolResponse { object_pool: None }));
        }
        Ok(Response::new(GetObjectPoolResponse {
            object_pool: Some(ObjectPool {
                repository: Some(pool_repo),
            }),
        }))
    }
}

/// The pool `repo` was linked to, if any.
pub async fn linked_pool(repo: &OpenRepo) -> Result<Option<String>, Status> {
    let got = repo
        .handle
        .store()
        .get_bytes(POOL_LINK_KEY)
        .await
        .map_err(|e| Status::internal(format!("reading pool link: {e}")))?;
    Ok(got
        .map(|(_, body)| String::from_utf8_lossy(&body).trim().to_owned())
        .filter(|p| !p.is_empty()))
}

fn object_format(repo: &OpenRepo) -> ObjectFormat {
    match repo.handle.manifest().object_format.as_str() {
        "sha256" => ObjectFormat::Sha256,
        _ => ObjectFormat::Sha1,
    }
}

/// Gitaly's `FetchFromOrigin`: fetch `+refs/*:refs/remotes/origin/*` from the origin into the
/// pool, pruning refs the origin no longer has, and publish the result in one CAS.
async fn fetch_from_origin(origin: &OpenRepo, pool: &OpenRepo) -> Result<(), Status> {
    pool.read(|pool_dir| async move {
        let scratch = Scratch::new(&pool_dir).await?;
        let target = scratch.git().clone();
        origin
            .read(|origin_dir| async move {
                let out = git::run_raw(
                    &target,
                    [
                        "fetch".as_ref(),
                        "--quiet".as_ref(),
                        "--no-tags".as_ref(),
                        "--no-write-fetch-head".as_ref(),
                        "--no-show-forced-updates".as_ref(),
                        origin_dir.path.as_os_str(),
                        format!("+refs/*:{POOL_REF_NAMESPACE}*").as_ref(),
                    ],
                    None,
                )
                .await?;
                if !out.success() {
                    return Err(Status::internal(format!(
                        "fetch from origin: {}",
                        out.stderr_str()
                    )));
                }
                Ok(())
            })
            .await?;

        let fetched = list_refs(scratch.git()).await?;
        let current = list_refs(&pool_dir).await?;
        let zero = write::zero_oid(pool).await?;
        let mut updates: Vec<Update> = fetched
            .iter()
            .filter(|(name, oid)| current.get(*name) != Some(*oid))
            .map(|(name, oid)| Update {
                name: name.clone(),
                old: None,
                new: oid.clone(),
            })
            .collect();
        updates.extend(
            current
                .keys()
                .filter(|n| n.starts_with(POOL_REF_NAMESPACE) && !fetched.contains_key(*n))
                .map(|name| Update {
                    name: name.clone(),
                    old: None,
                    new: zero.clone(),
                }),
        );
        write::publish(pool, Some(&scratch), updates, Vec::new())
            .await
            .map_err(Status::from)?;
        Ok(())
    })
    .await
}

async fn list_refs(dir: &GitDir) -> Result<std::collections::BTreeMap<String, String>, Status> {
    let out = git::run(dir, ["for-each-ref", "--format=%(objectname) %(refname)"]).await?;
    Ok(String::from_utf8_lossy(&out)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(oid, name)| (name.to_owned(), oid.to_owned()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::is_pool_path;

    #[test]
    fn pool_paths() {
        let hex = "6b86b273ff34fce19d6b804eff5a3f5747ada4eaa22f1d49c01e52ddb7875b4b";
        assert!(is_pool_path(&format!("@pools/6b/86/{hex}.git")));
        assert!(!is_pool_path(&format!("@pools/00/86/{hex}.git")));
        assert!(!is_pool_path(&format!("@hashed/6b/86/{hex}.git")));
        assert!(is_pool_path("@cluster/pools/ab/cd/42"));
        assert!(!is_pool_path("group/project.git"));
    }
}
