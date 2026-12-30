//! `gitaly.PraefectInfoService`: only `RepositoryReplicas` is called by GitLab (the
//! `gitlab:praefect:replicas` rake task). There is no Praefect and no replica here: the bucket
//! is the single source of truth, so the answer is the repository itself as primary, with
//! Gitaly's `CalculateChecksum` value, and no replicas. The other RPCs are `praefect` CLI
//! administration and stay `UNIMPLEMENTED`.

use std::sync::{Arc, LazyLock};

use gitaly_proto::praefect_info_service_server::PraefectInfoService;
use gitaly_proto::repository_replicas_response::RepositoryDetails;
use gitaly_proto::{Repository, RepositoryReplicasRequest, RepositoryReplicasResponse};
use regex::Regex;
use sha1::{Digest, Sha1};
use tonic::{Request, Response, Status};

use walgit_git::RefSnapshotData;

use crate::state::{AppState, OpenRepo};

/// Gitaly's `git.ZeroChecksum`.
pub const ZERO_CHECKSUM: &str = "0000000000000000000000000000000000000000";

static REFS_ALLOWED: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(r"HEAD|(refs/(heads|tags|keep-around|merge-requests|environments|notes)/)").ok()
});

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl PraefectInfoService for Service {
    async fn repository_replicas(
        &self,
        request: Request<RepositoryReplicasRequest>,
    ) -> Result<Response<RepositoryReplicasResponse>, Status> {
        let req = request.into_inner();
        let open = self.state.open(req.repository.as_ref()).await?;
        let checksum = repo_checksum(&open).await?;
        Ok(Response::new(RepositoryReplicasResponse {
            primary: Some(RepositoryDetails {
                repository: Some(Repository {
                    storage_name: open.r.storage.name.clone(),
                    relative_path: open.r.relative_path.clone(),
                    ..Repository::default()
                }),
                checksum,
            }),
            replicas: Vec::new(),
        }))
    }
}

/// Gitaly's repository checksum (`CalculateChecksum`, `RepositoryReplicas`): XOR of the SHA-1
/// of every allowed `git show-ref --head` line, hex-encoded without leading zero bytes (Go's
/// `big.Int`), or [`ZERO_CHECKSUM`] when there is no ref.
///
/// Computed from walgit's ref snapshot, not by running `show-ref`: a refs-only sync has the refs
/// but maybe not the objects, and `show-ref` drops refs whose objects are missing.
pub async fn repo_checksum(open: &OpenRepo) -> Result<String, Status> {
    let o = open.clone();
    open.read_refs(|_| async move {
        let snap = o
            .handle
            .local()
            .refs_arc()
            .map_err(|e| Status::internal(format!("reading refs: {e}")))?;
        Ok(checksum(&snap))
    })
    .await
}

/// [`repo_checksum`] of a snapshot: the lines `show-ref --head` prints for it.
pub fn checksum(snap: &RefSnapshotData) -> String {
    let mut lines = Vec::with_capacity(snap.refs.len() + 1);
    if let Ok(i) = snap
        .refs
        .binary_search_by(|r| r.name.as_str().cmp(snap.head_target.as_str()))
    {
        lines.push(format!("{} HEAD", snap.refs[i].oid));
    }
    lines.extend(snap.refs.iter().map(|r| format!("{} {}", r.oid, r.name)));
    checksum_of(lines.join("\n").as_bytes())
}

fn checksum_of(show_ref: &[u8]) -> String {
    let mut sum = [0u8; 20];
    let mut any = false;
    for line in show_ref.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
        let allowed = REFS_ALLOWED
            .as_ref()
            .is_some_and(|r| r.is_match(&String::from_utf8_lossy(line)));
        if !allowed {
            continue;
        }
        any = true;
        for (s, h) in sum.iter_mut().zip(Sha1::digest(line)) {
            *s ^= h;
        }
    }
    let trimmed: &[u8] = match sum.iter().position(|b| *b != 0) {
        Some(i) if any => &sum[i..],
        _ => return ZERO_CHECKSUM.to_owned(),
    };
    hex::encode(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_matches_gitaly_definition() {
        assert_eq!(checksum_of(b""), ZERO_CHECKSUM);
        let line = b"1e292f8fedd741b75372e19097c76d327140c312 refs/heads/main";
        let single = hex::encode(Sha1::digest(line));
        assert_eq!(checksum_of(&[line.as_slice(), b"\n"].concat()), single);
        // Ignored refs don't count; two identical lines cancel out.
        let ignored = b"1e292f8fedd741b75372e19097c76d327140c312 refs/pipelines/1\n";
        assert_eq!(
            checksum_of(&[line.as_slice(), b"\n", ignored].concat()),
            single
        );
        assert_eq!(
            checksum_of(&[line.as_slice(), b"\n", line, b"\n"].concat()),
            ZERO_CHECKSUM
        );
    }
}
