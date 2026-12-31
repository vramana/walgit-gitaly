//! Seeded random sequences of operations on a few repository paths, served by two instances
//! over one bucket, with store faults (every kind, at a random write; delayed requests that
//! land after their sender gave up), cancellations at a random moment, identical retries,
//! reads that cache handles, and restarts that keep the cache. After every step the touched
//! path is judged from the bucket alone (a server with an empty cache), against a model built
//! only from those judgements:
//!
//! - A: the repository, if it exists, opens and passes a full fsck;
//! - B and C: an acknowledged operation's result is there exactly; an unacknowledged one is
//!   either fully there or not at all.
//!
//! The design these sequences exercise is model-checked in `spec/lifecycle.spock`.
//! `WALGIT_SEEDS=1,2,3` (comma-separated) and `WALGIT_STEPS` override the defaults; a failure
//! prints the seed and the step. Seed 4 caught a tombstone acknowledged but never stored.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use gitaly_proto::operation_service_client::OperationServiceClient;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_gitaly::state::Storage;
use walgit_store::DynStore;

use common::lossy::{DELAY_MS, Fault, Lossy};
use common::{TestServer, hashed_path, repo, seed};

type Refs = BTreeMap<String, String>;
/// A path's state in the bucket: absent, or these refs.
type State = Option<Refs>;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap()
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// Source variants: related histories, so later copies are incremental.
const VARIANTS: [&str; 4] = [
    "echo a > a && git add a && git commit -q -m one\n",
    "echo a > a && git add a && git commit -q -m one\ngit branch b1\necho b > b && git add b && git commit -q -m two\n",
    "echo a > a && git add a && git commit -q -m one\ngit branch b1\necho b > b && git add b && git commit -q -m two\ngit branch b2\necho c > c && git add c && git commit -q -m three\ngit tag -a -m t v1\n",
    "echo a > a && git add a && git commit -q -m one\ngit branch b3\necho d > d && git add d && git commit -q -m four\ngit branch b1\n",
];

async fn server(store: DynStore, cache: &Path) -> TestServer {
    let mut cfg = common::walgit_config(cache);
    cfg.wal.prefetch_packs = false;
    common::start_with_storage(
        Storage::new("walgit", store, cfg),
        tempfile::tempdir().unwrap(),
    )
    .await
}

fn target(path: &str) -> Repository {
    let mut r = repo(path);
    r.storage_name = "walgit".into();
    r
}

fn user() -> User {
    User {
        gl_id: "user-1".into(),
        name: b"Jane Doe".to_vec(),
        email: b"jane@example.com".to_vec(),
        gl_username: "jane".into(),
        timezone: "UTC".into(),
    }
}

/// The bucket's state of `path`, read with an empty cache; panics on a damaged repository.
async fn judge(bucket: &DynStore, path: &str, ctx: &str) -> State {
    let cache = tempfile::tempdir().unwrap();
    let cold = server(bucket.clone(), cache.path()).await;
    let r = target(path);
    if !cold
        .state
        .resolve(Some(&r))
        .unwrap()
        .exists()
        .await
        .unwrap()
    {
        return None;
    }
    let fsck = RepositoryServiceClient::connect(cold.url.clone())
        .await
        .unwrap()
        .fsck(FsckRequest {
            repository: Some(r.clone()),
            repo_only: false,
        })
        .await
        .unwrap_or_else(|e| panic!("{ctx}: A violated: the repository does not open: {e:?}"))
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{ctx}: A violated: fsck: {}",
        String::from_utf8_lossy(&fsck.error)
    );
    let open = cold.state.open(Some(&r)).await.unwrap();
    Some(
        open.read(|dir| async move {
            let out = walgit_gitaly::git::run(
                &dir,
                ["for-each-ref", "--format=%(refname) %(objectname)"],
            )
            .await?;
            Ok(String::from_utf8_lossy(&out)
                .lines()
                .filter_map(|l| l.split_once(' '))
                .map(|(n, o)| (n.to_owned(), o.to_owned()))
                .collect())
        })
        .await
        .unwrap(),
    )
}

#[derive(Debug, Clone)]
enum Op {
    Create,
    Replicate { variant: usize },
    Commit { file: String },
    Remove,
    DeleteBranch { name: String },
    Read,
}

/// The outcome of a request: acknowledged (with the commit a commit returned), or not.
#[derive(Debug)]
enum Outcome {
    Acked(Option<String>),
    Failed,
}

fn acked(ok: bool) -> Outcome {
    if ok {
        Outcome::Acked(None)
    } else {
        Outcome::Failed
    }
}

async fn commit(url: String, path: &str, file: String) -> Outcome {
    use user_commit_files_action_header::ActionType;
    use user_commit_files_request::UserCommitFilesRequestPayload as P;
    let mut ops = OperationServiceClient::connect(url).await.unwrap();
    let action = |payload| UserCommitFilesRequest {
        user_commit_files_request_payload: Some(P::Action(UserCommitFilesAction {
            user_commit_files_action_payload: Some(payload),
        })),
    };
    let msgs = vec![
        UserCommitFilesRequest {
            user_commit_files_request_payload: Some(P::Header(UserCommitFilesRequestHeader {
                repository: Some(target(path)),
                user: Some(user()),
                branch_name: b"main".to_vec(),
                commit_message: b"commit".to_vec(),
                ..UserCommitFilesRequestHeader::default()
            })),
        },
        action(
            user_commit_files_action::UserCommitFilesActionPayload::Header(
                UserCommitFilesActionHeader {
                    action: ActionType::Create as i32,
                    file_path: file.clone().into_bytes(),
                    ..UserCommitFilesActionHeader::default()
                },
            ),
        ),
        action(user_commit_files_action::UserCommitFilesActionPayload::Content(file.into_bytes())),
    ];
    match ops.user_commit_files(tokio_stream::iter(msgs)).await {
        Ok(r) => Outcome::Acked(r.into_inner().branch_update.map(|u| u.commit_id)),
        Err(_) => Outcome::Failed,
    }
}

async fn run_op(
    url: String,
    path: String,
    op: Op,
    servers: String,
    source_paths: Vec<String>,
) -> Outcome {
    let mut c = RepositoryServiceClient::connect(url.clone()).await.unwrap();
    match op {
        Op::Create => acked(
            c.create_repository(CreateRepositoryRequest {
                repository: Some(target(&path)),
                ..Default::default()
            })
            .await
            .is_ok(),
        ),
        Op::Replicate { variant } => {
            let mut req = tonic::Request::new(ReplicateRepositoryRequest {
                repository: Some(target(&path)),
                source: Some(repo(&source_paths[variant])),
            });
            req.metadata_mut().insert(
                "gitaly-servers",
                base64::engine::general_purpose::STANDARD
                    .encode(servers)
                    .parse()
                    .unwrap(),
            );
            acked(c.replicate_repository(req).await.is_ok())
        }
        Op::Commit { file } => commit(url, &path, file).await,
        Op::Remove => acked(
            c.remove_repository(RemoveRepositoryRequest {
                repository: Some(target(&path)),
            })
            .await
            .is_ok(),
        ),
        Op::DeleteBranch { name } => acked(
            c.write_ref(WriteRefRequest {
                repository: Some(target(&path)),
                r#ref: name.into_bytes(),
                revision: "0".repeat(40).into_bytes(),
                old_revision: vec![],
            })
            .await
            .is_ok(),
        ),
        Op::Read => {
            // Opens (and caches) a handle on this instance; changes nothing.
            let _ = c
                .has_local_branches(HasLocalBranchesRequest {
                    repository: Some(target(&path)),
                })
                .await;
            Outcome::Failed
        }
    }
}

/// Whether `found` is `prev`, or `prev` with only `refs/heads/main` set (to any commit).
fn main_moved_or_same(prev: &State, found: &State) -> bool {
    if found == prev {
        return true;
    }
    match (prev, found) {
        (Some(p), Some(f)) => {
            let without = |r: &Refs| {
                let mut r = r.clone();
                r.remove("refs/heads/main");
                r
            };
            without(p) == without(f) && f.contains_key("refs/heads/main")
        }
        _ => false,
    }
}

async fn run_seed(
    seed_value: u64,
    steps: usize,
    variants: &[Refs],
    source: &TestServer,
    source_paths: &[String],
) {
    let mut rng = Rng(seed_value.max(1));
    let bucket: DynStore = walgit_store::memory::MemoryStore::shared();
    let lossy = Lossy::new(bucket.clone());
    let caches = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let mut instances = vec![
        Arc::new(server(lossy.clone(), caches[0].path()).await),
        Arc::new(server(lossy.clone(), caches[1].path()).await),
    ];
    let paths = [
        hashed_path(&format!("rand-{seed_value}-a")),
        hashed_path(&format!("rand-{seed_value}-b")),
    ];
    let mut model: Vec<State> = vec![None, None];
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    let mut retry: Option<(usize, Op)> = None;
    for step in 0..steps {
        if retry.is_none() && rng.chance(8) {
            // Restart one instance: a new process over the same bucket and cache directory.
            let i = rng.index(2);
            instances[i] = Arc::new(server(lossy.clone(), caches[i].path()).await);
            continue;
        }
        let is_retry = retry.is_some();
        let (p, op) = match retry.take() {
            Some(r) => r,
            None => {
                let p = rng.index(2);
                let branches: Vec<String> = model[p]
                    .as_ref()
                    .map(|r| {
                        r.keys()
                            .filter(|k| k.starts_with("refs/heads/b"))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default();
                let op = match rng.below(12) {
                    0 | 1 => Op::Create,
                    2..=4 => Op::Replicate {
                        variant: rng.index(VARIANTS.len()),
                    },
                    5 | 6 => Op::Commit {
                        file: format!("f{seed_value}-{step}"),
                    },
                    7 | 8 => Op::Remove,
                    9 if !branches.is_empty() => Op::DeleteBranch {
                        name: branches[rng.index(branches.len())].clone(),
                    },
                    _ => Op::Read,
                };
                (p, op)
            }
        };
        let at = rng.index(2);
        let prev = model[p].clone();
        let fault = rng.chance(30).then(|| {
            let kind = [
                Fault::LandedThen500,
                Fault::LandedThen412,
                Fault::NotLanded,
                Fault::Swallowed,
                Fault::Delayed,
            ][rng.index(5)];
            (rng.index(10), kind)
        });
        let cancel_after = rng.chance(15).then(|| rng.below(40));
        let ctx = format!(
            "seed {seed_value} step {step}: {op:?} on path {p} at instance {at}{}, fault {fault:?}, cancel {cancel_after:?}",
            if is_retry { " (identical retry)" } else { "" }
        );

        lossy.arm(fault);
        let task = tokio::spawn(run_op(
            instances[at].url.clone(),
            paths[p].clone(),
            op.clone(),
            servers.clone(),
            source_paths.to_vec(),
        ));
        let outcome = match cancel_after {
            Some(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                if task.is_finished() {
                    task.await.unwrap()
                } else {
                    task.abort();
                    let _ = task.await;
                    Outcome::Failed
                }
            }
            None => task.await.unwrap(),
        };
        // Let what the request left running settle (removals run to completion, delayed
        // requests land), then wait for this path's create/remove lock on both instances.
        let delayed = matches!(fault, Some((_, Fault::Delayed)));
        let settle = if delayed { DELAY_MS + 150 } else { 150 };
        tokio::time::sleep(Duration::from_millis(settle)).await;
        for s in &instances {
            let id = s.state.resolve(Some(&target(&paths[p]))).unwrap().id;
            drop(s.state.storages["walgit"].lifecycle_lock(&id).await);
        }
        lossy.disarm();

        let observed = judge(&bucket, &paths[p], &ctx).await;
        let is_acked = matches!(outcome, Outcome::Acked(_));
        let either = |next: State| {
            if is_acked {
                observed == next
            } else {
                observed == prev || observed == next
            }
        };
        let ok = match (&op, &outcome) {
            (Op::Read, _) => observed == prev,
            // Creating an existing repository fails and changes nothing.
            (Op::Create, _) if prev.is_some() => observed == prev,
            (Op::Create, _) => either(Some(Refs::new())),
            (Op::Replicate { variant }, _) => either(Some(variants[*variant].clone())),
            (Op::Commit { .. }, Outcome::Acked(Some(id))) => {
                let mut want = prev.clone().unwrap_or_default();
                want.insert("refs/heads/main".into(), id.clone());
                prev.is_some() && observed == Some(want)
            }
            (Op::Commit { .. }, _) => main_moved_or_same(&prev, &observed),
            (Op::Remove, _) => either(None),
            (Op::DeleteBranch { name }, _) => either(prev.clone().map(|mut r| {
                r.remove(name);
                r
            })),
        };
        assert!(
            ok,
            "{ctx}: B/C violated ({})\n  before:  {prev:?}\n  found:   {observed:?}\n  outcome: {outcome:?}",
            if is_acked {
                "acknowledged, but the bucket differs"
            } else {
                "unacknowledged and only partly applied"
            }
        );
        model[p] = observed;
        // Sometimes an identical retry of a request that did not get through.
        if !is_acked && !matches!(op, Op::Read) && rng.chance(40) {
            retry = Some((p, op));
        }
    }
    // Finally both paths, from the bucket alone.
    for (p, path) in paths.iter().enumerate() {
        let ctx = format!("seed {seed_value} end, path {p}");
        assert_eq!(judge(&bucket, path, &ctx).await, model[p], "{ctx}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn random_sequences_keep_the_bucket_consistent() {
    let seeds: Vec<u64> = std::env::var("WALGIT_SEEDS")
        .ok()
        .map(|s| s.split(',').filter_map(|x| x.trim().parse().ok()).collect())
        .unwrap_or_else(|| vec![4, 112, 120, 129, 2026]);
    let steps: usize = std::env::var("WALGIT_STEPS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);

    let source = common::start().await;
    let mut source_paths = Vec::new();
    let mut variants = Vec::new();
    for (k, script) in VARIANTS.iter().enumerate() {
        let path = hashed_path(&format!("variant-{k}"));
        let refs: Refs = seed(&source, &path, script).await.into_iter().collect();
        variants.push(refs);
        source_paths.push(path);
    }
    for s in seeds {
        run_seed(s, steps, &variants, &source, &source_paths).await;
    }
}
