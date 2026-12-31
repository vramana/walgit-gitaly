//! Seeded random sequences of operations on a few repository paths, with store faults (every
//! kind, at a random write), cancellations at a random moment, and restarts that keep the
//! cache. After every step the touched path is judged from the bucket alone (a server with an
//! empty cache), against a model built only from those judgements:
//!
//! - A: the repository, if it exists, opens and passes a full fsck;
//! - B and C: an acknowledged operation's result is there exactly; an unacknowledged one is
//!   either fully there or not at all.
//!
//! `WALGIT_SEEDS=1,2,3` (comma-separated) and `WALGIT_STEPS` override the defaults; a failure
//! prints the seed and the step. The default seeds include ones that catch a removed manifest
//! presence check / read-back (checked when they were chosen); 20 further seeds × 40 steps
//! passed at the time of writing.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use walgit_gitaly::state::Storage;
use walgit_store::DynStore;

use common::lossy::{Fault, Lossy};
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
    Replicate { variant: usize },
    Remove,
    DeleteBranch { name: String },
}

async fn run_op(
    url: String,
    path: String,
    op: Op,
    servers: String,
    source_paths: Vec<String>,
) -> bool {
    let mut c = RepositoryServiceClient::connect(url).await.unwrap();
    match op {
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
            c.replicate_repository(req).await.is_ok()
        }
        Op::Remove => c
            .remove_repository(RemoveRepositoryRequest {
                repository: Some(target(&path)),
            })
            .await
            .is_ok(),
        Op::DeleteBranch { name } => c
            .write_ref(WriteRefRequest {
                repository: Some(target(&path)),
                r#ref: name.into_bytes(),
                revision: "0".repeat(40).into_bytes(),
                old_revision: vec![],
            })
            .await
            .is_ok(),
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
    let cache = tempfile::tempdir().unwrap();
    let mut live = Arc::new(server(lossy.clone(), cache.path()).await);
    let paths = [
        hashed_path(&format!("rand-{seed_value}-a")),
        hashed_path(&format!("rand-{seed_value}-b")),
    ];
    let mut model: Vec<State> = vec![None, None];
    let servers = format!(
        r#"{{"default":{{"address":"{}","token":""}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    for step in 0..steps {
        if rng.chance(10) {
            // Restart: a new process over the same bucket and cache directory.
            live = Arc::new(server(lossy.clone(), cache.path()).await);
            continue;
        }
        let p = usize::try_from(rng.below(2)).unwrap();
        let prev = model[p].clone();
        let branches: Vec<String> = prev
            .as_ref()
            .map(|r| {
                r.keys()
                    .filter(|k| k.starts_with("refs/heads/b"))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let op = match rng.below(10) {
            0..=4 => Op::Replicate {
                variant: usize::try_from(rng.below(VARIANTS.len() as u64)).unwrap(),
            },
            5 | 6 => Op::Remove,
            _ if !branches.is_empty() => Op::DeleteBranch {
                name: branches[usize::try_from(rng.below(branches.len() as u64)).unwrap()].clone(),
            },
            _ => Op::Remove,
        };
        let next: State = match &op {
            Op::Replicate { variant } => Some(variants[*variant].clone()),
            Op::Remove => None,
            Op::DeleteBranch { name } => prev.clone().map(|mut r| {
                r.remove(name);
                r
            }),
        };
        let fault = rng.chance(30).then(|| {
            let kind = [
                Fault::LandedThen500,
                Fault::LandedThen412,
                Fault::NotLanded,
                Fault::Swallowed,
            ][usize::try_from(rng.below(4)).unwrap()];
            (usize::try_from(rng.below(10)).unwrap(), kind)
        });
        let cancel_after = rng.chance(20).then(|| rng.below(40));
        let ctx = format!(
            "seed {seed_value} step {step}: {op:?} on path {p}, fault {fault:?}, cancel {cancel_after:?}"
        );

        lossy.arm(fault);
        let task = tokio::spawn(run_op(
            live.url.clone(),
            paths[p].clone(),
            op.clone(),
            servers.clone(),
            source_paths.to_vec(),
        ));
        let acknowledged = match cancel_after {
            Some(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                if task.is_finished() {
                    task.await.unwrap()
                } else {
                    task.abort();
                    let _ = task.await;
                    false
                }
            }
            None => task.await.unwrap(),
        };
        // Let work the cancelled request left running settle (removals run to completion),
        // then wait for this path's create/remove lock.
        tokio::time::sleep(Duration::from_millis(150)).await;
        let id = live.state.resolve(Some(&target(&paths[p]))).unwrap().id;
        drop(live.state.storages["walgit"].lifecycle_lock(&id).await);
        lossy.disarm();

        let observed = judge(&bucket, &paths[p], &ctx).await;
        if acknowledged {
            assert_eq!(
                observed, next,
                "{ctx}: B/C violated: acknowledged, but the bucket differs"
            );
        } else {
            assert!(
                observed == prev || observed == next,
                "{ctx}: B violated: unacknowledged and only partly applied\n  before: {prev:?}\n  after:  {next:?}\n  found:  {observed:?}"
            );
        }
        model[p] = observed;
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
        .unwrap_or_else(|| vec![112, 120, 129, 2026]);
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
