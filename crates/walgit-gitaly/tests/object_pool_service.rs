#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;

use gitaly_proto::object_pool_service_client::ObjectPoolServiceClient;
use gitaly_proto::{
    CreateObjectPoolRequest, DeleteObjectPoolRequest, DisconnectGitAlternatesRequest,
    FetchIntoObjectPoolRequest, GetObjectPoolRequest, LinkRepositoryToObjectPoolRequest,
    ObjectPool, Repository,
};
use tonic::Code;

fn pool_path(seed: &str) -> String {
    common::hashed_path(seed).replacen("@hashed/", "@pools/", 1)
}

fn pool(path: &str) -> ObjectPool {
    ObjectPool {
        repository: Some(Repository {
            gl_repository: String::new(),
            ..common::repo(path)
        }),
    }
}

async fn refs(server: &common::TestServer, path: &str) -> BTreeMap<String, String> {
    let open = server.state.open(Some(&common::repo(path))).await.unwrap();
    let out = open
        .read(|dir| async move {
            walgit_gitaly::git::run(&dir, ["for-each-ref", "--format=%(refname) %(objectname)"])
                .await
        })
        .await
        .unwrap();
    String::from_utf8_lossy(&out)
        .lines()
        .filter_map(|l| l.split_once(' '))
        .map(|(n, o)| (n.to_owned(), o.to_owned()))
        .collect()
}

async fn exists(server: &common::TestServer, path: &str) -> bool {
    server
        .state
        .resolve(Some(&common::repo(path)))
        .unwrap()
        .exists()
        .await
        .unwrap()
}

#[tokio::test]
async fn pool_lifecycle() {
    let server = common::start().await;
    let origin = common::hashed_path("pool-origin");
    let fork = common::hashed_path("pool-fork");
    let source = common::seed(&server, &origin, common::BASIC).await;
    common::seed(&server, &fork, common::BASIC).await;
    let pool_path = pool_path("pool-1");
    let mut client = ObjectPoolServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    client
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: Some(pool(&pool_path)),
            origin: Some(common::repo(&origin)),
        })
        .await
        .unwrap();
    assert!(exists(&server, &pool_path).await);
    let expected: BTreeMap<String, String> = source
        .iter()
        .map(|(n, o)| (n.replacen("refs/", "refs/remotes/origin/", 1), o.clone()))
        .collect();
    assert_eq!(refs(&server, &pool_path).await, expected);

    // Creating it again is AlreadyExists (GitLab rescues that).
    let err = client
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: Some(pool(&pool_path)),
            origin: Some(common::repo(&origin)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);

    // Not linked yet.
    let got = client
        .get_object_pool(GetObjectPoolRequest {
            repository: Some(common::repo(&fork)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.object_pool.is_none());

    for repo in [&origin, &fork] {
        client
            .link_repository_to_object_pool(LinkRepositoryToObjectPoolRequest {
                object_pool: Some(pool(&pool_path)),
                repository: Some(common::repo(repo)),
            })
            .await
            .unwrap();
    }
    let got = client
        .get_object_pool(GetObjectPoolRequest {
            repository: Some(common::repo(&fork)),
        })
        .await
        .unwrap()
        .into_inner();
    let got = got.object_pool.unwrap().repository.unwrap();
    assert_eq!(got.relative_path, pool_path);
    assert_eq!(got.storage_name, common::STORAGE);

    // The origin moves on: refresh the pool (new branch added, deleted branch pruned).
    common::seed(
        &server,
        &origin,
        "git commit -q --allow-empty -m one\ngit branch extra",
    )
    .await;
    let open = server
        .state
        .open(Some(&common::repo(&origin)))
        .await
        .unwrap();
    let zero = walgit_gitaly::write::zero_oid(&open).await.unwrap();
    walgit_gitaly::write::publish(
        &open,
        None,
        vec![walgit_gitaly::write::Update {
            name: "refs/heads/feature".into(),
            old: None,
            new: zero,
        }],
        vec![],
    )
    .await
    .unwrap();
    client
        .fetch_into_object_pool(FetchIntoObjectPoolRequest {
            origin: Some(common::repo(&origin)),
            object_pool: Some(pool(&pool_path)),
        })
        .await
        .unwrap();
    let pool_refs = refs(&server, &pool_path).await;
    assert!(pool_refs.contains_key("refs/remotes/origin/heads/extra"));
    assert!(!pool_refs.contains_key("refs/remotes/origin/heads/feature"));

    // Disconnect: no pool any more; idempotent.
    for _ in 0..2 {
        client
            .disconnect_git_alternates(DisconnectGitAlternatesRequest {
                repository: Some(common::repo(&fork)),
            })
            .await
            .unwrap();
    }
    let got = client
        .get_object_pool(GetObjectPoolRequest {
            repository: Some(common::repo(&fork)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.object_pool.is_none());

    // Delete: gone; deleting again succeeds; a member still pointing at it reports no pool.
    for _ in 0..2 {
        client
            .delete_object_pool(DeleteObjectPoolRequest {
                object_pool: Some(pool(&pool_path)),
            })
            .await
            .unwrap();
    }
    assert!(!exists(&server, &pool_path).await);
    let got = client
        .get_object_pool(GetObjectPoolRequest {
            repository: Some(common::repo(&origin)),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(got.object_pool.is_none());
}

#[tokio::test]
async fn pool_errors() {
    let server = common::start().await;
    let origin = common::hashed_path("pool-err-origin");
    common::seed(&server, &origin, common::BASIC).await;
    let pool_path = pool_path("pool-err");
    let mut client = ObjectPoolServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    let err = client
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: Some(pool(&pool_path)),
            origin: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "no origin repository");

    let err = client
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: None,
            origin: Some(common::repo(&origin)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "no object pool repository");

    let err = client
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: Some(pool(&common::hashed_path("not-a-pool"))),
            origin: Some(common::repo(&origin)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "invalid object pool directory");

    let err = client
        .create_object_pool(CreateObjectPoolRequest {
            object_pool: Some(pool(&pool_path)),
            origin: Some(common::repo(&common::hashed_path("no-origin"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(!exists(&server, &pool_path).await);

    // Linking to a pool that does not exist.
    let err = client
        .link_repository_to_object_pool(LinkRepositoryToObjectPoolRequest {
            object_pool: Some(pool(&pool_path)),
            repository: Some(common::repo(&origin)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    let err = client
        .fetch_into_object_pool(FetchIntoObjectPoolRequest {
            origin: Some(common::repo(&origin)),
            object_pool: Some(pool(&pool_path)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "object pool invalid: object pool is not a valid git repository"
    );

    let err = client
        .fetch_into_object_pool(FetchIntoObjectPoolRequest {
            origin: None,
            object_pool: Some(pool(&pool_path)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "origin is empty");

    let mut other = common::repo(&origin);
    other.storage_name = "other".into();
    let err = client
        .fetch_into_object_pool(FetchIntoObjectPoolRequest {
            origin: Some(other),
            object_pool: Some(pool(&pool_path)),
        })
        .await
        .unwrap_err();
    assert_eq!(
        err.message(),
        "origin has different storage than object pool"
    );

    let err = client
        .delete_object_pool(DeleteObjectPoolRequest {
            object_pool: Some(pool(&common::hashed_path("x"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = client
        .get_object_pool(GetObjectPoolRequest {
            repository: Some(common::repo(&common::hashed_path("nope"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let err = client
        .disconnect_git_alternates(DisconnectGitAlternatesRequest { repository: None })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}
