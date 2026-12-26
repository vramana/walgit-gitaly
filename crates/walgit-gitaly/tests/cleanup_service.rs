#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::collections::BTreeMap;

use gitaly_proto::cleanup_service_client::CleanupServiceClient;
use gitaly_proto::{ApplyBfgObjectMapStreamRequest, ObjectType, RewriteHistoryRequest};
use tonic::Code;

async fn git(server: &common::TestServer, path: &str, args: &[&str]) -> String {
    let open = server.state.open(Some(&common::repo(path))).await.unwrap();
    let args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    let out = open
        .read(|dir| async move { walgit_gitaly::git::run(&dir, args).await })
        .await
        .unwrap();
    String::from_utf8_lossy(&out).into_owned()
}

async fn refs(server: &common::TestServer, path: &str) -> BTreeMap<String, String> {
    git(
        server,
        path,
        &["for-each-ref", "--format=%(refname) %(objectname)"],
    )
    .await
    .lines()
    .filter_map(|l| l.split_once(' '))
    .map(|(n, o)| (n.to_owned(), o.to_owned()))
    .collect()
}

const HISTORY: &str = r#"
echo foobar > a-file
git add . && git commit -q -m base
git branch untouched
echo 'my password is hunter2' > redact-me
echo 'big blob' > remove-me
git add . && git commit -q -m secrets
echo 'only a secret' > secret-only
git add . && git commit -q -m "add secret only"
echo more >> a-file
git add . && git commit -q -m tip
git tag -a v1 -m release HEAD
git update-ref refs/keep-around/$(git rev-parse HEAD) HEAD
"#;

#[tokio::test]
async fn rewrite_history_strips_and_redacts() {
    let server = common::start().await;
    let path = common::hashed_path("rewrite");
    let before: BTreeMap<String, String> = common::seed(&server, &path, HISTORY)
        .await
        .into_iter()
        .collect();
    let remove_me = git(&server, &path, &["rev-parse", "main:remove-me"]).await;
    let secret_only = git(&server, &path, &["rev-parse", "main:secret-only"]).await;
    let mut client = CleanupServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    client
        .rewrite_history(tokio_stream::iter([
            RewriteHistoryRequest {
                repository: Some(common::repo(&path)),
                ..RewriteHistoryRequest::default()
            },
            RewriteHistoryRequest {
                blobs: vec![remove_me.trim().into(), secret_only.trim().into()],
                ..RewriteHistoryRequest::default()
            },
            RewriteHistoryRequest {
                redactions: vec![b"hunter2".to_vec()],
                ..RewriteHistoryRequest::default()
            },
        ]))
        .await
        .unwrap();

    let after = refs(&server, &path).await;
    assert_eq!(
        after["refs/heads/untouched"],
        before["refs/heads/untouched"]
    );
    assert_ne!(after["refs/heads/main"], before["refs/heads/main"]);
    assert_eq!(
        git(&server, &path, &["show", "main:redact-me"]).await,
        "my password is ***REMOVED***\n"
    );
    let files = git(&server, &path, &["ls-tree", "-r", "--name-only", "main"]).await;
    assert_eq!(files, "a-file\nredact-me\n");
    // The commit that only added a stripped blob is pruned.
    let log = git(&server, &path, &["log", "--format=%s", "main"]).await;
    assert_eq!(log, "tip\nsecrets\nbase\n");
    // Tags and internal refs follow the rewrite.
    let main = after["refs/heads/main"].clone();
    assert_eq!(
        git(&server, &path, &["rev-parse", "v1^{commit}"])
            .await
            .trim(),
        main
    );
    let keep_around: Vec<_> = after
        .iter()
        .filter(|(n, _)| n.starts_with("refs/keep-around/"))
        .collect();
    assert_eq!(keep_around.len(), 1);
    assert_eq!(*keep_around[0].1, main);

    // Removing an object that is not there changes nothing.
    client
        .rewrite_history(tokio_stream::iter([
            RewriteHistoryRequest {
                repository: Some(common::repo(&path)),
                ..RewriteHistoryRequest::default()
            },
            RewriteHistoryRequest {
                blobs: vec!["a".repeat(40)],
                ..RewriteHistoryRequest::default()
            },
        ]))
        .await
        .unwrap();
    assert_eq!(refs(&server, &path).await, after);
}

#[tokio::test]
async fn rewrite_history_errors() {
    let server = common::start().await;
    let path = common::hashed_path("rewrite-errors");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = CleanupServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let first = || RewriteHistoryRequest {
        repository: Some(common::repo(&path)),
        ..RewriteHistoryRequest::default()
    };

    let cases: Vec<(Vec<RewriteHistoryRequest>, Code, &str)> = vec![
        (
            vec![first()],
            Code::InvalidArgument,
            "no object IDs or text replacements specified",
        ),
        (
            vec![first(), first()],
            Code::InvalidArgument,
            "subsequent requests must not contain repository",
        ),
        (
            vec![
                first(),
                RewriteHistoryRequest {
                    blobs: vec!["invalid oid".into()],
                    ..RewriteHistoryRequest::default()
                },
            ],
            Code::InvalidArgument,
            "validating object ID: invalid object ID: \"invalid oid\", expected length 40, got 11",
        ),
        (
            vec![
                first(),
                RewriteHistoryRequest {
                    redactions: vec![b"hunter\n2".to_vec()],
                    ..RewriteHistoryRequest::default()
                },
            ],
            Code::InvalidArgument,
            "redaction pattern contains newline",
        ),
        (vec![], Code::Internal, "receiving initial request: EOF"),
    ];
    for (reqs, code, message) in cases {
        let err = client
            .rewrite_history(tokio_stream::iter(reqs))
            .await
            .unwrap_err();
        assert_eq!((err.code(), err.message()), (code, message));
    }

    let err = client
        .rewrite_history(tokio_stream::iter([RewriteHistoryRequest {
            repository: Some(common::repo(&common::hashed_path("missing"))),
            blobs: vec!["a".repeat(40)],
            ..RewriteHistoryRequest::default()
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

const BFG_FIXTURE: &str = r#"
echo one > a.txt
git add . && git commit -q -m one
echo two > a.txt
git add . && git commit -q -m two
git update-ref refs/keep-around/$(git rev-parse HEAD) HEAD
git update-ref refs/merge-requests/1/head HEAD
git update-ref refs/pipelines/7 HEAD~1
"#;

#[tokio::test]
async fn apply_bfg_object_map() {
    let server = common::start().await;
    let path = common::hashed_path("bfg");
    let before: BTreeMap<String, String> = common::seed(&server, &path, BFG_FIXTURE)
        .await
        .into_iter()
        .collect();
    let head = before["refs/heads/main"].clone();
    let blob = git(&server, &path, &["rev-parse", "main:a.txt"]).await;
    let blob = blob.trim();
    let first_commit = git(&server, &path, &["rev-parse", "main~1"]).await;
    let first_commit = first_commit.trim();
    let missing = "b".repeat(40);
    let unrelated = "c".repeat(40);

    // The first commit was "rewritten": refs pointing at it, or at a commit whose parent it is,
    // are removed. Lines are split across messages, with a filter-repo header and a no-op line.
    let map = format!(
        "old                                      new\n{first_commit} {missing}\n{blob} {blob}\n{unrelated} {blob}\n{head} {head}"
    );
    let (a, b) = map.as_bytes().split_at(50);
    let mut client = CleanupServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let mut stream = client
        .apply_bfg_object_map_stream(tokio_stream::iter([
            ApplyBfgObjectMapStreamRequest {
                repository: Some(common::repo(&path)),
                object_map: Vec::new(),
            },
            ApplyBfgObjectMapStreamRequest {
                repository: None,
                object_map: a.to_vec(),
            },
            ApplyBfgObjectMapStreamRequest {
                repository: None,
                object_map: b.to_vec(),
            },
        ]))
        .await
        .unwrap()
        .into_inner();
    let mut entries = Vec::new();
    while let Some(msg) = stream.message().await.unwrap() {
        entries.extend(msg.entries);
    }
    let got: Vec<(String, String, ObjectType)> = entries
        .into_iter()
        .map(|e| {
            let t = e.r#type();
            (e.old_oid, e.new_oid, t)
        })
        .collect();
    assert_eq!(
        got,
        [
            (first_commit.to_owned(), missing.clone(), ObjectType::Commit),
            (unrelated.clone(), blob.to_owned(), ObjectType::Blob),
        ]
    );
    let after = refs(&server, &path).await;
    let expected: BTreeMap<String, String> = before
        .into_iter()
        .filter(|(n, _)| n.starts_with("refs/heads/"))
        .collect();
    assert_eq!(after, expected);
}

#[tokio::test]
async fn apply_bfg_object_map_errors() {
    let server = common::start().await;
    let path = common::hashed_path("bfg-errors");
    let before = refs_after_seed(&server, &path).await;
    let mut client = CleanupServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let head = before["refs/heads/main"].clone();
    for (map, message) in [
        ("garbage".to_owned(), "object map invalid at line 0"),
        (
            format!("{head} {head}\nxyz {head}"),
            "invalid old object ID at line 1",
        ),
        (format!("{head} 1234"), "invalid new object ID at line 0"),
    ] {
        let mut stream = client
            .apply_bfg_object_map_stream(tokio_stream::iter([ApplyBfgObjectMapStreamRequest {
                repository: Some(common::repo(&path)),
                object_map: map.into_bytes(),
            }]))
            .await
            .unwrap()
            .into_inner();
        let err = loop {
            match stream.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("expected an error"),
                Err(e) => break e,
            }
        };
        assert_eq!(
            (err.code(), err.message()),
            (Code::InvalidArgument, message)
        );
    }
    // Nothing was removed.
    assert_eq!(refs(&server, &path).await, before);

    let err = client
        .apply_bfg_object_map_stream(tokio_stream::iter([ApplyBfgObjectMapStreamRequest {
            repository: Some(common::repo(&common::hashed_path("missing"))),
            object_map: Vec::new(),
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

async fn refs_after_seed(server: &common::TestServer, path: &str) -> BTreeMap<String, String> {
    common::seed(server, path, BFG_FIXTURE).await;
    refs(server, path).await
}
