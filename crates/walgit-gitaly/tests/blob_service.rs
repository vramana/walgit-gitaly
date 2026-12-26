#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::blob_service_client::BlobServiceClient;
use gitaly_proto::get_blobs_request::RevisionPath;
use gitaly_proto::{
    GetBlobRequest, GetBlobsRequest, GetLfsPointersRequest, LineRange, ListAllBlobsRequest,
    ListAllLfsPointersRequest, ListBlobsRequest, ListLfsPointersRequest, ObjectType, Repository,
};
use tonic::transport::Channel;
use tonic::{Code, Response, Status, Streaming};

const LFS_POINTER: &str = "version https://git-lfs.github.com/spec/v1\noid sha256:1111111111111111111111111111111111111111111111111111111111111111\nsize 12345\n";

/// BASIC plus a 300 KiB file, a submodule entry and an LFS pointer.
fn fixture() -> String {
    format!(
        r#"{basic}
seq 1 60000 > big.txt
printf '{pointer}' > pointer.bin
git add . && git commit -q -m "Big and LFS"
git update-index --add --cacheinfo 160000,1234567890123456789012345678901234567890,sub
git commit -q -m "Submodule"
"#,
        basic = common::BASIC,
        pointer = LFS_POINTER.replace('\n', "\\n"),
    )
}

async fn setup(name: &str) -> (common::TestServer, Repository, BlobServiceClient<Channel>) {
    let server = common::start().await;
    let path = common::hashed_path(name);
    common::seed(&server, &path, &fixture()).await;
    let client = BlobServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    (server, common::repo(&path), client)
}

async fn collect<T>(res: Result<Response<Streaming<T>>, Status>) -> Result<Vec<T>, Status> {
    let mut stream = res?.into_inner();
    let mut out = Vec::new();
    while let Some(msg) = stream.message().await? {
        out.push(msg);
    }
    Ok(out)
}

fn hash_object(content: &[u8]) -> String {
    use std::io::Write;
    let mut child = std::process::Command::new("git")
        .args(["hash-object", "--stdin"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(content).unwrap();
    let out = child.wait_with_output().unwrap();
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn big_content() -> Vec<u8> {
    (1..=60000)
        .map(|i| format!("{i}\n"))
        .collect::<String>()
        .into_bytes()
}

#[tokio::test]
async fn get_blob_streams_chunks_with_metadata_first() {
    let (_s, repo, mut client) = setup("get-blob").await;
    let big = big_content();
    let oid = hash_object(&big);

    let msgs = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(repo.clone()),
                oid: oid.clone(),
                limit: -1,
                line_range: None,
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(msgs.len(), big.len().div_ceil(128 * 1024));
    assert_eq!(msgs[0].oid, oid);
    assert_eq!(msgs[0].size, big.len() as i64);
    assert!(msgs[1..].iter().all(|m| m.oid.is_empty() && m.size == 0));
    let data: Vec<u8> = msgs.iter().flat_map(|m| m.data.clone()).collect();
    assert_eq!(data, big);

    // Limit truncates; limit 0 sends only the metadata.
    let msgs = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(repo.clone()),
                oid: oid.clone(),
                limit: 10,
                line_range: None,
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].data, b"1\n2\n3\n4\n5\n");
    let msgs = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(repo.clone()),
                oid: oid.clone(),
                limit: 0,
                line_range: None,
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(msgs.len(), 1);
    assert!(msgs[0].data.is_empty());
    assert_eq!(msgs[0].size, big.len() as i64);

    // Line ranges.
    let msgs = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(repo.clone()),
                oid: oid.clone(),
                limit: -1,
                line_range: Some(LineRange { start: 3, end: 5 }),
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].data, b"3\n4\n5\n");
    assert_eq!(msgs[0].oid, oid);

    // Missing objects and non-blobs yield one empty message.
    for missing in ["0123456789012345678901234567890123456789", "main"] {
        let msgs = collect(
            client
                .get_blob(GetBlobRequest {
                    repository: Some(repo.clone()),
                    oid: missing.into(),
                    limit: -1,
                    line_range: None,
                })
                .await,
        )
        .await
        .unwrap();
        assert_eq!(msgs, vec![Default::default()]);
    }
}

#[tokio::test]
async fn get_blob_rejects_invalid_requests() {
    let (_s, repo, mut client) = setup("get-blob-errors").await;
    let err = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(repo.clone()),
                oid: String::new(),
                limit: -1,
                line_range: None,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty Oid");

    let err = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(repo.clone()),
                oid: "main:README.md".into(),
                limit: -1,
                line_range: Some(LineRange { start: 0, end: 1 }),
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = collect(
        client
            .get_blob(GetBlobRequest {
                repository: Some(common::repo("does/not/exist.git")),
                oid: "abc".into(),
                limit: -1,
                line_range: None,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn get_blobs_resolves_revision_paths() {
    let (_s, repo, mut client) = setup("get-blobs").await;
    let rp = |path: &str| RevisionPath {
        revision: "main".into(),
        path: path.into(),
    };
    let msgs = collect(
        client
            .get_blobs(GetBlobsRequest {
                repository: Some(repo.clone()),
                revision_paths: vec![
                    rp("README.md"),
                    rp("dir/a.txt"),
                    rp("dir/"),
                    rp("missing"),
                    rp("sub"),
                    rp(""),
                ],
                limit: -1,
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(msgs.len(), 6);
    assert_eq!(msgs[0].data, b"hello\n");
    assert_eq!(msgs[0].oid, hash_object(b"hello\n"));
    assert_eq!(msgs[0].mode, 0o100644);
    assert_eq!(msgs[0].r#type, ObjectType::Blob as i32);
    assert_eq!(msgs[0].revision, "main");
    assert_eq!(msgs[1].data, b"one\ntwo\n");
    assert_eq!(msgs[1].path, b"dir/a.txt");
    assert_eq!(msgs[2].path, b"dir");
    assert_eq!(msgs[2].r#type, ObjectType::Tree as i32);
    assert_eq!(msgs[2].mode, 0o40000);
    assert!(msgs[2].data.is_empty());
    assert!(msgs[3].oid.is_empty());
    assert_eq!(msgs[3].path, b"missing");
    assert!(msgs[4].is_submodule);
    assert_eq!(msgs[4].r#type, ObjectType::Commit as i32);
    assert_eq!(msgs[4].oid, "1234567890123456789012345678901234567890");
    assert!(msgs[5].oid.is_empty());

    // Limits apply per blob; large blobs are chunked.
    let msgs = collect(
        client
            .get_blobs(GetBlobsRequest {
                repository: Some(repo.clone()),
                revision_paths: vec![rp("big.txt"), rp("README.md")],
                limit: 300_000,
            })
            .await,
    )
    .await
    .unwrap();
    assert_eq!(msgs.len(), 4);
    assert_eq!(msgs[0].size, big_content().len() as i64);
    assert_eq!(
        msgs[..3].iter().map(|m| m.data.len()).sum::<usize>(),
        300_000
    );
    assert!(msgs[1].path.is_empty() && msgs[1].oid.is_empty());
    assert_eq!(msgs[3].path, b"README.md");

    let err = collect(
        client
            .get_blobs(GetBlobsRequest {
                repository: Some(repo.clone()),
                revision_paths: vec![RevisionPath {
                    revision: "--output=/meow".into(),
                    path: b"README.md".to_vec(),
                }],
                limit: -1,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "revision can't start with '-'");

    let err = collect(
        client
            .get_blobs(GetBlobsRequest {
                repository: Some(repo),
                revision_paths: vec![],
                limit: -1,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.message(), "empty RevisionPaths");
}

#[tokio::test]
async fn list_blobs_walks_revisions() {
    let (_s, repo, mut client) = setup("list-blobs").await;
    let req = |revisions: &[&str], limit: u32, bytes_limit: i64| ListBlobsRequest {
        repository: Some(repo.clone()),
        revisions: revisions.iter().map(|r| r.to_string()).collect(),
        limit,
        bytes_limit,
        with_paths: true,
    };

    let blobs: Vec<_> = collect(
        client
            .list_blobs(req(&["feature", "--not", "main"], 0, 0))
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.blobs)
    .collect();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0].oid, hash_object(b"feat\n"));
    assert_eq!(blobs[0].size, 5);
    assert_eq!(blobs[0].path, b"feature.txt");
    assert!(blobs[0].data.is_empty());

    let blobs: Vec<_> = collect(client.list_blobs(req(&["main"], 0, 0)).await)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|r| r.blobs)
        .collect();
    // README.md, dir/a.txt (two versions), b.txt, big.txt, pointer.bin.
    assert_eq!(blobs.len(), 6);

    // Data with a byte limit; the blob limit stops the walk.
    let blobs: Vec<_> = collect(client.list_blobs(req(&["main"], 2, 3)).await)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|r| r.blobs)
        .collect();
    assert_eq!(blobs.len(), 2);
    assert!(blobs.iter().all(|b| b.data.len() <= 3 && !b.oid.is_empty()));

    // Unlimited data: big.txt arrives in 128 KiB pieces.
    let big = big_content();
    let blobs: Vec<_> = collect(client.list_blobs(req(&["main"], 0, -1)).await)
        .await
        .unwrap()
        .into_iter()
        .flat_map(|r| r.blobs)
        .collect();
    let start = blobs
        .iter()
        .position(|b| b.oid == hash_object(&big))
        .unwrap();
    let pieces = big.len().div_ceil(128 * 1024);
    let data: Vec<u8> = blobs[start..start + pieces]
        .iter()
        .flat_map(|b| b.data.clone())
        .collect();
    assert_eq!(data, big);
    assert!(blobs[start + 1].oid.is_empty() && blobs[start + 1].path == b"big.txt");

    let err = collect(client.list_blobs(req(&[], 0, 0)).await)
        .await
        .unwrap_err();
    assert_eq!(err.message(), "missing revisions");
    let err = collect(client.list_blobs(req(&["-x"], 0, 0)).await)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "invalid revision: revision can't start with '-'"
    );
    let err = collect(client.list_blobs(req(&["doesnotexist"], 0, 0)).await)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
}

/// A quarantine holding one new blob, as during a push.
async fn quarantine_with(
    server: &common::TestServer,
    repo: &Repository,
    content: &[u8],
) -> (
    walgit_gitaly::write::Scratch,
    walgit_gitaly::state::QuarantineGuard,
    String,
) {
    let open = server.state.open(Some(repo)).await.unwrap();
    let local = open.handle.local().path().to_path_buf();
    let scratch = walgit_gitaly::write::Scratch::new(&server.state.git_dir(&local))
        .await
        .unwrap();
    let out = walgit_gitaly::git::run_raw(
        scratch.git(),
        ["hash-object", "-w", "--stdin"],
        Some(content),
    )
    .await
    .unwrap();
    assert!(out.success());
    let oid = out.stdout_str().trim().to_owned();
    let guard = server.state.register_quarantine(scratch.object_dir());
    (scratch, guard, oid)
}

#[tokio::test]
async fn list_all_blobs_honours_quarantine() {
    let (server, repo, mut client) = setup("list-all-blobs").await;
    let all: Vec<_> = collect(
        client
            .list_all_blobs(ListAllBlobsRequest {
                repository: Some(repo.clone()),
                limit: 0,
                bytes_limit: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.blobs)
    .collect();
    // Six from main plus feature.txt.
    assert_eq!(all.len(), 7);

    let (_scratch, guard, new_oid) = quarantine_with(&server, &repo, b"pushed\n").await;
    let mut quarantined = repo.clone();
    quarantined.git_object_directory = guard.token.clone();
    let only_new: Vec<_> = collect(
        client
            .list_all_blobs(ListAllBlobsRequest {
                repository: Some(quarantined.clone()),
                limit: 0,
                bytes_limit: -1,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.blobs)
    .collect();
    assert_eq!(only_new.len(), 1);
    assert_eq!(only_new[0].oid, new_oid);
    assert_eq!(only_new[0].data, b"pushed\n");

    quarantined.git_alternate_object_directories = vec!["objects".into()];
    let with_alternates: Vec<_> = collect(
        client
            .list_all_blobs(ListAllBlobsRequest {
                repository: Some(quarantined),
                limit: 0,
                bytes_limit: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.blobs)
    .collect();
    assert_eq!(with_alternates.len(), 8);

    let limited: Vec<_> = collect(
        client
            .list_all_blobs(ListAllBlobsRequest {
                repository: Some(repo.clone()),
                limit: 2,
                bytes_limit: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.blobs)
    .collect();
    assert_eq!(limited.len(), 2);

    let mut unknown = repo;
    unknown.git_object_directory = "nope".into();
    let err = collect(
        client
            .list_all_blobs(ListAllBlobsRequest {
                repository: Some(unknown),
                limit: 0,
                bytes_limit: 0,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn lfs_pointers() {
    let (server, repo, mut client) = setup("lfs").await;
    let pointer_oid = hash_object(LFS_POINTER.as_bytes());
    let readme_oid = hash_object(b"hello\n");

    let pointers: Vec<_> = collect(
        client
            .list_lfs_pointers(ListLfsPointersRequest {
                repository: Some(repo.clone()),
                revisions: vec!["--all".into()],
                limit: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.lfs_pointers)
    .collect();
    assert_eq!(pointers.len(), 1);
    assert_eq!(pointers[0].oid, pointer_oid);
    assert_eq!(pointers[0].data, LFS_POINTER.as_bytes());
    assert_eq!(pointers[0].size, LFS_POINTER.len() as i64);
    assert_eq!(pointers[0].file_oid, vec![b'1'; 64]);
    assert_eq!(pointers[0].file_size, 12345);

    let none: Vec<_> = collect(
        client
            .list_lfs_pointers(ListLfsPointersRequest {
                repository: Some(repo.clone()),
                revisions: vec!["main~2".into()],
                limit: 0,
            })
            .await,
    )
    .await
    .unwrap();
    assert!(none.iter().all(|r| r.lfs_pointers.is_empty()));

    let err = collect(
        client
            .list_lfs_pointers(ListLfsPointersRequest {
                repository: Some(repo.clone()),
                revisions: vec![],
                limit: 0,
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.message(), "missing revisions");

    let got: Vec<_> = collect(
        client
            .get_lfs_pointers(GetLfsPointersRequest {
                repository: Some(repo.clone()),
                blob_ids: vec![pointer_oid.clone(), readme_oid],
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.lfs_pointers)
    .collect();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].oid, pointer_oid);

    let err = collect(
        client
            .get_lfs_pointers(GetLfsPointersRequest {
                repository: Some(repo.clone()),
                blob_ids: vec![],
            })
            .await,
    )
    .await
    .unwrap_err();
    assert_eq!(err.message(), "empty BlobIds");

    let all: Vec<_> = collect(
        client
            .list_all_lfs_pointers(ListAllLfsPointersRequest {
                repository: Some(repo.clone()),
                limit: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.lfs_pointers)
    .collect();
    assert_eq!(all.len(), 1);

    // In a quarantine without alternates only the pushed pointer is listed.
    let new_pointer = LFS_POINTER.replace("12345", "999");
    let (_scratch, guard, new_oid) = quarantine_with(&server, &repo, new_pointer.as_bytes()).await;
    let mut quarantined = repo.clone();
    quarantined.git_object_directory = guard.token.clone();
    let pushed: Vec<_> = collect(
        client
            .list_all_lfs_pointers(ListAllLfsPointersRequest {
                repository: Some(quarantined),
                limit: 0,
            })
            .await,
    )
    .await
    .unwrap()
    .into_iter()
    .flat_map(|r| r.lfs_pointers)
    .collect();
    assert_eq!(pushed.len(), 1);
    assert_eq!(pushed[0].oid, new_oid);
    assert_eq!(pushed[0].file_size, 999);
}
