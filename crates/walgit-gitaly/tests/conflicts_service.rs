#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::Arc;

use gitaly_proto::conflicts_service_client::ConflictsServiceClient;
use gitaly_proto::*;
use sha1::Digest;
use tonic::Code;
use walgit_gitaly::gitlab::{HookRecorder, Hooks};

/// `other` (the MR source) and `main` (the target) both change `file.txt` and `big.txt`.
const CONFLICT: &str = r#"
echo base > file.txt && echo keep > keep.txt && seq 1 30000 > big.txt
git add . && git commit -q -m base
git checkout -q -b other
echo theirs > file.txt && sed -i.bak 's/^1$/other/' big.txt && rm big.txt.bak
git commit -qam theirs
git checkout -q main
echo ours > file.txt && sed -i.bak 's/^1$/main/' big.txt && rm big.txt.bak
git commit -qam ours
git checkout -q -b clean main~1
echo clean > clean.txt && git add . && git commit -q -m clean
"#;

struct Fixture {
    server: common::TestServer,
    recorder: Arc<HookRecorder>,
    path: String,
    client: ConflictsServiceClient<tonic::transport::Channel>,
}

impl Fixture {
    async fn new() -> Self {
        let recorder = Arc::new(HookRecorder::default());
        let server = common::start_with_hooks(Hooks::recording(recorder.clone())).await;
        let path = common::hashed_path("conflicts");
        common::seed(&server, &path, CONFLICT).await;
        let client = ConflictsServiceClient::connect(server.url.clone())
            .await
            .unwrap();
        Self {
            server,
            recorder,
            path,
            client,
        }
    }

    fn repo(&self) -> Repository {
        common::repo(&self.path)
    }

    async fn git(&self, args: &[&str]) -> String {
        let open = self.server.state.open(Some(&self.repo())).await.unwrap();
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let out = open
            .read(|dir| async move { walgit_gitaly::git::run(&dir, &args).await })
            .await
            .unwrap();
        String::from_utf8_lossy(&out).trim().to_owned()
    }
}

/// Collect a ListConflictFiles stream into (header, content) pairs and the response count.
async fn list(
    f: &mut Fixture,
    ours: &str,
    theirs: &str,
    skip_content: bool,
) -> Result<(Vec<(ConflictFileHeader, Vec<u8>)>, usize), tonic::Status> {
    let mut stream = f
        .client
        .list_conflict_files(ListConflictFilesRequest {
            repository: Some(f.repo()),
            our_commit_oid: ours.to_owned(),
            their_commit_oid: theirs.to_owned(),
            allow_tree_conflicts: false,
            skip_content,
        })
        .await?
        .into_inner();
    let mut files: Vec<(ConflictFileHeader, Vec<u8>)> = Vec::new();
    let mut responses = 0;
    while let Some(resp) = stream.message().await? {
        responses += 1;
        for file in resp.files {
            match file.conflict_file_payload.unwrap() {
                conflict_file::ConflictFilePayload::Header(h) => files.push((h, Vec::new())),
                conflict_file::ConflictFilePayload::Content(c) => {
                    files.last_mut().unwrap().1.extend_from_slice(&c)
                }
            }
        }
    }
    Ok((files, responses))
}

#[tokio::test]
async fn list_conflict_files_streams_headers_and_content() {
    let mut f = Fixture::new().await;
    let ours = f.git(&["rev-parse", "other"]).await;
    let theirs = f.git(&["rev-parse", "main"]).await;
    let (files, responses) = list(&mut f, &ours, &theirs, false).await.unwrap();
    assert_eq!(files.len(), 2);
    assert!(responses >= 2, "large content is split across responses");
    let (big, big_content) = &files[0];
    assert_eq!(big.our_path, b"big.txt");
    let (header, content) = &files[1];
    assert_eq!(header.commit_oid, ours);
    assert_eq!(header.our_path, b"file.txt");
    assert_eq!(header.their_path, b"file.txt");
    assert_eq!(header.ancestor_path, b"file.txt");
    assert_eq!(header.our_mode, 0o100644);
    assert_eq!(
        String::from_utf8_lossy(content),
        "<<<<<<< file.txt\ntheirs\n=======\nours\n>>>>>>> file.txt\n"
    );
    assert!(
        big_content.starts_with(b"<<<<<<< big.txt\nother\n=======\nmain\n>>>>>>> big.txt\n2\n")
    );

    let (files, _) = list(&mut f, &ours, &theirs, true).await.unwrap();
    assert_eq!(files.len(), 2);
    assert!(files.iter().all(|(_, c)| c.is_empty()));

    let clean = f.git(&["rev-parse", "clean"]).await;
    let (files, responses) = list(&mut f, &theirs, &clean, false).await.unwrap();
    assert!(files.is_empty());
    assert_eq!(responses, 0);

    let err = list(&mut f, &"1".repeat(40), &theirs, false)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

fn section_id(path: &str, old: u32, new: u32) -> String {
    format!(
        "{}_{old}_{new}",
        hex::encode(sha1::Sha1::digest(path.as_bytes()))
    )
}

async fn resolve(f: &mut Fixture, json: &str) -> Result<ResolveConflictsResponse, tonic::Status> {
    let ours = f.git(&["rev-parse", "other"]).await;
    let theirs = f.git(&["rev-parse", "main"]).await;
    let header = ResolveConflictsRequestHeader {
        repository: Some(f.repo()),
        our_commit_oid: ours,
        target_repository: Some(f.repo()),
        their_commit_oid: theirs,
        source_branch: b"other".to_vec(),
        target_branch: b"main".to_vec(),
        commit_message: b"Resolve conflicts".to_vec(),
        user: Some(User {
            gl_id: "user-1".into(),
            name: b"Jane Doe".to_vec(),
            email: b"jane@example.com".to_vec(),
            gl_username: "jane".into(),
            timezone: "UTC".into(),
        }),
        timestamp: Some(prost_types::Timestamp {
            seconds: 1_700_000_000,
            nanos: 0,
        }),
        sign: false,
    };
    let mut msgs = vec![ResolveConflictsRequest {
        resolve_conflicts_request_payload: Some(
            resolve_conflicts_request::ResolveConflictsRequestPayload::Header(header),
        ),
    }];
    for chunk in json.as_bytes().chunks(16) {
        msgs.push(ResolveConflictsRequest {
            resolve_conflicts_request_payload: Some(
                resolve_conflicts_request::ResolveConflictsRequestPayload::FilesJson(
                    chunk.to_vec(),
                ),
            ),
        });
    }
    f.client
        .resolve_conflicts(tokio_stream::iter(msgs))
        .await
        .map(|r| r.into_inner())
}

#[tokio::test]
async fn resolve_conflicts_with_sections_and_content() {
    let mut f = Fixture::new().await;
    let ours = f.git(&["rev-parse", "other"]).await;
    let theirs = f.git(&["rev-parse", "main"]).await;

    // No resolutions at all: a resolution error, nothing written.
    let resp = resolve(&mut f, "[]").await.unwrap();
    assert!(
        resp.resolution_error
            .starts_with("Missing resolutions for the following files: "),
        "{}",
        resp.resolution_error
    );
    assert_eq!(f.git(&["rev-parse", "other"]).await, ours);

    // Unknown section ids are a resolution error too.
    let json = serde_json::json!([
        {"old_path": "file.txt", "new_path": "file.txt", "sections": {"nope": "head"}},
        {"old_path": "big.txt", "new_path": "big.txt", "content": "resolved big\n"},
    ]);
    let resp = resolve(&mut f, &json.to_string()).await.unwrap();
    assert!(
        resp.resolution_error
            .starts_with("Missing resolution for section ID: "),
        "{}",
        resp.resolution_error
    );

    let json = serde_json::json!([
        {
            "old_path": "file.txt",
            "new_path": "file.txt",
            "sections": {section_id("file.txt", 1, 1): "origin"}
        },
        {"old_path": "big.txt", "new_path": "big.txt", "content": "resolved big\n"},
    ]);
    let resp = resolve(&mut f, &json.to_string()).await.unwrap();
    assert_eq!(resp.resolution_error, "");
    let head = f.git(&["rev-parse", "other"]).await;
    assert_eq!(
        f.git(&["rev-list", "--parents", "-n1", "other"]).await,
        format!("{head} {ours} {theirs}")
    );
    assert_eq!(f.git(&["show", "other:file.txt"]).await, "ours");
    assert_eq!(f.git(&["show", "other:big.txt"]).await, "resolved big");
    assert_eq!(f.git(&["show", "other:keep.txt"]).await, "keep");

    let calls = f.recorder.calls.lock().unwrap().clone();
    let pre = calls.iter().find(|c| c.hook == "pre-receive").unwrap();
    assert_eq!(pre.changes[0].old, ours);
    assert_eq!(pre.changes[0].new, head);
    assert_eq!(pre.changes[0].reference, "refs/heads/other");
}

#[tokio::test]
async fn resolve_conflicts_rejects_bad_input_and_denied_pushes() {
    let mut f = Fixture::new().await;
    let err = resolve(
        &mut f,
        r#"[{"old_path": "file.txt", "new_path": "file.txt"}]"#,
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "missing sections or content for a resolution"
    );

    *f.recorder.reject.lock().unwrap() = Some("protected".into());
    let json = serde_json::json!([
        {"old_path": "file.txt", "new_path": "file.txt", "content": "x\n"},
        {"old_path": "big.txt", "new_path": "big.txt", "content": "y\n"},
    ]);
    let err = resolve(&mut f, &json.to_string()).await.unwrap_err();
    assert_eq!(
        err.message(),
        "running pre-receive hooks: GitLab: protected"
    );
}
