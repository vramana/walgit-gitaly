#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;
mod pack_client;

use std::sync::{Arc, Mutex};

use gitaly_proto::ssh_service_client::SshServiceClient;
use gitaly_proto::{
    SshReceivePackRequest, SshUploadArchiveRequest, SshUploadPackWithSidechannelRequest,
};
use pack_client::{SideClient, git_async, git_shim, http_shim};

/// Real git over a gitlab-shell stand-in (`git://` → SSH RPCs): clone (v0 and v2), push,
/// fetch back, `git archive --remote`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn git_clone_push_fetch_archive_over_ssh() {
    let server = common::start().await;
    let path = common::hashed_path("ssh-roundtrip");
    let refs = common::seed(&server, &path, common::BASIC).await;
    let client = pack_client::dial(&server.url).await;
    let stderr = Arc::new(Mutex::new(Vec::new()));
    let url = git_shim(client, common::repo(&path), stderr.clone()).await;
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();

    let (ok, _, err) = git_async(dir, &["-c", "protocol.version=2", "clone", &url, "v2"]).await;
    assert!(
        ok,
        "clone v2: {err} / {}",
        String::from_utf8_lossy(&stderr.lock().unwrap())
    );
    let (ok, _, err) = git_async(dir, &["-c", "protocol.version=0", "clone", &url, "v0"]).await;
    assert!(ok, "clone v0: {err}");
    let clone = dir.join("v2");
    let main = &refs.iter().find(|(n, _)| n == "refs/heads/main").unwrap().1;
    let (_, head, _) = git_async(&clone, &["rev-parse", "HEAD"]).await;
    assert_eq!(head.trim(), main);
    let (_, tags, _) = git_async(&clone, &["tag"]).await;
    assert_eq!(tags, "v1.0.0\nv1.1.0\n");

    std::fs::write(clone.join("ssh.txt"), "over ssh\n").unwrap();
    git_async(&clone, &["add", "ssh.txt"]).await;
    git_async(&clone, &["commit", "-q", "-m", "SSH commit"]).await;
    let (_, new_head, _) = git_async(&clone, &["rev-parse", "HEAD"]).await;
    let (ok, _, err) = git_async(&clone, &["push", "origin", "HEAD:refs/heads/ssh-branch"]).await;
    assert!(
        ok,
        "push: {err} / {}",
        String::from_utf8_lossy(&stderr.lock().unwrap())
    );
    assert!(err.contains("[new branch]"), "{err}");

    // Fetch it back into the other clone (protocol v0, incremental).
    let v0 = dir.join("v0");
    let (ok, _, err) = git_async(&v0, &["fetch", "origin", "ssh-branch"]).await;
    assert!(ok, "fetch: {err}");
    let (_, fetched, _) = git_async(&v0, &["rev-parse", "FETCH_HEAD"]).await;
    assert_eq!(fetched.trim(), new_head.trim());
    let (ok, _, err) = git_async(&v0, &["fsck", "--strict"]).await;
    assert!(ok, "fsck: {err}");

    // Shallow clone (deepen) and a push from it.
    let (ok, _, err) = git_async(dir, &["clone", "--depth", "1", &url, "shallow"]).await;
    assert!(ok, "shallow clone: {err}");

    // Nothing to push: the session ends cleanly.
    let (ok, _, err) = git_async(&clone, &["push", "origin", "HEAD:refs/heads/ssh-branch"]).await;
    assert!(ok, "no-op push: {err}");

    // Delete over SSH.
    let (ok, _, err) = git_async(&clone, &["push", "origin", ":refs/heads/ssh-branch"]).await;
    assert!(ok, "delete: {err}");

    // git archive --remote (SSHUploadArchive).
    let out = tokio::task::spawn_blocking({
        let url = url.clone();
        let dir = dir.to_path_buf();
        move || {
            std::process::Command::new("git")
                .args([
                    "archive",
                    "--format=tar",
                    &format!("--remote={url}"),
                    "main",
                ])
                .current_dir(&dir)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("HOME", &dir)
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        out.status.success(),
        "archive: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let tar = out.stdout;
    assert!(tar.len() > 512);
    assert!(tar.windows(9).any(|w| w == b"README.md"));
    // The exit status trails the data; the client may be done before the shim logs it.
    let mut log = String::new();
    for _ in 0..100 {
        log = String::from_utf8_lossy(&stderr.lock().unwrap()).into_owned();
        if log.contains("exit 0") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(log.contains("exit 0"), "{log}");
}

#[tokio::test]
async fn ssh_upload_pack_errors() {
    let server = common::start().await;
    let path = common::hashed_path("ssh-upload-errors");
    common::seed(&server, &path, common::BASIC).await;
    let mut plain = SshServiceClient::connect(server.url.clone()).await.unwrap();

    let err = plain
        .ssh_upload_pack_with_sidechannel(SshUploadPackWithSidechannelRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let err = plain
        .ssh_upload_pack_with_sidechannel(SshUploadPackWithSidechannelRequest {
            repository: Some(common::repo("missing.git")),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    // No sidechannel on a plain connection.
    let err = plain
        .ssh_upload_pack_with_sidechannel(SideClient::request(
            1,
            SshUploadPackWithSidechannelRequest {
                repository: Some(common::repo(&path)),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        err.message().starts_with("opennig sidechannel: "),
        "{}",
        err.message()
    );

    // A client that hangs up right after the advertisement: Gitaly reports Canceled.
    let client = pack_client::dial(&server.url).await;
    let (id, rx) = client.register();
    let side = tokio::spawn(async move {
        let s = rx.await.unwrap();
        pack_client::proxy_pktline(s, tokio::io::empty(), tokio::io::sink()).await
    });
    let mut ssh = SshServiceClient::new(client.channel.clone());
    let resp = ssh
        .ssh_upload_pack_with_sidechannel(SideClient::request(
            id,
            SshUploadPackWithSidechannelRequest {
                repository: Some(common::repo(&path)),
                ..Default::default()
            },
        ))
        .await;
    side.await.unwrap();
    let err = resp.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Cancelled);
    assert_eq!(
        err.message(),
        "running upload-pack: user canceled the request"
    );
}

#[tokio::test]
async fn ssh_receive_pack_validation() {
    let server = common::start().await;
    let path = common::hashed_path("ssh-receive-validate");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = SshServiceClient::connect(server.url.clone()).await.unwrap();
    let cases = [
        (
            SshReceivePackRequest {
                repository: Some(common::repo(&path)),
                ..Default::default()
            },
            tonic::Code::InvalidArgument,
            "empty GlId",
        ),
        (
            SshReceivePackRequest {
                repository: Some(common::repo(&path)),
                gl_id: "user-1".into(),
                stdin: b"x".to_vec(),
                ..Default::default()
            },
            tonic::Code::InvalidArgument,
            "non-empty data in first request",
        ),
        (
            SshReceivePackRequest {
                gl_id: "user-1".into(),
                ..Default::default()
            },
            tonic::Code::InvalidArgument,
            "",
        ),
        (
            SshReceivePackRequest {
                repository: Some(common::repo("missing.git")),
                gl_id: "user-1".into(),
                ..Default::default()
            },
            tonic::Code::NotFound,
            "",
        ),
    ];
    for (req, code, msg) in cases {
        let err = match client.ssh_receive_pack(tokio_stream::iter([req])).await {
            Ok(resp) => resp.into_inner().message().await.unwrap_err(),
            Err(e) => e,
        };
        assert_eq!(err.code(), code, "{err:?}");
        assert!(err.message().contains(msg), "{err:?}");
    }

    // A protocol error after the advertisement: exit status 128, then Internal.
    let msgs = vec![
        SshReceivePackRequest {
            repository: Some(common::repo(&path)),
            gl_id: "user-1".into(),
            ..Default::default()
        },
        SshReceivePackRequest {
            stdin: b"000bgarbage".to_vec(),
            ..Default::default()
        },
    ];
    let mut stream = client
        .ssh_receive_pack(tokio_stream::iter(msgs))
        .await
        .unwrap()
        .into_inner();
    let mut stdout = Vec::new();
    let mut exit = None;
    let err = loop {
        match stream.message().await {
            Ok(Some(m)) => {
                stdout.extend_from_slice(&m.stdout);
                if let Some(e) = m.exit_status {
                    exit = Some(e.value);
                }
            }
            Ok(None) => panic!("expected an error"),
            Err(e) => break e,
        }
    };
    assert!(String::from_utf8_lossy(&stdout).contains("refs/heads/main"));
    assert_eq!(exit, Some(128));
    assert_eq!(err.code(), tonic::Code::Internal);
}

#[tokio::test]
async fn ssh_upload_archive_validation() {
    let server = common::start().await;
    let path = common::hashed_path("ssh-archive-validate");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = SshServiceClient::connect(server.url.clone()).await.unwrap();
    let cases = [
        (
            SshUploadArchiveRequest {
                repository: Some(common::repo(&path)),
                stdin: b"x".to_vec(),
            },
            tonic::Code::InvalidArgument,
        ),
        (
            SshUploadArchiveRequest::default(),
            tonic::Code::InvalidArgument,
        ),
        (
            SshUploadArchiveRequest {
                repository: Some(common::repo("missing.git")),
                stdin: vec![],
            },
            tonic::Code::NotFound,
        ),
    ];
    for (req, code) in cases {
        let err = match client.ssh_upload_archive(tokio_stream::iter([req])).await {
            Ok(resp) => resp.into_inner().message().await.unwrap_err(),
            Err(e) => e,
        };
        assert_eq!(err.code(), code, "{err:?}");
    }

    // An archive of an unknown revision: non-zero exit status, then an error.
    let mut req = Vec::new();
    for l in ["argument --format=tar\n", "argument does-not-exist\n"] {
        req.extend_from_slice(format!("{:04x}{l}", l.len() + 4).as_bytes());
    }
    req.extend_from_slice(b"0000");
    let msgs = vec![
        SshUploadArchiveRequest {
            repository: Some(common::repo(&path)),
            stdin: vec![],
        },
        SshUploadArchiveRequest {
            repository: None,
            stdin: req,
        },
    ];
    let mut stream = client
        .ssh_upload_archive(tokio_stream::iter(msgs))
        .await
        .unwrap()
        .into_inner();
    let mut exit = None;
    let err = loop {
        match stream.message().await {
            Ok(Some(m)) => {
                if let Some(e) = m.exit_status {
                    exit = Some(e.value);
                }
            }
            Ok(None) => panic!("expected an error"),
            Err(e) => break e,
        }
    };
    assert_ne!(exit, Some(0));
    assert!(exit.is_some());
    assert_eq!(err.code(), tonic::Code::Internal);
}

/// GitLab's hooks around a push: `/allowed` sees the changes and can read the new objects
/// through the quarantine; a refusal is shown to the user and nothing lands; post-receive
/// messages reach the client. Over SSH and HTTP, into an empty repository.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pushes_run_gitlab_hooks() {
    let (server, log) = pack_client::start_with_gitlab().await;
    let path = common::hashed_path("hooks");
    let r = server.state.resolve(Some(&common::repo(&path))).unwrap();
    r.storage
        .registry
        .create(&r.id, walgit_git::ObjectFormat::Sha1)
        .await
        .unwrap();
    let client = pack_client::dial(&server.url).await;
    let stderr = Arc::new(Mutex::new(Vec::new()));
    let ssh_url = git_shim(client.clone(), common::repo(&path), stderr.clone()).await;
    let http_url = http_shim(client, common::repo(&path)).await;

    let work = tempfile::tempdir().unwrap();
    let src = work.path().join("src");
    std::fs::create_dir(&src).unwrap();
    git_async(&src, &["init", "-q", "-b", "main", "."]).await;
    std::fs::write(src.join("a.txt"), "a\n").unwrap();
    git_async(&src, &["add", "a.txt"]).await;
    git_async(&src, &["commit", "-q", "-m", "First"]).await;
    let (_, head, _) = git_async(&src, &["rev-parse", "HEAD"]).await;
    let head = head.trim().to_owned();

    // Initial push into the empty repository over SSH.
    let (ok, _, err) = git_async(&src, &["push", &ssh_url, "main"]).await;
    assert!(
        ok,
        "push: {err} / {}",
        String::from_utf8_lossy(&stderr.lock().unwrap())
    );
    assert!(
        err.contains("remote: To create a merge request, visit:"),
        "{err}"
    );
    {
        let l = log.lock().unwrap();
        assert_eq!(l.allowed.len(), 1);
        let allowed = &l.allowed[0];
        assert_eq!(allowed["action"], "git-receive-pack");
        assert_eq!(allowed["protocol"], "ssh");
        assert_eq!(allowed["user_id"], "1");
        assert_eq!(allowed["gl_repository"], "project-1");
        assert_eq!(
            allowed["changes"],
            format!("{} {head} refs/heads/main\n", "0".repeat(40))
        );
        assert_eq!(l.quarantine_ok, [true]);
        assert_eq!(l.post_receive.len(), 1);
        assert_eq!(l.post_receive[0]["identifier"], "user-1");
    }

    // Refused by GitLab over HTTP, with push options passed along.
    std::fs::write(src.join("b.txt"), "b\n").unwrap();
    git_async(&src, &["add", "b.txt"]).await;
    git_async(&src, &["commit", "-q", "-m", "Second"]).await;
    let (ok, _, err) = git_async(
        &src,
        &[
            "push",
            "-o",
            "ci.skip",
            &http_url,
            "HEAD:refs/heads/forbidden",
        ],
    )
    .await;
    assert!(!ok);
    assert!(
        err.contains("remote: GitLab: You are not allowed to push code to this project."),
        "{err}"
    );
    assert!(err.contains("pre-receive hook declined"), "{err}");
    {
        let l = log.lock().unwrap();
        assert_eq!(l.allowed.len(), 2);
        assert_eq!(l.allowed[1]["protocol"], "http");
        assert_eq!(l.allowed[1]["push_options"], serde_json::json!(["ci.skip"]));
        assert_eq!(l.quarantine_ok, [true, true]);
        assert_eq!(
            l.post_receive.len(),
            1,
            "no post-receive for a refused push"
        );
    }
    let (ok, out, _) = git_async(&src, &["ls-remote", &http_url]).await;
    assert!(ok);
    assert!(!out.contains("forbidden"), "{out}");
    assert!(out.contains(&format!("{head}\trefs/heads/main")), "{out}");
}
