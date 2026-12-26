#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;
mod pack_client;

use gitaly_proto::smart_http_service_client::SmartHttpServiceClient;
use gitaly_proto::{
    AdvertiseBundleUriRequest, InfoRefsRequest, PostReceivePackRequest,
    PostUploadPackWithSidechannelRequest,
};
use pack_client::{SideClient, git_async, http_shim};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const HIDDEN: &str = r#"
git update-ref refs/merge-requests/1/head HEAD~1
git update-ref refs/keep-around/abc HEAD
git update-ref refs/tmp/xyz HEAD
"#;

async fn info_refs(
    client: &mut SmartHttpServiceClient<tonic::transport::Channel>,
    path: &str,
    receive: bool,
    git_protocol: &str,
) -> Result<String, tonic::Status> {
    let req = InfoRefsRequest {
        repository: Some(common::repo(path)),
        git_config_options: vec![],
        git_protocol: git_protocol.into(),
    };
    let mut stream = if receive {
        client.info_refs_receive_pack(req).await?.into_inner()
    } else {
        client.info_refs_upload_pack(req).await?.into_inner()
    };
    let mut out = Vec::new();
    while let Some(m) = stream.message().await? {
        out.extend_from_slice(&m.data);
    }
    Ok(String::from_utf8_lossy(&out).into_owned())
}

#[tokio::test]
async fn info_refs_upload_pack_advertises_like_git() {
    let server = common::start().await;
    let path = common::hashed_path("info-refs");
    let refs = common::seed(&server, &path, &format!("{}{HIDDEN}", common::BASIC)).await;
    let mut client = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    let body = info_refs(&mut client, &path, false, "").await.unwrap();
    assert!(
        body.starts_with("001e# service=git-upload-pack\n0000"),
        "{body}"
    );
    let main = refs.iter().find(|(n, _)| n == "refs/heads/main").unwrap();
    assert!(body.contains(&format!("{} HEAD\0", main.1)), "{body}");
    assert!(body.contains("symref=HEAD:refs/heads/main"));
    assert!(
        body.contains("allow-tip-sha1-in-want") || body.contains("allow-reachable-sha1-in-want")
    );
    assert!(body.contains("filter"));
    assert!(body.contains("refs/tags/v1.1.0^{}"));
    // Read-only internal refs are fetchable; hidden ones are not advertised.
    assert!(body.contains("refs/merge-requests/1/head"));
    assert!(!body.contains("refs/keep-around/"));
    assert!(!body.contains("refs/tmp/"));
    assert!(body.ends_with("0000"));

    let v2 = info_refs(&mut client, &path, false, "version=2")
        .await
        .unwrap();
    assert!(
        v2.starts_with("001e# service=git-upload-pack\n0000000eversion 2\n"),
        "{v2}"
    );
    assert!(v2.contains("ls-refs"));
    assert!(v2.contains("fetch="));
    assert!(!v2.contains("refs/heads/main"));
}

#[tokio::test]
async fn info_refs_receive_pack_hides_internal_refs() {
    let server = common::start().await;
    let path = common::hashed_path("info-refs-receive");
    common::seed(&server, &path, &format!("{}{HIDDEN}", common::BASIC)).await;
    let mut client = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    let body = info_refs(&mut client, &path, true, "").await.unwrap();
    assert!(
        body.starts_with("001f# service=git-receive-pack\n0000"),
        "{body}"
    );
    for cap in [
        "report-status",
        "delete-refs",
        "side-band-64k",
        "atomic",
        "push-options",
    ] {
        assert!(body.contains(cap), "missing {cap}: {body}");
    }
    assert!(body.contains("refs/heads/feature"));
    assert!(!body.contains("refs/merge-requests/"));
    assert!(!body.contains("refs/keep-around/"));
}

#[tokio::test]
async fn info_refs_errors() {
    let server = common::start().await;
    let mut client = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let missing = info_refs(&mut client, "does/not/exist.git", false, "")
        .await
        .unwrap_err();
    assert_eq!(missing.code(), tonic::Code::NotFound);

    let err = client
        .info_refs_upload_pack(InfoRefsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let err = client
        .info_refs_receive_pack(InfoRefsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn post_upload_pack_ls_refs_over_sidechannel() {
    let server = common::start().await;
    let path = common::hashed_path("upload-pack-ls-refs");
    let refs = common::seed(&server, &path, common::BASIC).await;
    let client = pack_client::dial(&server.url).await;

    let (resp, out) = client
        .post_upload_pack(
            PostUploadPackWithSidechannelRequest {
                repository: Some(common::repo(&path)),
                git_config_options: vec![],
                git_protocol: "version=2".into(),
            },
            pack_client::ls_refs_request(),
        )
        .await;
    let resp = resp.unwrap();
    let out = String::from_utf8(out.unwrap()).unwrap();
    let main = refs.iter().find(|(n, _)| n == "refs/heads/main").unwrap();
    assert!(
        out.contains(&format!("{} HEAD symref-target:refs/heads/main\n", main.1)),
        "{out}"
    );
    assert!(out.contains("refs/tags/v1.1.0 peeled:"));
    assert!(out.ends_with("0000"));
    let stats = resp.packfile_negotiation_statistics.unwrap();
    assert_eq!(stats.wants, 0);
    assert!(stats.packets > 0);
}

#[tokio::test]
async fn post_upload_pack_errors() {
    let server = common::start().await;
    let path = common::hashed_path("upload-pack-errors");
    common::seed(&server, &path, common::BASIC).await;

    // Plain gRPC (no backchannel): validation first, then the sidechannel fails.
    let mut plain = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let err = plain
        .post_upload_pack_with_sidechannel(PostUploadPackWithSidechannelRequest {
            repository: Some(common::repo("nope.git")),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    let err = plain
        .post_upload_pack_with_sidechannel(PostUploadPackWithSidechannelRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let err = plain
        .post_upload_pack_with_sidechannel(PostUploadPackWithSidechannelRequest {
            repository: Some(common::repo(&path)),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(
        err.message()
            .contains("sidechannel-id not found in incoming metadata"),
        "{}",
        err.message()
    );
    let err = plain
        .post_upload_pack_with_sidechannel(SideClient::request(
            7,
            PostUploadPackWithSidechannelRequest {
                repository: Some(common::repo(&path)),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::Internal);
    assert!(err.message().contains("non-multiplexed connection"));

    // Invalid config option.
    let client = pack_client::dial(&server.url).await;
    let (resp, _) = client
        .post_upload_pack(
            PostUploadPackWithSidechannelRequest {
                repository: Some(common::repo(&path)),
                git_config_options: vec!["no-equals-sign".into()],
                git_protocol: String::new(),
            },
            b"0000".to_vec(),
        )
        .await;
    assert_eq!(resp.unwrap_err().code(), tonic::Code::InvalidArgument);

    // A want for an object that does not exist: upload-pack dies.
    let mut body = Vec::new();
    let want = format!("want {} side-band-64k\n", "1".repeat(40));
    body.extend_from_slice(format!("{:04x}{want}", want.len() + 4).as_bytes());
    body.extend_from_slice(b"00000009done\n");
    let (resp, _) = client
        .post_upload_pack(
            PostUploadPackWithSidechannelRequest {
                repository: Some(common::repo(&path)),
                git_config_options: vec![],
                git_protocol: String::new(),
            },
            body,
        )
        .await;
    let err = resp.unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err:?}");
    assert!(
        err.message()
            .starts_with("running upload-pack: waiting for upload-pack: exit status 128")
    );
}

#[tokio::test]
async fn advertise_bundle_uri_answers_bundle_uri_command() {
    let server = common::start().await;
    let path = common::hashed_path("bundle-uri");
    common::seed(&server, &path, common::BASIC).await;
    let client = pack_client::dial(&server.url).await;

    let (id, rx) = client.register();
    let side = tokio::spawn(async move {
        let mut s = rx.await.unwrap();
        let mut body = Vec::new();
        for l in ["command=bundle-uri\n", "agent=git/test\n"] {
            body.extend_from_slice(format!("{:04x}{l}", l.len() + 4).as_bytes());
        }
        body.extend_from_slice(b"00010000");
        pack_client::write_framed(&mut s, &body).await;
        s.write_all(b"0000").await.unwrap();
        let mut out = Vec::new();
        s.read_to_end(&mut out).await.unwrap();
        out
    });
    let mut smart = SmartHttpServiceClient::new(client.channel.clone());
    let resp = smart
        .advertise_bundle_uri(SideClient::request(
            id,
            AdvertiseBundleUriRequest {
                repository: Some(common::repo(&path)),
                git_config_options: vec![],
                git_protocol: "version=2".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    // No bundles configured: an empty answer, not "invalid command".
    assert_eq!(side.await.unwrap(), b"0000");
    assert!(resp.packfile_negotiation_statistics.is_some());
}

#[tokio::test]
async fn post_receive_pack_validation() {
    let server = common::start().await;
    let path = common::hashed_path("receive-validate");
    common::seed(&server, &path, common::BASIC).await;
    let mut client = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let cases = [
        (
            PostReceivePackRequest {
                repository: Some(common::repo(&path)),
                ..Default::default()
            },
            tonic::Code::InvalidArgument,
            "empty GlId",
        ),
        (
            PostReceivePackRequest {
                repository: Some(common::repo(&path)),
                gl_id: "user-1".into(),
                data: b"x".to_vec(),
                ..Default::default()
            },
            tonic::Code::InvalidArgument,
            "non-empty Data",
        ),
        (
            PostReceivePackRequest {
                gl_id: "user-1".into(),
                ..Default::default()
            },
            tonic::Code::InvalidArgument,
            "",
        ),
        (
            PostReceivePackRequest {
                repository: Some(common::repo("missing.git")),
                gl_id: "user-1".into(),
                ..Default::default()
            },
            tonic::Code::NotFound,
            "",
        ),
    ];
    for (req, code, msg) in cases {
        let err = match client.post_receive_pack(tokio_stream::iter([req])).await {
            Ok(resp) => resp.into_inner().message().await.unwrap_err(),
            Err(e) => e,
        };
        assert_eq!(err.code(), code, "{err:?}");
        assert!(err.message().contains(msg), "{err:?}");
    }
}

/// Real git over smart HTTP through a Workhorse stand-in: clone (v0 and v2), push a branch,
/// push a tag and delete, fetch it back, and the in-band failures git reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn git_clone_push_fetch_over_http() {
    let server = common::start().await;
    let path = common::hashed_path("http-roundtrip");
    let refs = common::seed(&server, &path, common::BASIC).await;
    let client = pack_client::dial(&server.url).await;
    let url = http_shim(client, common::repo(&path)).await;
    let work = tempfile::tempdir().unwrap();
    let dir = work.path();

    // Clone with protocol v2 and v0.
    let (ok, _, err) = git_async(dir, &["-c", "protocol.version=2", "clone", &url, "v2"]).await;
    assert!(ok, "clone v2: {err}");
    let (ok, _, err) = git_async(dir, &["-c", "protocol.version=0", "clone", &url, "v0"]).await;
    assert!(ok, "clone v0: {err}");
    let clone = dir.join("v2");
    let (_, head, _) = git_async(&clone, &["rev-parse", "HEAD"]).await;
    let main = &refs.iter().find(|(n, _)| n == "refs/heads/main").unwrap().1;
    assert_eq!(head.trim(), main);
    let (ok, _, err) = git_async(&clone, &["fsck", "--strict"]).await;
    assert!(ok, "fsck: {err}");

    // Push a new branch with a new commit, and a tag.
    std::fs::write(clone.join("new.txt"), "new\n").unwrap();
    git_async(&clone, &["add", "new.txt"]).await;
    let (ok, _, err) = git_async(&clone, &["commit", "-q", "-m", "New commit"]).await;
    assert!(ok, "{err}");
    let (_, new_head, _) = git_async(&clone, &["rev-parse", "HEAD"]).await;
    let new_head = new_head.trim().to_owned();
    let (ok, _, err) = git_async(
        &clone,
        &[
            "push",
            "-o",
            "ci.skip",
            "origin",
            "HEAD:refs/heads/pushed",
            "HEAD:refs/tags/t1",
        ],
    )
    .await;
    assert!(ok, "push: {err}");
    assert!(err.contains("[new branch]"), "{err}");

    // The server has it (read back through the RPCs and a fresh clone).
    let mut smart = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();
    let adv = info_refs(&mut smart, &path, false, "").await.unwrap();
    assert!(
        adv.contains(&format!("{new_head} refs/heads/pushed")),
        "{adv}"
    );
    let (ok, _, err) = git_async(dir, &["clone", "-q", "-b", "pushed", &url, "again"]).await;
    assert!(ok, "re-clone: {err}");
    assert_eq!(
        std::fs::read_to_string(dir.join("again/new.txt")).unwrap(),
        "new\n"
    );

    // Incremental fetch into the v0 clone.
    let (ok, _, err) = git_async(&dir.join("v0"), &["fetch", "origin", "pushed"]).await;
    assert!(ok, "fetch: {err}");
    let (_, fetched, _) = git_async(&dir.join("v0"), &["rev-parse", "FETCH_HEAD"]).await;
    assert_eq!(fetched.trim(), new_head);

    // Stale push from the other clone is rejected (non-fast-forward is client-side; force it).
    let v0 = dir.join("v0");
    std::fs::write(v0.join("other.txt"), "x\n").unwrap();
    git_async(&v0, &["add", "other.txt"]).await;
    git_async(&v0, &["commit", "-q", "-m", "Other"]).await;
    let (ok, _, err) = git_async(
        &v0,
        &["push", "--force", "origin", "HEAD:refs/heads/pushed"],
    )
    .await;
    assert!(ok, "force push: {err}");

    // Delete the branch.
    let (ok, _, err) = git_async(&clone, &["push", "origin", ":refs/heads/pushed"]).await;
    assert!(ok, "delete: {err}");
    assert!(err.contains("[deleted]"), "{err}");
    let adv = info_refs(&mut smart, &path, false, "").await.unwrap();
    assert!(!adv.contains("refs/heads/pushed"));
    assert!(adv.contains("refs/tags/t1"));

    // Hidden refs are refused.
    let (ok, _, err) = git_async(
        &clone,
        &["push", "origin", "HEAD:refs/merge-requests/9/head"],
    )
    .await;
    assert!(!ok);
    assert!(err.contains("deny updating a hidden ref"), "{err}");

    // Atomic push where one ref is stale: nothing lands.
    let (ok, _, err) = git_async(
        &clone,
        &[
            "push",
            "--atomic",
            "--force-with-lease=refs/heads/feature:0000000000000000000000000000000000000001",
            "origin",
            "HEAD:refs/heads/feature",
            "HEAD:refs/heads/atomic-new",
        ],
    )
    .await;
    assert!(!ok, "{err}");
    let adv = info_refs(&mut smart, &path, false, "").await.unwrap();
    assert!(!adv.contains("refs/heads/atomic-new"), "{adv}");
}

/// Raw receive-pack requests (as Workhorse forwards them) for what a real client never sends:
/// a stale old value is refused with `failed to update ref` while the other refs of the
/// non-atomic push land (pack included); the same push with `atomic` lands nothing.
async fn raw_push(
    client: &mut SmartHttpServiceClient<tonic::transport::Channel>,
    path: &str,
    commands: &[String],
    caps: &str,
    pack: &[u8],
) -> String {
    let mut body = Vec::new();
    for (i, c) in commands.iter().enumerate() {
        let line = if i == 0 {
            format!("{c}\0{caps}\n")
        } else {
            format!("{c}\n")
        };
        body.extend_from_slice(format!("{:04x}{line}", line.len() + 4).as_bytes());
    }
    body.extend_from_slice(b"0000");
    body.extend_from_slice(pack);
    let msgs = vec![
        PostReceivePackRequest {
            repository: Some(common::repo(path)),
            gl_id: "user-1".into(),
            ..Default::default()
        },
        PostReceivePackRequest {
            data: body,
            ..Default::default()
        },
    ];
    let mut stream = client
        .post_receive_pack(tokio_stream::iter(msgs))
        .await
        .unwrap()
        .into_inner();
    let mut out = Vec::new();
    while let Some(m) = stream.message().await.unwrap() {
        out.extend_from_slice(&m.data);
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[tokio::test]
async fn post_receive_pack_stale_old_value_and_atomic() {
    let server = common::start().await;
    let path = common::hashed_path("receive-stale");
    let refs = common::seed(&server, &path, common::BASIC).await;
    let main = &refs.iter().find(|(n, _)| n == "refs/heads/main").unwrap().1;
    let zero = "0".repeat(40);
    let mut client = SmartHttpServiceClient::connect(server.url.clone())
        .await
        .unwrap();

    // A new orphan commit and its pack.
    let work = tempfile::tempdir().unwrap();
    pack_client::git(work.path(), &["init", "-q", "."]);
    std::fs::write(work.path().join("o.txt"), "orphan\n").unwrap();
    pack_client::git(work.path(), &["add", "o.txt"]);
    pack_client::git(work.path(), &["commit", "-q", "-m", "Orphan"]);
    let (_, commit, _) = pack_client::git(work.path(), &["rev-parse", "HEAD"]);
    let commit = commit.trim().to_owned();
    let mut child = std::process::Command::new("git")
        .args(["pack-objects", "--stdout", "-q", "--revs"])
        .current_dir(work.path())
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        child.stdin.take().unwrap().write_all(b"HEAD\n").unwrap();
    }
    let pack = child.wait_with_output().unwrap().stdout;

    // Atomic: the stale ref sinks the whole push.
    let text = raw_push(
        &mut client,
        &path,
        &[
            format!("{main} {commit} refs/heads/feature"),
            format!("{zero} {commit} refs/heads/orphan"),
        ],
        "report-status atomic",
        &pack,
    )
    .await;
    assert!(text.contains("unpack ok"), "{text}");
    assert!(
        text.contains("ng refs/heads/feature atomic transaction failed"),
        "{text}"
    );
    assert!(
        text.contains("ng refs/heads/orphan atomic transaction failed"),
        "{text}"
    );
    let adv = info_refs(&mut client, &path, false, "").await.unwrap();
    assert!(!adv.contains("refs/heads/orphan"));

    // Non-atomic with side-band: the stale ref fails, the new one lands with its objects.
    let text = raw_push(
        &mut client,
        &path,
        &[
            format!("{main} {commit} refs/heads/feature"),
            format!("{zero} {commit} refs/heads/orphan"),
        ],
        "report-status side-band-64k",
        &pack,
    )
    .await;
    assert!(text.contains("unpack ok"), "{text}");
    assert!(
        text.contains("ng refs/heads/feature failed to update ref"),
        "{text}"
    );
    assert!(text.contains("ok refs/heads/orphan"), "{text}");
    assert!(text.ends_with("0000"), "{text}");
    let adv = info_refs(&mut client, &path, false, "").await.unwrap();
    assert!(
        adv.contains(&format!("{commit} refs/heads/orphan")),
        "{adv}"
    );

    // Objects missing from the pack: connectivity fails for that ref only.
    let missing = "1".repeat(40);
    let text = raw_push(
        &mut client,
        &path,
        &[
            format!("{zero} {missing} refs/heads/broken"),
            format!("{zero} {main} refs/heads/copy"),
        ],
        "report-status-v2",
        &pack,
    )
    .await;
    assert!(
        text.contains("ng refs/heads/broken missing necessary objects"),
        "{text}"
    );
    assert!(text.contains("ok refs/heads/copy"), "{text}");

    // A corrupt pack: unpack fails, nothing lands.
    let text = raw_push(
        &mut client,
        &path,
        &[format!("{zero} {commit} refs/heads/corrupt")],
        "report-status",
        b"PACK\0\0\0\x02\0\0\0\x01garbage",
    )
    .await;
    assert!(text.contains("unpack index-pack abnormal exit"), "{text}");
    assert!(
        text.contains("ng refs/heads/corrupt unpacker error"),
        "{text}"
    );

    // A funny ref name.
    let text = raw_push(
        &mut client,
        &path,
        &[format!("{zero} {main} refs/heads/a..b")],
        "report-status",
        &pack,
    )
    .await;
    assert!(text.contains("ng refs/heads/a..b funny refname"), "{text}");
}

/// Interop with Gitaly's own Go client — `gitalyclient.DialSidechannel` over hashicorp yamux,
/// exactly what Workhorse and gitlab-shell link — including multi-MiB transfers in both
/// directions (yamux flow control). Runs when `WALGIT_GO_INTEROP` names a binary built from
/// `tests/go_interop` (`go mod tidy && go build -o interop .`); a no-op otherwise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn go_client_interop() {
    let Some(bin) = std::env::var_os("WALGIT_GO_INTEROP") else {
        return;
    };
    let server = common::start().await;
    let path = common::hashed_path("go-interop");
    common::seed(
        &server,
        &path,
        &format!(
            "{}\nhead -c 6000000 /dev/urandom > big.bin\ngit add big.bin\ngit commit -q -m big\n",
            common::BASIC
        ),
    )
    .await;
    let work = tempfile::tempdir().unwrap();
    let addr = server.url.trim_start_matches("http://").to_owned();
    let workdir = work.path().to_path_buf();
    let out = tokio::task::spawn_blocking(move || {
        std::process::Command::new(bin)
            .args([addr.as_str(), common::STORAGE, path.as_str()])
            .arg(&workdir)
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    let report = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    println!("{report}");
    assert!(out.status.success(), "{report}");
    assert!(report.contains("all interop checks passed"), "{report}");
}
