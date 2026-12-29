#![allow(clippy::unwrap_used, clippy::expect_used, deprecated)]

mod common;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use gitaly_proto::repository_service_client::RepositoryServiceClient;
use gitaly_proto::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::Code;
use tonic::transport::Channel;
use walgit_gitaly::AppState;
use walgit_gitaly::state::Storage;

use common::{BASIC, TestServer, hashed_path, repo, seed};

/// Anything with a server state and URL (the common harness, or the two-storage server).
trait Srv {
    fn state(&self) -> &Arc<AppState>;
    fn url(&self) -> String;
}

impl Srv for TestServer {
    fn state(&self) -> &Arc<AppState> {
        &self.state
    }
    fn url(&self) -> String {
        self.url.clone()
    }
}

async fn client(server: &impl Srv) -> RepositoryServiceClient<Channel> {
    RepositoryServiceClient::connect(server.url())
        .await
        .unwrap()
}

/// Run git in the synced copy of `path` and return trimmed stdout ("" on failure).
async fn git(server: &impl Srv, path: &str, args: &[&str]) -> String {
    let open = server.state().open(Some(&repo(path))).await.unwrap();
    let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
    open.read(|dir| async move {
        let out = walgit_gitaly::git::run_raw(&dir, &args, None).await?;
        Ok(out.stdout_str().trim().to_owned())
    })
    .await
    .unwrap()
}

async fn refs(server: &impl Srv, path: &str) -> Vec<(String, String)> {
    git(
        server,
        path,
        &["for-each-ref", "--format=%(refname) %(objectname)"],
    )
    .await
    .lines()
    .filter_map(|l| l.split_once(' '))
    .map(|(a, b)| (a.to_owned(), b.to_owned()))
    .collect()
}

async fn exists(server: &impl Srv, path: &str) -> bool {
    server
        .state()
        .resolve(Some(&repo(path)))
        .unwrap()
        .exists()
        .await
        .unwrap()
}

/// A non-bare git repository on disk built by `script`.
fn local_repo(script: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("set -e\ngit init -q -b main .\n{script}\n"))
        .current_dir(dir.path())
        .env("GIT_AUTHOR_NAME", "Jane Doe")
        .env("GIT_AUTHOR_EMAIL", "jane@example.com")
        .env("GIT_COMMITTER_NAME", "Jane Doe")
        .env("GIT_COMMITTER_EMAIL", "jane@example.com")
        .env("GIT_AUTHOR_DATE", "2024-01-01T00:00:00Z")
        .env("GIT_COMMITTER_DATE", "2024-01-01T00:00:00Z")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", dir.path())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    dir
}

fn sh(dir: &Path, script: &str) -> String {
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(script)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Jane Doe")
        .env("GIT_AUTHOR_EMAIL", "jane@example.com")
        .env("GIT_COMMITTER_NAME", "Jane Doe")
        .env("GIT_COMMITTER_EMAIL", "jane@example.com")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("HOME", dir)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn has_detail(status: &tonic::Status, type_name: &str) -> bool {
    let needle = format!("type.googleapis.com/{type_name}");
    status
        .details()
        .windows(needle.len())
        .any(|w| w == needle.as_bytes())
}

async fn collect<T>(mut stream: tonic::Streaming<T>, data: impl Fn(T) -> Vec<u8>) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(msg) = stream.message().await.unwrap() {
        out.extend(data(msg));
    }
    out
}

/// Entries of a tar archive.
fn tar_list(data: &[u8], extra: &[&str]) -> Vec<String> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("a.tar");
    std::fs::write(&file, data).unwrap();
    let out = std::process::Command::new("tar")
        .args(extra)
        .arg("-tf")
        .arg(&file)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(str::to_owned)
        .collect()
}

async fn create(c: &mut RepositoryServiceClient<Channel>, path: &str) {
    c.create_repository(CreateRepositoryRequest {
        repository: Some(repo(path)),
        ..Default::default()
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn repository_exists() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("exists");
    let ask = |r: Option<Repository>| RepositoryExistsRequest { repository: r };

    let resp = c.repository_exists(ask(Some(repo(&path)))).await.unwrap();
    assert!(!resp.into_inner().exists);
    seed(&server, &path, BASIC).await;
    let resp = c.repository_exists(ask(Some(repo(&path)))).await.unwrap();
    assert!(resp.into_inner().exists);

    let err = c.repository_exists(ask(None)).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let mut bad = repo(&path);
    bad.storage_name = "nope".into();
    let err = c.repository_exists(ask(Some(bad))).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn create_and_remove_repository() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("create");

    create(&mut c, &path).await;
    assert!(exists(&server, &path).await);
    assert_eq!(
        git(&server, &path, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/main"
    );
    let fmt = c
        .object_format(ObjectFormatRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fmt.format, ObjectFormat::Sha1 as i32);

    let err = c
        .create_repository(CreateRepositoryRequest {
            repository: Some(repo(&path)),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    assert_eq!(
        err.message(),
        "creating repository: repository exists already"
    );

    c.remove_repository(RemoveRepositoryRequest {
        repository: Some(repo(&path)),
    })
    .await
    .unwrap();
    assert!(!exists(&server, &path).await);
    let err = c
        .remove_repository(RemoveRepositoryRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn create_repository_options() {
    let server = common::start().await;
    let mut c = client(&server).await;

    let path = hashed_path("develop");
    c.create_repository(CreateRepositoryRequest {
        repository: Some(repo(&path)),
        default_branch: b"develop".to_vec(),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        git(&server, &path, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/develop"
    );

    let path = hashed_path("sha256");
    c.create_repository(CreateRepositoryRequest {
        repository: Some(repo(&path)),
        object_format: ObjectFormat::Sha256 as i32,
        ..Default::default()
    })
    .await
    .unwrap();
    let fmt = c
        .object_format(ObjectFormatRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(fmt.format, ObjectFormat::Sha256 as i32);

    let err = c
        .create_repository(CreateRepositoryRequest {
            repository: Some(repo(&hashed_path("bad-format"))),
            object_format: 3,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .create_repository(CreateRepositoryRequest {
            repository: Some(repo(&hashed_path("bad-branch"))),
            default_branch: b"./.lock".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert!(!exists(&server, &hashed_path("bad-branch")).await);

    let err = c
        .object_format(ObjectFormatRequest {
            repository: Some(repo(&hashed_path("missing"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn sizes_and_info() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("sizes");
    seed(&server, &path, BASIC).await;
    let r = || Some(repo(&path));

    let info = c
        .repository_info(RepositoryInfoRequest { repository: r() })
        .await
        .unwrap()
        .into_inner();
    assert!(info.size > 0);
    let objects = info.objects.unwrap();
    assert!(objects.size > 0 && objects.packfile_count >= 1);
    let size = c
        .repository_size(RepositorySizeRequest { repository: r() })
        .await
        .unwrap()
        .into_inner()
        .size;
    assert_eq!(size, i64::try_from(info.size / 1024).unwrap());
    let dir = c
        .get_object_directory_size(GetObjectDirectorySizeRequest { repository: r() })
        .await
        .unwrap()
        .into_inner()
        .size;
    assert_eq!(dir, size);

    let missing = Some(repo(&hashed_path("nope")));
    for code in [
        c.repository_size(RepositorySizeRequest {
            repository: missing.clone(),
        })
        .await
        .unwrap_err()
        .code(),
        c.repository_info(RepositoryInfoRequest {
            repository: missing.clone(),
        })
        .await
        .unwrap_err()
        .code(),
    ] {
        assert_eq!(code, Code::NotFound);
    }
}

#[tokio::test]
async fn objects_size() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("objsize");
    seed(&server, &path, BASIC).await;

    let req = ObjectsSizeRequest {
        repository: Some(repo(&path)),
        revisions: vec![b"refs/heads/main".to_vec()],
    };
    let size = c
        .objects_size(tokio_stream::iter(vec![req]))
        .await
        .unwrap()
        .into_inner()
        .size;
    assert!(size > 0);

    let req = ObjectsSizeRequest {
        repository: Some(repo(&path)),
        revisions: vec![b"refs/heads/nope".to_vec()],
    };
    let err = c
        .objects_size(tokio_stream::iter(vec![req]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let req = ObjectsSizeRequest {
        repository: Some(repo(&path)),
        revisions: vec![],
    };
    let err = c
        .objects_size(tokio_stream::iter(vec![req]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn has_local_branches() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let empty = hashed_path("empty");
    create(&mut c, &empty).await;
    let full = hashed_path("full");
    seed(&server, &full, BASIC).await;
    let ask = |p: &str| HasLocalBranchesRequest {
        repository: Some(repo(p)),
    };
    assert!(
        !c.has_local_branches(ask(&empty))
            .await
            .unwrap()
            .into_inner()
            .value
    );
    assert!(
        c.has_local_branches(ask(&full))
            .await
            .unwrap()
            .into_inner()
            .value
    );
    let err = c
        .has_local_branches(ask(&hashed_path("x")))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn find_merge_base() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("mergebase");
    seed(&server, &path, BASIC).await;
    let expected = git(&server, &path, &["rev-parse", "main~1"]).await;
    let ask = |revs: &[&str]| FindMergeBaseRequest {
        repository: Some(repo(&path)),
        revisions: revs.iter().map(|r| r.as_bytes().to_vec()).collect(),
    };
    let base = c.find_merge_base(ask(&["main", "feature"])).await.unwrap();
    assert_eq!(base.into_inner().base, expected);
    let base = c.find_merge_base(ask(&["main", "nope"])).await.unwrap();
    assert_eq!(base.into_inner().base, "");
    let err = c.find_merge_base(ask(&["main"])).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn write_ref() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("writeref");
    seed(&server, &path, BASIC).await;
    let main = git(&server, &path, &["rev-parse", "main"]).await;
    let feature = git(&server, &path, &["rev-parse", "feature"]).await;
    let req = |r: &str, rev: &str, old: &str| WriteRefRequest {
        repository: Some(repo(&path)),
        r#ref: r.as_bytes().to_vec(),
        revision: rev.as_bytes().to_vec(),
        old_revision: old.as_bytes().to_vec(),
    };

    c.write_ref(req("HEAD", "refs/heads/feature", ""))
        .await
        .unwrap();
    assert_eq!(
        git(&server, &path, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/feature"
    );

    c.write_ref(req("refs/merge-requests/1/head", "main", ""))
        .await
        .unwrap();
    assert_eq!(
        git(&server, &path, &["rev-parse", "refs/merge-requests/1/head"]).await,
        main
    );
    c.write_ref(req("refs/merge-requests/1/head", &feature, &main))
        .await
        .unwrap();
    assert_eq!(
        git(&server, &path, &["rev-parse", "refs/merge-requests/1/head"]).await,
        feature
    );
    let err = c
        .write_ref(req("refs/merge-requests/1/head", &main, &main))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);

    let err = c
        .write_ref(req("refs/heads/x", "does-not-exist", ""))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(has_detail(&err, "gitaly.ReferenceNotFoundError"));
    let err = c.write_ref(req("main", "main", "")).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "ref has to be a full reference");
    let err = c.write_ref(req("refs/heads/x", "", "")).await.unwrap_err();
    assert_eq!(err.message(), "invalid revision: empty revision");

    // Deletion with the all-zero object id.
    c.write_ref(req("refs/merge-requests/1/head", &"0".repeat(40), &feature))
        .await
        .unwrap();
    assert!(
        !refs(&server, &path)
            .await
            .iter()
            .any(|(n, _)| n == "refs/merge-requests/1/head")
    );
}

#[tokio::test]
async fn find_license() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let ask = |p: &str| FindLicenseRequest {
        repository: Some(repo(p)),
    };

    let mit = hashed_path("mit");
    seed(
        &server,
        &mit,
        r#"cat > LICENSE <<'EOF'
MIT License

Copyright (c) 2024 Jane

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction.
EOF
echo readme > README.md
git add . && git commit -q -m license"#,
    )
    .await;
    let resp = c.find_license(ask(&mit)).await.unwrap().into_inner();
    assert_eq!(resp.license_short_name, "mit");
    assert_eq!(resp.license_name, "MIT License");
    assert_eq!(resp.license_url, "https://opensource.org/licenses/MIT");
    assert_eq!(resp.license_path, "LICENSE");

    let other = hashed_path("other");
    seed(
        &server,
        &other,
        "echo 'no known license' > LICENSE.md && git add . && git commit -q -m x",
    )
    .await;
    let resp = c.find_license(ask(&other)).await.unwrap().into_inner();
    assert_eq!(resp.license_short_name, "other");
    assert_eq!(resp.license_nickname, "LICENSE");
    assert_eq!(resp.license_path, "LICENSE.md");

    let none = hashed_path("nolicense");
    seed(&server, &none, BASIC).await;
    let resp = c.find_license(ask(&none)).await.unwrap().into_inner();
    assert_eq!(resp, FindLicenseResponse::default());

    let empty = hashed_path("emptylicense");
    create(&mut c, &empty).await;
    let resp = c.find_license(ask(&empty)).await.unwrap().into_inner();
    assert_eq!(resp, FindLicenseResponse::default());

    let err = c.find_license(ask(&hashed_path("x"))).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn get_archive() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("archive");
    seed(&server, &path, BASIC).await;
    let main = git(&server, &path, &["rev-parse", "main"]).await;
    let req = |format: get_archive_request::Format| GetArchiveRequest {
        repository: Some(repo(&path)),
        commit_id: main.clone(),
        prefix: "proj".into(),
        format: format as i32,
        ..Default::default()
    };
    let data = |r: GetArchiveResponse| r.data;

    let tar = collect(
        c.get_archive(req(get_archive_request::Format::Tar))
            .await
            .unwrap()
            .into_inner(),
        data,
    )
    .await;
    let entries = tar_list(&tar, &[]);
    assert!(
        entries.contains(&"proj/README.md".to_owned()),
        "{entries:?}"
    );
    assert!(entries.contains(&"proj/dir/a.txt".to_owned()));

    let tgz = collect(
        c.get_archive(req(get_archive_request::Format::TarGz))
            .await
            .unwrap()
            .into_inner(),
        data,
    )
    .await;
    assert_eq!(&tgz[..2], &[0x1f, 0x8b]);
    assert!(tar_list(&tgz, &["-z"]).contains(&"proj/b.txt".to_owned()));

    let zip = collect(
        c.get_archive(req(get_archive_request::Format::Zip))
            .await
            .unwrap()
            .into_inner(),
        data,
    )
    .await;
    assert_eq!(&zip[..2], b"PK");

    // Path + elision + exclusion.
    let mut r = req(get_archive_request::Format::Tar);
    r.path = b"dir".to_vec();
    r.elide_path = true;
    let tar = collect(c.get_archive(r).await.unwrap().into_inner(), data).await;
    let entries = tar_list(&tar, &[]);
    assert!(entries.contains(&"proj/a.txt".to_owned()), "{entries:?}");
    assert!(!entries.iter().any(|e| e.contains("README")));
    let mut r = req(get_archive_request::Format::Tar);
    r.exclude = vec![b"dir".to_vec()];
    let tar = collect(c.get_archive(r).await.unwrap().into_inner(), data).await;
    assert!(!tar_list(&tar, &[]).iter().any(|e| e.contains("a.txt")));

    // Errors.
    let mut r = req(get_archive_request::Format::Tar);
    r.path = b"missing".to_vec();
    let err = c.get_archive(r).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(err.message(), "path doesn't exist");
    assert!(has_detail(&err, "gitaly.GetArchiveError"));
    let mut r = req(get_archive_request::Format::Tar);
    r.exclude = vec![b"README.md".to_vec(), b"nope".to_vec()];
    let err = c.get_archive(r).await.unwrap_err();
    assert_eq!(err.message(), "exclude[1] doesn't exist");
    let mut r = req(get_archive_request::Format::Tar);
    r.path = b"../etc".to_vec();
    let err = c.get_archive(r).await.unwrap_err();
    assert_eq!(err.message(), "relative path escapes root directory");
    let mut r = req(get_archive_request::Format::Tar);
    r.commit_id = String::new();
    let err = c.get_archive(r).await.unwrap_err();
    assert_eq!(err.message(), "invalid commitId: empty revision");
    let mut r = req(get_archive_request::Format::Tar);
    r.format = 9;
    let err = c.get_archive(r).await.unwrap_err();
    assert_eq!(err.message(), "invalid format");
}

#[tokio::test]
async fn get_raw_changes() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("rawchanges");
    seed(&server, &path, BASIC).await;
    let req = |from: &str, to: &str| GetRawChangesRequest {
        repository: Some(repo(&path)),
        from_revision: from.into(),
        to_revision: to.into(),
    };
    let mut stream = c
        .get_raw_changes(req("main~1", "main"))
        .await
        .unwrap()
        .into_inner();
    let mut changes = Vec::new();
    while let Some(m) = stream.message().await.unwrap() {
        changes.extend(m.raw_changes);
    }
    assert_eq!(changes.len(), 1);
    let ch = &changes[0];
    assert_eq!(ch.new_path_bytes, b"b.txt");
    assert!(ch.old_path_bytes.is_empty());
    assert_eq!(
        ch.operation,
        get_raw_changes_response::raw_change::Operation::Added as i32
    );
    assert_eq!(ch.size, 6);
    assert_eq!(ch.new_mode, 0o100644);
    assert_eq!(
        ch.blob_id,
        git(&server, &path, &["rev-parse", "main:b.txt"]).await
    );

    // From the zero oid: everything in the commit.
    let first = git(&server, &path, &["rev-parse", "main~2"]).await;
    let mut stream = c
        .get_raw_changes(req(&"0".repeat(40), &first))
        .await
        .unwrap()
        .into_inner();
    let mut n = 0;
    while let Some(m) = stream.message().await.unwrap() {
        n += m.raw_changes.len();
    }
    assert_eq!(n, 2);

    let err = c.get_raw_changes(req("nope", "main")).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "invalid 'from' revision: \"nope\"");
}

#[tokio::test]
async fn search_files() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("search");
    seed(&server, &path, BASIC).await;

    let by_name = |query: &str, filter: &str, limit: u32, offset: u32| SearchFilesByNameRequest {
        repository: Some(repo(&path)),
        query: query.into(),
        r#ref: b"main".to_vec(),
        filter: filter.into(),
        limit,
        offset,
    };
    let names = |s: tonic::Streaming<SearchFilesByNameResponse>| async move {
        let mut s = s;
        let mut out = Vec::new();
        while let Some(m) = s.message().await.unwrap() {
            out.extend(m.files.into_iter().map(|f| String::from_utf8(f).unwrap()));
        }
        out
    };
    let all = names(
        c.search_files_by_name(by_name(".", "", 0, 0))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(all, ["README.md", "b.txt", "dir/a.txt"]);
    let txt = names(
        c.search_files_by_name(by_name(".", r"\.txt$", 0, 0))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(txt, ["b.txt", "dir/a.txt"]);
    let page = names(
        c.search_files_by_name(by_name(".", "", 1, 1))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(page, ["b.txt"]);
    let err = c
        .search_files_by_name(by_name("", "", 0, 0))
        .await
        .unwrap_err();
    assert_eq!(err.message(), "no query given");
    let err = c
        .search_files_by_name(by_name(".", "(", 0, 0))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let by_content = |query: &str, pathspecs: Vec<Vec<u8>>| SearchFilesByContentRequest {
        repository: Some(repo(&path)),
        query: query.into(),
        r#ref: b"main".to_vec(),
        pathspecs,
        ..Default::default()
    };
    let mut s = c
        .search_files_by_content(by_content("HELLO", vec![]))
        .await
        .unwrap()
        .into_inner();
    let mut data = Vec::new();
    let mut ends = 0;
    while let Some(m) = s.message().await.unwrap() {
        data.extend(m.match_data);
        ends += usize::from(m.end_of_match);
    }
    assert_eq!(ends, 1);
    let text = String::from_utf8_lossy(&data);
    assert!(text.contains("main:README.md\u{0}1\u{0}hello"), "{text:?}");

    let err = c
        .search_files_by_content(by_content("x", vec![b"../out".to_vec()]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let mut r = by_content("x", vec![]);
    r.r#ref = Vec::new();
    let err = c.search_files_by_content(r).await.unwrap_err();
    assert_eq!(err.message(), "no ref given");
}

#[tokio::test]
async fn attributes() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("attrs");
    seed(
        &server,
        &path,
        "printf '*.txt diff=markdown\\n*.bin -diff\\n' > .gitattributes && echo x > a.txt && git add . && git commit -q -m x",
    )
    .await;

    let mut s = c
        .get_info_attributes(GetInfoAttributesRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap()
        .into_inner();
    let mut data = Vec::new();
    while let Some(m) = s.message().await.unwrap() {
        data.extend(m.attributes);
    }
    assert_eq!(data, b"*.txt diff=markdown\n*.bin -diff\n");

    let resp = c
        .get_file_attributes(GetFileAttributesRequest {
            repository: Some(repo(&path)),
            revision: b"main".to_vec(),
            attributes: vec!["diff".into()],
            paths: vec!["a.txt".into(), "x.bin".into(), "none.rb".into()],
        })
        .await
        .unwrap()
        .into_inner();
    let got: Vec<(String, String, String)> = resp
        .attribute_infos
        .into_iter()
        .map(|a| (a.path, a.attribute, a.value))
        .collect();
    assert_eq!(
        got,
        [
            ("a.txt".into(), "diff".into(), "markdown".into()),
            ("x.bin".into(), "diff".into(), "unset".into()),
        ]
    );
    let err = c
        .get_file_attributes(GetFileAttributesRequest {
            repository: Some(repo(&path)),
            revision: b"main".to_vec(),
            attributes: vec![],
            paths: vec!["a.txt".into()],
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "attributes are required");

    // No .gitattributes: one empty message.
    let plain = hashed_path("noattrs");
    seed(&server, &plain, BASIC).await;
    let mut s = c
        .get_info_attributes(GetInfoAttributesRequest {
            repository: Some(repo(&plain)),
        })
        .await
        .unwrap()
        .into_inner();
    let first = s.message().await.unwrap().unwrap();
    assert!(first.attributes.is_empty());
    assert!(s.message().await.unwrap().is_none());
}

#[tokio::test]
async fn create_fork() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let source = hashed_path("fork-source");
    seed(
        &server,
        &source,
        &format!("{BASIC}\ngit update-ref refs/merge-requests/1/head HEAD"),
    )
    .await;
    let fork = hashed_path("fork");
    let req = |target: &str, revision: &str| CreateForkRequest {
        repository: Some(repo(target)),
        source_repository: Some(repo(&source)),
        revision: revision.as_bytes().to_vec(),
    };
    c.create_fork(req(&fork, "")).await.unwrap();
    let names: Vec<String> = refs(&server, &fork)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(
        names,
        [
            "refs/heads/feature",
            "refs/heads/main",
            "refs/tags/v1.0.0",
            "refs/tags/v1.1.0"
        ]
    );
    assert_eq!(
        git(&server, &fork, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/main"
    );
    assert_eq!(
        git(&server, &fork, &["rev-parse", "v1.1.0^{commit}"]).await,
        git(&server, &source, &["rev-parse", "main"]).await
    );

    let err = c.create_fork(req(&fork, "")).await.unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    assert_eq!(err.message(), "creating fork: repository exists already");

    let single = hashed_path("fork-single");
    c.create_fork(req(&single, "refs/heads/feature"))
        .await
        .unwrap();
    let names: Vec<String> = refs(&server, &single)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(names, ["refs/heads/feature"]);

    // Forking an empty repository yields an empty repository.
    let empty_src = hashed_path("fork-empty-source");
    create(&mut c, &empty_src).await;
    let empty_fork = hashed_path("fork-empty");
    c.create_fork(CreateForkRequest {
        repository: Some(repo(&empty_fork)),
        source_repository: Some(repo(&empty_src)),
        revision: vec![],
    })
    .await
    .unwrap();
    assert!(exists(&server, &empty_fork).await);
    assert!(refs(&server, &empty_fork).await.is_empty());

    let err = c
        .create_fork(req(&hashed_path("fork-bad"), "feature"))
        .await
        .unwrap_err();
    assert_eq!(err.message(), "reference is not a branch");
    let err = c
        .create_fork(CreateForkRequest {
            repository: Some(repo(&hashed_path("fork-nosrc"))),
            source_repository: Some(repo(&hashed_path("nope"))),
            revision: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert!(!exists(&server, &hashed_path("fork-nosrc")).await);
}

#[tokio::test]
async fn create_repository_from_url() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let upstream = local_repo(BASIC);
    sh(
        upstream.path(),
        "git update-ref refs/merge-requests/1/head HEAD",
    );
    let url = format!("file://{}", upstream.path().display());
    let req = |path: &str, url: &str, mirror: bool| CreateRepositoryFromUrlRequest {
        repository: Some(repo(path)),
        url: url.into(),
        mirror,
        ..Default::default()
    };

    let bare = hashed_path("import");
    c.create_repository_from_url(req(&bare, &url, false))
        .await
        .unwrap();
    let names: Vec<String> = refs(&server, &bare)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(
        names,
        [
            "refs/heads/feature",
            "refs/heads/main",
            "refs/tags/v1.0.0",
            "refs/tags/v1.1.0"
        ]
    );
    assert_eq!(
        git(&server, &bare, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/main"
    );

    let mirror = hashed_path("import-mirror");
    c.create_repository_from_url(req(&mirror, &url, true))
        .await
        .unwrap();
    assert!(
        refs(&server, &mirror)
            .await
            .iter()
            .any(|(n, _)| n == "refs/merge-requests/1/head")
    );

    let err = c
        .create_repository_from_url(req(&bare, &url, false))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    let err = c
        .create_repository_from_url(req(&hashed_path("i2"), "", false))
        .await
        .unwrap_err();
    assert_eq!(err.message(), "empty Url");
    let failed = hashed_path("import-fail");
    let err = c
        .create_repository_from_url(req(&failed, "file:///does/not/exist", false))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert!(!exists(&server, &failed).await);
}

#[tokio::test]
async fn fetch_source_branch() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let target = hashed_path("fsb-target");
    seed(&server, &target, BASIC).await;
    let source = hashed_path("fsb-source");
    seed(
        &server,
        &source,
        &format!("{BASIC}\ngit checkout -q -b topic\necho new > new.txt\ngit add . && git commit -q -m topic"),
    )
    .await;
    let topic = git(&server, &source, &["rev-parse", "topic"]).await;
    let req = |src: &str, branch: &str, target_ref: &str, old: &str| FetchSourceBranchRequest {
        repository: Some(repo(&target)),
        source_repository: Some(repo(src)),
        source_branch: branch.as_bytes().to_vec(),
        target_ref: target_ref.as_bytes().to_vec(),
        expected_target_old_oid: old.into(),
    };

    let resp = c
        .fetch_source_branch(req(
            &source,
            "refs/heads/topic",
            "refs/merge-requests/1/head",
            "",
        ))
        .await
        .unwrap();
    assert!(resp.into_inner().result);
    assert_eq!(
        git(
            &server,
            &target,
            &["rev-parse", "refs/merge-requests/1/head"]
        )
        .await,
        topic
    );
    assert_eq!(
        git(&server, &target, &["cat-file", "-t", &topic]).await,
        "commit"
    );

    let resp = c
        .fetch_source_branch(req(
            &source,
            "refs/heads/nope",
            "refs/merge-requests/2/head",
            "",
        ))
        .await
        .unwrap();
    assert!(!resp.into_inner().result);

    // Same repository.
    let feature = git(&server, &target, &["rev-parse", "feature"]).await;
    let resp = c
        .fetch_source_branch(req(&target, "feature", "refs/merge-requests/3/head", ""))
        .await
        .unwrap();
    assert!(resp.into_inner().result);
    assert_eq!(
        git(
            &server,
            &target,
            &["rev-parse", "refs/merge-requests/3/head"]
        )
        .await,
        feature
    );

    let err = c
        .fetch_source_branch(req(
            &target,
            "feature",
            "refs/merge-requests/3/head",
            &topic,
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let err = c
        .fetch_source_branch(req(&target, "", "refs/x", ""))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

/// Gitaly ignores old harmless defects (`zeroPaddedFilemode`, as in sinatra's history) but
/// still reports real problems; `gitlab:git:fsck` must agree with it.
#[tokio::test]
async fn fsck_ignores_what_gitaly_ignores() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let fsck = |path: &str| FsckRequest {
        repository: Some(repo(path)),
        repo_only: false,
    };

    let padded = hashed_path("fsck-zero-padded");
    seed(
        &server,
        &padded,
        r#"
blob=$(printf 'x\n' | git hash-object -w --stdin)
sub=$(printf '100644 blob %s\tf\n' "$blob" | git mktree)
root=$(perl -e 'print "040000 d\0", pack("H*", $ARGV[0])' "$sub" | git hash-object -t tree --literally -w --stdin)
git update-ref refs/heads/main "$(git commit-tree "$root" -m padded)"
"#,
    )
    .await;
    let resp = c.fsck(fsck(&padded)).await.unwrap().into_inner();
    assert!(
        resp.error.is_empty(),
        "{}",
        String::from_utf8_lossy(&resp.error)
    );

    let broken = hashed_path("fsck-missing-email");
    seed(
        &server,
        &broken,
        r#"
tree=$(git mktree </dev/null)
commit=$(printf 'tree %s\nauthor Jane 1700000000 +0000\ncommitter Jane <j@x> 1700000000 +0000\n\nbad\n' "$tree" | git hash-object -t commit --literally -w --stdin)
git update-ref refs/heads/main "$commit"
"#,
    )
    .await;
    let resp = c.fsck(fsck(&broken)).await.unwrap().into_inner();
    let text = String::from_utf8_lossy(&resp.error);
    assert!(text.contains("missingEmail"), "{text}");
}

#[tokio::test]
async fn fsck_and_checksum() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("fsck");
    seed(&server, &path, BASIC).await;
    let resp = c
        .fsck(FsckRequest {
            repository: Some(repo(&path)),
            repo_only: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        resp.error.is_empty(),
        "{}",
        String::from_utf8_lossy(&resp.error)
    );
    let err = c
        .fsck(FsckRequest {
            repository: Some(repo(&hashed_path("x"))),
            repo_only: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let sum = |p: &str| CalculateChecksumRequest {
        repository: Some(repo(p)),
    };
    let checksum = c
        .calculate_checksum(sum(&path))
        .await
        .unwrap()
        .into_inner()
        .checksum;
    assert_ne!(checksum, "0".repeat(40));
    // Same refs, same checksum: compute it the way Gitaly does from show-ref output.
    let show_ref = git(&server, &path, &["show-ref", "--head"]).await;
    let mut acc = [0u8; 20];
    for line in show_ref.lines() {
        let digest = sha1_digest(line.as_bytes());
        for (a, d) in acc.iter_mut().zip(digest) {
            *a ^= d;
        }
    }
    let start = acc.iter().position(|b| *b != 0).unwrap();
    assert_eq!(checksum, hex::encode(&acc[start..]));

    let empty = hashed_path("checksum-empty");
    create(&mut c, &empty).await;
    let checksum = c
        .calculate_checksum(sum(&empty))
        .await
        .unwrap()
        .into_inner()
        .checksum;
    assert_eq!(checksum, "0".repeat(40));
}

/// Plain SHA-1 (independent of the server's implementation, to cross-check the checksum).
fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64) * 8;
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.chunks(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[4 * i],
                block[4 * i + 1],
                block[4 * i + 2],
                block[4 * i + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5A827999),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDC),
                _ => (b ^ c ^ d, 0xCA62C1D6),
            };
            let t = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(*wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = t;
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e]) {
            *x = x.wrapping_add(y);
        }
    }
    let mut out = [0u8; 20];
    for (i, v) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&v.to_be_bytes());
    }
    out
}

#[tokio::test]
async fn bundles_round_trip() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("bundle-src");
    seed(&server, &path, BASIC).await;

    let bundle = collect(
        c.create_bundle(CreateBundleRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap()
        .into_inner(),
        |m| m.data,
    )
    .await;
    assert!(bundle.starts_with(b"# v"));

    let restored = hashed_path("bundle-restored");
    let first = CreateRepositoryFromBundleRequest {
        repository: Some(repo(&restored)),
        data: bundle[..10].to_vec(),
    };
    let rest = CreateRepositoryFromBundleRequest {
        repository: None,
        data: bundle[10..].to_vec(),
    };
    c.create_repository_from_bundle(tokio_stream::iter(vec![first, rest]))
        .await
        .unwrap();
    assert_eq!(refs(&server, &restored).await, refs(&server, &path).await);
    assert_eq!(
        git(&server, &restored, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/main"
    );

    let again = CreateRepositoryFromBundleRequest {
        repository: Some(repo(&restored)),
        data: bundle.clone(),
    };
    let err = c
        .create_repository_from_bundle(tokio_stream::iter(vec![again]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
    let broken = hashed_path("bundle-broken");
    let bad = CreateRepositoryFromBundleRequest {
        repository: Some(repo(&broken)),
        data: b"not a bundle".to_vec(),
    };
    let err = c
        .create_repository_from_bundle(tokio_stream::iter(vec![bad]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert!(!exists(&server, &broken).await);

    // Empty repository: nothing to bundle.
    let empty = hashed_path("bundle-empty");
    create(&mut c, &empty).await;
    let mut s = c
        .create_bundle(CreateBundleRequest {
            repository: Some(repo(&empty)),
        })
        .await
        .unwrap()
        .into_inner();
    let err = s.message().await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn bundle_from_ref_list_and_fetch_bundle() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("reflist-src");
    seed(&server, &path, BASIC).await;

    let req = CreateBundleFromRefListRequest {
        repository: Some(repo(&path)),
        patterns: vec![b"refs/heads/feature".to_vec(), b"HEAD".to_vec()],
    };
    let bundle = collect(
        c.create_bundle_from_ref_list(tokio_stream::iter(vec![req]))
            .await
            .unwrap()
            .into_inner(),
        |m| m.data,
    )
    .await;

    let target = hashed_path("fetchbundle");
    create(&mut c, &target).await;
    let first = FetchBundleRequest {
        repository: Some(repo(&target)),
        data: bundle,
        update_head: true,
    };
    c.fetch_bundle(tokio_stream::iter(vec![first]))
        .await
        .unwrap();
    let names: Vec<String> = refs(&server, &target)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(names, ["refs/heads/feature"]);

    let req = CreateBundleFromRefListRequest {
        repository: Some(repo(&path)),
        patterns: vec![b"refs/heads/nope".to_vec()],
    };
    let mut s = c
        .create_bundle_from_ref_list(tokio_stream::iter(vec![req]))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        s.message().await.unwrap_err().code(),
        Code::FailedPrecondition
    );

    let bad = FetchBundleRequest {
        repository: Some(repo(&target)),
        data: b"garbage".to_vec(),
        update_head: false,
    };
    let err = c
        .fetch_bundle(tokio_stream::iter(vec![bad]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    let missing = FetchBundleRequest {
        repository: Some(repo(&hashed_path("nope"))),
        data: vec![],
        update_head: false,
    };
    let err = c
        .fetch_bundle(tokio_stream::iter(vec![missing]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn fetch_bundle_updates_head() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let src =
        local_repo("echo a > a && git add . && git commit -q -m a && git checkout -q -b trunk");
    let bundle_path = src.path().join("x.bundle");
    sh(src.path(), "git bundle create -q x.bundle --all");
    let target = hashed_path("fb-head");
    create(&mut c, &target).await;
    c.fetch_bundle(tokio_stream::iter(vec![FetchBundleRequest {
        repository: Some(repo(&target)),
        data: std::fs::read(bundle_path).unwrap(),
        update_head: true,
    }]))
    .await
    .unwrap();
    // HEAD of the bundle is trunk == main; main is preferred by the guess.
    assert_eq!(
        git(&server, &target, &["symbolic-ref", "HEAD"]).await,
        "refs/heads/main"
    );
    let names: Vec<String> = refs(&server, &target)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(names, ["refs/heads/main", "refs/heads/trunk"]);
}

/// Serve `body` once over HTTP/1.1 on an ephemeral port; returns the URL.
async fn serve_once(body: Vec<u8>, status: &'static str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let _ = sock.read(&mut buf).await;
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        sock.write_all(head.as_bytes()).await.unwrap();
        sock.write_all(&body).await.unwrap();
        let _ = sock.shutdown().await;
    });
    format!("http://{addr}/snapshot.tar")
}

#[tokio::test]
async fn snapshot_round_trip() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("snapshot");
    seed(&server, &path, BASIC).await;

    let tar = collect(
        c.get_snapshot(GetSnapshotRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap()
        .into_inner(),
        |m| m.data,
    )
    .await;
    let entries = tar_list(&tar, &[]);
    assert!(entries.iter().any(|e| e == "HEAD"), "{entries:?}");
    assert!(entries.iter().any(|e| e == "config"));
    assert!(
        entries
            .iter()
            .any(|e| e.starts_with("objects/pack/") && e.ends_with(".pack"))
    );
    assert!(!entries.iter().any(|e| e.starts_with("objects/info")));

    let url = serve_once(tar, "200 OK").await;
    let restored = hashed_path("from-snapshot");
    c.create_repository_from_snapshot(CreateRepositoryFromSnapshotRequest {
        repository: Some(repo(&restored)),
        http_url: url,
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(refs(&server, &restored).await, refs(&server, &path).await);

    let url = serve_once(Vec::new(), "404 Not Found").await;
    let failed = hashed_path("from-snapshot-404");
    let err = c
        .create_repository_from_snapshot(CreateRepositoryFromSnapshotRequest {
            repository: Some(repo(&failed)),
            http_url: url,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert!(!exists(&server, &failed).await);
    let err = c
        .create_repository_from_snapshot(CreateRepositoryFromSnapshotRequest {
            repository: Some(repo(&restored)),
            http_url: "http://127.0.0.1:1/x".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);
}

#[tokio::test]
async fn custom_hooks() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("hooks");
    create(&mut c, &path).await;
    let hooks_dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(hooks_dir.path().join("custom_hooks")).unwrap();
    std::fs::write(
        hooks_dir.path().join("custom_hooks/pre-receive"),
        "#!/bin/sh\n",
    )
    .unwrap();
    let out = std::process::Command::new("tar")
        .args(["-cf", "-", "custom_hooks"])
        .current_dir(hooks_dir.path())
        .output()
        .unwrap();
    let tarball = out.stdout;

    let get = |c: &mut RepositoryServiceClient<Channel>| {
        let mut c = c.clone();
        let path = path.clone();
        async move {
            collect(
                c.get_custom_hooks(GetCustomHooksRequest {
                    repository: Some(repo(&path)),
                })
                .await
                .unwrap()
                .into_inner(),
                |m| m.data,
            )
            .await
        }
    };
    assert!(get(&mut c).await.is_empty());

    c.set_custom_hooks(tokio_stream::iter(vec![SetCustomHooksRequest {
        repository: Some(repo(&path)),
        data: tarball.clone(),
    }]))
    .await
    .unwrap();
    assert_eq!(get(&mut c).await, tarball);
    let backup = collect(
        c.backup_custom_hooks(BackupCustomHooksRequest {
            repository: Some(repo(&path)),
        })
        .await
        .unwrap()
        .into_inner(),
        |m| m.data,
    )
    .await;
    assert_eq!(backup, tarball);

    let err = c
        .set_custom_hooks(tokio_stream::iter(vec![SetCustomHooksRequest {
            repository: Some(repo(&path)),
            data: b"definitely not a tar archive".repeat(40),
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);

    c.restore_custom_hooks(tokio_stream::iter(vec![RestoreCustomHooksRequest {
        repository: Some(repo(&path)),
        data: vec![],
    }]))
    .await
    .unwrap();
    assert!(get(&mut c).await.is_empty());

    let err = c
        .get_custom_hooks(GetCustomHooksRequest {
            repository: Some(repo(&hashed_path("nope"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn housekeeping() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let path = hashed_path("housekeeping");
    seed(&server, &path, BASIC).await;
    let opt = |strategy: i32, p: &str| OptimizeRepositoryRequest {
        repository: Some(repo(p)),
        strategy,
    };
    c.optimize_repository(opt(0, &path)).await.unwrap();
    c.optimize_repository(opt(2, &path)).await.unwrap();
    let open = server.state.open(Some(&repo(&path))).await.unwrap();
    let manifest = open.handle.manifest();
    assert_eq!(
        manifest.checkpoint.as_ref().map(|cp| cp.seq),
        Some(manifest.head_seq)
    );
    // Still readable afterwards.
    assert_eq!(
        git(&server, &path, &["log", "-1", "--format=%s", "main"]).await,
        "Third commit"
    );

    let err = c.optimize_repository(opt(3, &path)).await.unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented);
    let err = c.optimize_repository(opt(42, &path)).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .optimize_repository(opt(0, &hashed_path("nope")))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let empty = hashed_path("housekeeping-empty");
    create(&mut c, &empty).await;
    c.optimize_repository(opt(2, &empty)).await.unwrap();

    c.prune_unreachable_objects(PruneUnreachableObjectsRequest {
        repository: Some(repo(&path)),
    })
    .await
    .unwrap();
    let err = c
        .prune_unreachable_objects(PruneUnreachableObjectsRequest {
            repository: Some(repo(&hashed_path("nope"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    let err = c
        .backup_repository(BackupRepositoryRequest {
            repository: Some(repo(&path)),
            backup_id: "x".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let err = c
        .restore_repository(RestoreRepositoryRequest {
            repository: Some(repo(&path)),
            backup_id: "x".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
}

#[tokio::test]
async fn fetch_remote() {
    let server = common::start().await;
    let mut c = client(&server).await;
    let upstream = local_repo(BASIC);
    let url = upstream.path().display().to_string();
    let target = hashed_path("mirror");
    create(&mut c, &target).await;
    let req = |no_prune: bool, force: bool| FetchRemoteRequest {
        repository: Some(repo(&target)),
        force,
        no_prune,
        check_tags_changed: true,
        remote_params: Some(Remote {
            url: url.clone(),
            ..Default::default()
        }),
        ..Default::default()
    };

    let resp = c
        .fetch_remote(req(false, false))
        .await
        .unwrap()
        .into_inner();
    assert!(resp.repo_changed && resp.tags_changed);
    let upstream_refs = sh(
        upstream.path(),
        "git for-each-ref --format='%(refname) %(objectname)'",
    );
    let ours: Vec<String> = refs(&server, &target)
        .await
        .into_iter()
        .map(|(n, o)| format!("{n} {o}"))
        .collect();
    assert_eq!(ours.join("\n"), upstream_refs);

    // Nothing new.
    let resp = c
        .fetch_remote(req(false, false))
        .await
        .unwrap()
        .into_inner();
    assert!(!resp.repo_changed && !resp.tags_changed);

    // A deleted branch is pruned; a rewritten one needs force.
    sh(
        upstream.path(),
        "git branch -q -D feature && git commit -q --amend -m rewritten",
    );
    let resp = c
        .fetch_remote(req(false, false))
        .await
        .unwrap()
        .into_inner();
    assert!(!resp.repo_changed);
    let names: Vec<String> = refs(&server, &target)
        .await
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert!(!names.contains(&"refs/heads/feature".to_owned()));
    let rewritten = sh(upstream.path(), "git rev-parse main");
    assert_ne!(
        git(&server, &target, &["rev-parse", "main"]).await,
        rewritten
    );
    let resp = c.fetch_remote(req(false, true)).await.unwrap().into_inner();
    assert!(resp.repo_changed);
    assert_eq!(
        git(&server, &target, &["rev-parse", "main"]).await,
        rewritten
    );

    let mut bad = req(false, false);
    bad.remote_params = None;
    assert_eq!(
        c.fetch_remote(bad).await.unwrap_err().message(),
        "missing remote params"
    );
    let mut bad = req(false, false);
    bad.remote_params = Some(Remote {
        url: "/does/not/exist".into(),
        ..Default::default()
    });
    assert_eq!(
        c.fetch_remote(bad).await.unwrap_err().code(),
        Code::Internal
    );
}

/// A server with two storages ("default" and "other"), for replication.
struct TwoStorages {
    url: String,
    state: Arc<AppState>,
    _caches: tempfile::TempDir,
}

impl Srv for TwoStorages {
    fn state(&self) -> &Arc<AppState> {
        &self.state
    }
    fn url(&self) -> String {
        self.url.clone()
    }
}

async fn start_two() -> TwoStorages {
    let caches = tempfile::tempdir().unwrap();
    let mut storages = BTreeMap::new();
    for name in ["default", "other"] {
        let store = walgit_store::memory::MemoryStore::shared();
        let cfg = common::walgit_config(&caches.path().join(name));
        storages.insert(name.to_owned(), Arc::new(Storage::new(name, store, cfg)));
    }
    let state = Arc::new(AppState::new(
        "test".into(),
        storages,
        common::exec(caches.path()),
        None,
        walgit_gitaly::gitlab::Hooks::disabled(),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(walgit_gitaly::serve(
        state.clone(),
        listener,
        std::future::pending(),
    ));
    TwoStorages {
        url: format!("http://{addr}"),
        state,
        _caches: caches,
    }
}

/// GitLab moving a project onto walgit: the source storage is served by another Gitaly
/// (here another walgit-gitaly with a token), reached through `gitaly-servers` metadata.
/// Every ref comes across, including the ones upload-pack hides (keep-around, remotes, tmp),
/// with HEAD and custom hooks; a second run mirrors changes and deletions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicate_repository_from_another_gitaly() {
    const TOKEN: &str = "source-secret";
    let source = common::start_storage("default", Some(TOKEN)).await;
    let target = common::start_storage("walgit", None).await;
    let path = hashed_path("replicate-remote");
    seed(
        &source,
        &path,
        r#"
echo a > a && git add a && git commit -q -m one
git branch feature
echo b > b && git add b && git commit -q -m two
git tag light HEAD~1
git tag -a -m annotated v1.0
git update-ref refs/merge-requests/1/head HEAD~1
git update-ref refs/pipelines/7 HEAD
git update-ref refs/environments/9 HEAD
echo k > k && git add k && git commit -q -m kept
git update-ref refs/keep-around/$(git rev-parse HEAD) HEAD
git update-ref refs/tmp/scratch HEAD
git update-ref refs/remotes/origin/old HEAD~1
git reset -q --hard HEAD~1
"#,
    )
    .await;

    let auth = |mut req: tonic::Request<()>| {
        req.metadata_mut().insert(
            "authorization",
            walgit_gitaly::auth::bearer(TOKEN).parse().unwrap(),
        );
        Ok(req)
    };
    let channel = Channel::from_shared(source.url.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut src = RepositoryServiceClient::with_interceptor(channel, auth);
    let hooks_dir = tempfile::tempdir().unwrap();
    std::fs::write(hooks_dir.path().join("pre-receive"), "#!/bin/sh\n").unwrap();
    let tarball = std::process::Command::new("tar")
        .args(["-cf", "-", "pre-receive"])
        .current_dir(hooks_dir.path())
        .output()
        .unwrap()
        .stdout;
    src.set_custom_hooks(tokio_stream::iter(vec![SetCustomHooksRequest {
        repository: Some(repo(&path)),
        data: tarball.clone(),
    }]))
    .await
    .unwrap();

    let servers = format!(
        r#"{{"default":{{"address":"{}","token":"{TOKEN}"}}}}"#,
        source.url.replace("http://", "tcp://")
    );
    let mut target_repo = repo(&path);
    target_repo.storage_name = "walgit".into();
    let replicate = |source_repo: Repository| {
        let mut req = tonic::Request::new(ReplicateRepositoryRequest {
            repository: Some(target_repo.clone()),
            source: Some(source_repo),
        });
        use base64::Engine;
        req.metadata_mut().insert(
            "gitaly-servers",
            base64::engine::general_purpose::STANDARD
                .encode(&servers)
                .parse()
                .unwrap(),
        );
        req
    };
    let mut c = client(&target).await;
    let refs_of = |state: Arc<AppState>, r: Repository| async move {
        let open = state.open(Some(&r)).await.unwrap();
        open.read(|dir| async move {
            let out = walgit_gitaly::git::run(
                &dir,
                ["for-each-ref", "--format=%(refname) %(objectname)"],
            )
            .await?;
            let head = walgit_gitaly::git::run(&dir, ["symbolic-ref", "HEAD"]).await?;
            Ok(format!(
                "{}HEAD -> {}",
                String::from_utf8_lossy(&out),
                String::from_utf8_lossy(&head).trim()
            ))
        })
        .await
        .unwrap()
    };

    c.replicate_repository(replicate(repo(&path)))
        .await
        .unwrap();
    let want = refs_of(source.state.clone(), repo(&path)).await;
    for hidden in [
        "refs/keep-around/",
        "refs/tmp/scratch",
        "refs/remotes/origin/old",
        "refs/merge-requests/1/head",
        "refs/pipelines/7",
        "refs/environments/9",
        "refs/tags/v1.0",
    ] {
        assert!(want.contains(hidden), "seed lacks {hidden}: {want}");
    }
    assert_eq!(
        refs_of(target.state.clone(), target_repo.clone()).await,
        want
    );
    let fsck = c
        .fsck(FsckRequest {
            repository: Some(target_repo.clone()),
            repo_only: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(
        fsck.error.is_empty(),
        "{}",
        String::from_utf8_lossy(&fsck.error)
    );
    let hooks = collect(
        c.get_custom_hooks(GetCustomHooksRequest {
            repository: Some(target_repo.clone()),
        })
        .await
        .unwrap()
        .into_inner(),
        |m| m.data,
    )
    .await;
    assert_eq!(hooks, tarball);

    // The source moves on: new commits, a deleted branch, another default branch.
    seed(
        &source,
        &path,
        r#"
echo c > c && git add c && git commit -q -m three
git branch next
"#,
    )
    .await;
    let mut src_refs =
        gitaly_proto::repository_service_client::RepositoryServiceClient::with_interceptor(
            Channel::from_shared(source.url.clone())
                .unwrap()
                .connect()
                .await
                .unwrap(),
            auth,
        );
    for (r, rev) in [
        (
            "refs/heads/feature",
            "0000000000000000000000000000000000000000",
        ),
        ("HEAD", "refs/heads/next"),
    ] {
        src_refs
            .write_ref(WriteRefRequest {
                repository: Some(repo(&path)),
                r#ref: r.as_bytes().to_vec(),
                revision: rev.as_bytes().to_vec(),
                old_revision: vec![],
            })
            .await
            .unwrap();
    }
    c.replicate_repository(replicate(repo(&path)))
        .await
        .unwrap();
    let want = refs_of(source.state.clone(), repo(&path)).await;
    assert!(!want.contains("refs/heads/feature") && want.contains("HEAD -> refs/heads/next"));
    assert_eq!(
        refs_of(target.state.clone(), target_repo.clone()).await,
        want
    );

    // A missing source repository, and a source storage nobody named.
    let err = c
        .replicate_repository(replicate(repo(&hashed_path("nope"))))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound, "{err:?}");
    let mut nowhere = repo(&path);
    nowhere.storage_name = "elsewhere".into();
    let err = c
        .replicate_repository(replicate(nowhere))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
}

#[tokio::test]
async fn replicate_repository() {
    let server = start_two().await;
    let mut c = client(&server).await;
    let path = hashed_path("replicate");
    let upstream = local_repo(BASIC);
    c.create_repository_from_url(CreateRepositoryFromUrlRequest {
        repository: Some(repo(&path)),
        url: format!("file://{}", upstream.path().display()),
        mirror: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut other = repo(&path);
    other.storage_name = "other".into();
    let req = || ReplicateRepositoryRequest {
        repository: Some(other.clone()),
        source: Some(repo(&path)),
    };
    let hooks_dir = tempfile::tempdir().unwrap();
    std::fs::write(hooks_dir.path().join("pre-receive"), "#!/bin/sh\n").unwrap();
    let tarball = std::process::Command::new("tar")
        .args(["-cf", "-", "pre-receive"])
        .current_dir(hooks_dir.path())
        .output()
        .unwrap()
        .stdout;
    c.set_custom_hooks(tokio_stream::iter(vec![SetCustomHooksRequest {
        repository: Some(repo(&path)),
        data: tarball.clone(),
    }]))
    .await
    .unwrap();

    let replica = |state: Arc<AppState>, other: Repository, args: &'static [&'static str]| async move {
        let open = state.open(Some(&other)).await.unwrap();
        open.read(|dir| async move {
            let out = walgit_gitaly::git::run(&dir, args).await?;
            Ok(String::from_utf8_lossy(&out).trim().to_owned())
        })
        .await
        .unwrap()
    };
    const REFS: &[&str] = &["for-each-ref", "--format=%(refname) %(objectname)"];
    let source_refs = || async {
        refs(&server, &path)
            .await
            .into_iter()
            .map(|(n, o)| format!("{n} {o}"))
            .collect::<Vec<_>>()
            .join("\n")
    };

    c.replicate_repository(req()).await.unwrap();
    assert_eq!(
        replica(server.state.clone(), other.clone(), REFS).await,
        source_refs().await
    );
    let hooks = collect(
        c.get_custom_hooks(GetCustomHooksRequest {
            repository: Some(other.clone()),
        })
        .await
        .unwrap()
        .into_inner(),
        |m| m.data,
    )
    .await;
    assert_eq!(hooks, tarball);

    // Changes on the source: a new branch, a deleted one, a new default branch.
    let main = git(&server, &path, &["rev-parse", "main"]).await;
    for (r, rev) in [
        ("refs/heads/next", main.as_str()),
        (
            "refs/heads/feature",
            "0000000000000000000000000000000000000000",
        ),
        ("HEAD", "refs/heads/next"),
    ] {
        c.write_ref(WriteRefRequest {
            repository: Some(repo(&path)),
            r#ref: r.as_bytes().to_vec(),
            revision: rev.as_bytes().to_vec(),
            old_revision: vec![],
        })
        .await
        .unwrap();
    }
    c.replicate_repository(req()).await.unwrap();
    assert_eq!(
        replica(server.state.clone(), other.clone(), REFS).await,
        source_refs().await
    );
    assert_eq!(
        replica(
            server.state.clone(),
            other.clone(),
            &["symbolic-ref", "HEAD"]
        )
        .await,
        "refs/heads/next"
    );

    let err = c
        .replicate_repository(ReplicateRepositoryRequest {
            repository: Some(repo(&path)),
            source: Some(repo(&path)),
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "repository and source have the same storage");
    let err = c
        .replicate_repository(ReplicateRepositoryRequest {
            repository: Some(other.clone()),
            source: Some(repo(&hashed_path("nope"))),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = c
        .replicate_repository(ReplicateRepositoryRequest {
            repository: Some(other.clone()),
            source: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}
