#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::commit_service_client::CommitServiceClient;
use gitaly_proto::*;
use prost::Message;
use tonic::Code;
use tonic::transport::Channel;

/// BASIC plus: nested single-child dirs (flat paths), a multi-line file, trailers, a long
/// message, a gitlink and a signed commit on `refs/heads/signed`.
const FIXTURE: &str = r#"
echo hello > README.md
mkdir -p dir && echo one > dir/a.txt
git add . && git commit -q -m "Initial commit"
echo two >> dir/a.txt
git add . && git commit -q -m "Second commit" -m "With a body."
git checkout -q -b feature
echo feat > feature.txt
git add . && git commit -q -m "Feature commit"
git checkout -q main
echo three > b.txt
git add . && git commit -q -m "Third commit"
git tag v1.0.0 HEAD~1
git tag -a v1.1.0 -m "Release 1.1.0" HEAD
mkdir -p deep/er/est && printf 'x\n' > deep/er/est/file.rb
printf 'line 1\nline 2\nline 3\nline 4' > multiline.txt
printf 'puts 1\nputs 2\n' > app.rb
git add . && git commit -q -m "Add deep tree" -m "Signed-off-by: Jane Doe <jane@example.com>"
git update-index --add --cacheinfo 160000,1111111111111111111111111111111111111111,sub
git commit -q -m "Add submodule"
awk 'BEGIN { for (i = 0; i < 2000; i++) print "long message line " i }' > msg.txt
echo long > long.txt && git add long.txt && git commit -q -F msg.txt
tree=$(git rev-parse HEAD^{tree})
parent=$(git rev-parse HEAD)
printf 'tree %s\nparent %s\nauthor Jane Doe <jane@example.com> 1704067200 +0000\ncommitter Jane Doe <jane@example.com> 1704067200 +0000\ngpgsig -----BEGIN PGP SIGNATURE-----\n \n abcdef\n -----END PGP SIGNATURE-----\n\nSigned commit\n' "$tree" "$parent" > signed.txt
signed=$(git hash-object -t commit -w signed.txt)
git update-ref refs/heads/signed "$signed"
"#;

struct Fixture {
    server: common::TestServer,
    path: String,
    refs: Vec<(String, String)>,
}

impl Fixture {
    async fn new(seed: &str) -> Self {
        let server = common::start().await;
        let path = common::hashed_path(seed);
        let refs = common::seed(&server, &path, FIXTURE).await;
        Self { server, path, refs }
    }

    fn repo(&self) -> Option<Repository> {
        Some(common::repo(&self.path))
    }

    fn oid(&self, name: &str) -> String {
        self.refs
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, o)| o.clone())
            .unwrap()
    }

    async fn client(&self) -> CommitServiceClient<Channel> {
        CommitServiceClient::connect(self.server.url.clone())
            .await
            .unwrap()
    }

    async fn git(&self, args: &[&str]) -> String {
        let open = self.server.state.open(self.repo().as_ref()).await.unwrap();
        let args: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        let out = open
            .read(|dir| async move { walgit_gitaly::git::run(&dir, &args).await })
            .await
            .unwrap();
        String::from_utf8(out).unwrap().trim().to_owned()
    }
}

async fn collect<T>(mut s: tonic::Streaming<T>) -> Result<Vec<T>, tonic::Status> {
    let mut out = Vec::new();
    while let Some(m) = s.message().await? {
        out.push(m);
    }
    Ok(out)
}

fn missing_repo() -> Option<Repository> {
    Some(common::repo(&common::hashed_path("does-not-exist")))
}

#[tokio::test]
async fn find_commit() {
    let fx = Fixture::new("find-commit").await;
    let mut c = fx.client().await;
    let main = fx.oid("refs/heads/main");

    let commit = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: b"main~1".to_vec(),
            trailers: true,
        })
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(commit.subject, b"Add submodule");
    assert_eq!(commit.parent_ids.len(), 1);
    let author = commit.author.unwrap();
    assert_eq!(author.name, b"Jane Doe");
    assert_eq!(author.email, b"jane@example.com");
    assert_eq!(author.timezone, b"+0000");
    assert_eq!(author.date.unwrap().seconds, 1_704_067_200);

    let with_trailers = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: b"main~2".to_vec(),
            trailers: true,
        })
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(with_trailers.trailers.len(), 1);
    assert_eq!(with_trailers.trailers[0].key, b"Signed-off-by");

    // Long messages are truncated, body_size keeps the full length.
    let long = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: main.clone().into_bytes(),
            trailers: false,
        })
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(long.id, main);
    assert_eq!(long.body.len(), 10 * 1024);
    assert!(long.body_size > 10 * 1024);
    assert_eq!(long.subject, b"long message line 0");

    // Annotated tags peel to their commit.
    let tagged = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: b"v1.1.0".to_vec(),
            trailers: false,
        })
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(tagged.subject, b"Third commit");

    let none = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: b"does-not-exist".to_vec(),
            trailers: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(none.commit.is_none());

    let err = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: b"-foo".to_vec(),
            trailers: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: Vec::new(),
            trailers: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .find_commit(FindCommitRequest {
            repository: missing_repo(),
            revision: b"main".to_vec(),
            trailers: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn ancestry_and_counts() {
    let fx = Fixture::new("ancestry").await;
    let mut c = fx.client().await;
    let main = fx.oid("refs/heads/main");
    let feature = fx.oid("refs/heads/feature");
    let v1 = fx.git(&["rev-parse", "v1.0.0"]).await;

    let anc = |a: &str, b: &str| CommitIsAncestorRequest {
        repository: fx.repo(),
        ancestor_id: a.into(),
        child_id: b.into(),
    };
    assert!(
        c.commit_is_ancestor(anc(&v1, &main))
            .await
            .unwrap()
            .into_inner()
            .value
    );
    assert!(
        !c.commit_is_ancestor(anc(&feature, &main))
            .await
            .unwrap()
            .into_inner()
            .value
    );
    assert!(
        !c.commit_is_ancestor(anc("nope", &main))
            .await
            .unwrap()
            .into_inner()
            .value
    );
    let err = c.commit_is_ancestor(anc("", &main)).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty ancestor sha");

    #[allow(deprecated)]
    let count = |revision: &[u8], all: bool, path: &[u8]| CountCommitsRequest {
        repository: fx.repo(),
        revision: revision.to_vec(),
        all,
        path: path.to_vec(),
        ..CountCommitsRequest::default()
    };
    let n = |r: CountCommitsResponse| r.count;
    assert_eq!(
        n(c.count_commits(count(b"main", false, b""))
            .await
            .unwrap()
            .into_inner()),
        6
    );
    assert_eq!(
        n(c.count_commits(count(b"", true, b""))
            .await
            .unwrap()
            .into_inner()),
        8
    );
    assert_eq!(
        n(c.count_commits(count(b"main", false, b"dir"))
            .await
            .unwrap()
            .into_inner()),
        2
    );
    assert_eq!(
        n(c.count_commits(count(b"nope", false, b""))
            .await
            .unwrap()
            .into_inner()),
        0
    );
    let revs = CountCommitsRequest {
        repository: fx.repo(),
        revisions: vec![b"feature".to_vec(), b"--not".to_vec(), b"main".to_vec()],
        ..CountCommitsRequest::default()
    };
    assert_eq!(c.count_commits(revs).await.unwrap().into_inner().count, 1);
    let before = CountCommitsRequest {
        repository: fx.repo(),
        revisions: vec![b"main".to_vec()],
        before: Some(prost_types::Timestamp {
            seconds: 1_000,
            nanos: 0,
        }),
        ..CountCommitsRequest::default()
    };
    assert_eq!(c.count_commits(before).await.unwrap().into_inner().count, 0);
    let err = c.count_commits(count(b"", false, b"")).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty Revision and false All");

    let div = c
        .count_diverging_commits(CountDivergingCommitsRequest {
            repository: fx.repo(),
            from: b"feature".to_vec(),
            to: b"main".to_vec(),
            max_count: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((div.left_count, div.right_count), (1, 4));
    let err = c
        .count_diverging_commits(CountDivergingCommitsRequest {
            repository: fx.repo(),
            from: Vec::new(),
            to: b"main".to_vec(),
            max_count: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .count_diverging_commits(CountDivergingCommitsRequest {
            repository: fx.repo(),
            from: b"nope".to_vec(),
            to: b"main".to_vec(),
            max_count: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
}

fn subjects(commits: &[GitCommit]) -> Vec<String> {
    commits
        .iter()
        .map(|c| String::from_utf8_lossy(&c.subject).into_owned())
        .collect()
}

#[tokio::test]
async fn list_commits_paginates() {
    let fx = Fixture::new("list-commits").await;
    let mut c = fx.client().await;

    let req = |token: &str, limit: i32| ListCommitsRequest {
        repository: fx.repo(),
        revisions: vec!["main".into(), "--not".into(), "v1.0.0".into()],
        pagination_params: Some(PaginationParameter {
            page_token: token.into(),
            limit,
        }),
        ..ListCommitsRequest::default()
    };
    let all = collect(c.list_commits(req("", 0)).await.unwrap().into_inner())
        .await
        .unwrap();
    let commits: Vec<GitCommit> = all.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(
        subjects(&commits),
        [
            "long message line 0",
            "Add submodule",
            "Add deep tree",
            "Third commit"
        ]
    );
    assert!(all.iter().all(|r| r.pagination_cursor.is_none()));

    let page1 = collect(c.list_commits(req("", 2)).await.unwrap().into_inner())
        .await
        .unwrap();
    let got: Vec<GitCommit> = page1.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(subjects(&got), ["long message line 0", "Add submodule"]);
    let cursor = page1
        .last()
        .and_then(|r| r.pagination_cursor.clone())
        .unwrap()
        .next_cursor;
    let page2 = collect(c.list_commits(req(&cursor, 2)).await.unwrap().into_inner())
        .await
        .unwrap();
    let got: Vec<GitCommit> = page2.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(subjects(&got), ["Add deep tree", "Third commit"]);
    // A raw commit id is accepted as a token too.
    let raw = collect(
        c.list_commits(req(&commits[2].id, 0))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(raw.iter().map(|r| r.commits.len()).sum::<usize>(), 1);

    let reversed = collect(
        c.list_commits(ListCommitsRequest {
            repository: fx.repo(),
            revisions: vec!["main".into()],
            reverse: true,
            paths: vec![b"dir/a.txt".to_vec()],
            trailers: true,
            ..ListCommitsRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<GitCommit> = reversed.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(subjects(&got), ["Initial commit", "Second commit"]);

    let err = c
        .list_commits(ListCommitsRequest {
            repository: fx.repo(),
            ..ListCommitsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = c
        .list_commits(ListCommitsRequest {
            repository: fx.repo(),
            revisions: vec!["main".into()],
            follow: true,
            ..ListCommitsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "follow requires exactly one path");
    let stream = c
        .list_commits(ListCommitsRequest {
            repository: fx.repo(),
            revisions: vec!["does-not-exist".into()],
            ..ListCommitsRequest::default()
        })
        .await;
    let err = match stream {
        Ok(s) => collect(s.into_inner()).await.unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(err.code(), Code::Internal);
}

#[tokio::test]
async fn list_all_commits_and_quarantine() {
    let fx = Fixture::new("list-all").await;
    let mut c = fx.client().await;

    let all = collect(
        c.list_all_commits(ListAllCommitsRequest {
            repository: fx.repo(),
            pagination_params: None,
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(all.iter().map(|r| r.commits.len()).sum::<usize>(), 8);
    let limited = collect(
        c.list_all_commits(ListAllCommitsRequest {
            repository: fx.repo(),
            pagination_params: Some(PaginationParameter {
                page_token: String::new(),
                limit: 3,
            }),
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(limited.iter().map(|r| r.commits.len()).sum::<usize>(), 3);

    // A push quarantine: one new commit in a scratch object directory.
    let open = fx.server.state.open(fx.repo().as_ref()).await.unwrap();
    let local = open.handle.local().path().to_path_buf();
    let scratch = walgit_gitaly::write::Scratch::new(&fx.server.state.git_dir(&local))
        .await
        .unwrap();
    let main = fx.oid("refs/heads/main");
    let tree = fx.git(&["rev-parse", "main^{tree}"]).await;
    let new_commit = walgit_gitaly::git::run(
        scratch.git(),
        [
            "-c",
            "user.name=Jane Doe",
            "-c",
            "user.email=jane@example.com",
            "commit-tree",
            tree.as_str(),
            "-p",
            main.as_str(),
            "-m",
            "Quarantined",
        ],
    )
    .await;
    let new_commit = String::from_utf8(new_commit.unwrap())
        .unwrap()
        .trim()
        .to_owned();
    let guard = fx.server.state.register_quarantine(scratch.object_dir());
    let mut quarantined = common::repo(&fx.path);
    quarantined.git_object_directory = guard.token.clone();

    let q = collect(
        c.list_all_commits(ListAllCommitsRequest {
            repository: Some(quarantined.clone()),
            pagination_params: None,
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let ids: Vec<String> = q
        .iter()
        .flat_map(|r| r.commits.iter().map(|c| c.id.clone()))
        .collect();
    assert_eq!(ids, std::slice::from_ref(&new_commit));

    // CheckObjectsExist honours the quarantine.
    let check = |repo: Repository| {
        let revisions = vec![
            new_commit.clone().into_bytes(),
            b"main".to_vec(),
            b"main:README.md".to_vec(),
            b"nope".to_vec(),
        ];
        tokio_stream::iter(vec![CheckObjectsExistRequest {
            repository: Some(repo),
            revisions,
        }])
    };
    let res = collect(
        c.check_objects_exist(check(quarantined))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let exists: Vec<bool> = res
        .iter()
        .flat_map(|r| r.revisions.iter().map(|e| e.exists))
        .collect();
    assert_eq!(exists, [true, true, true, false]);
    let res = collect(
        c.check_objects_exist(check(common::repo(&fx.path)))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let exists: Vec<bool> = res
        .iter()
        .flat_map(|r| r.revisions.iter().map(|e| e.exists))
        .collect();
    assert_eq!(exists, [false, true, true, false]);

    // Several requests on one stream, and an invalid revision.
    let reqs = tokio_stream::iter(vec![
        CheckObjectsExistRequest {
            repository: fx.repo(),
            revisions: vec![b"main".to_vec()],
        },
        CheckObjectsExistRequest {
            repository: None,
            revisions: vec![b"feature".to_vec()],
        },
    ]);
    let res = collect(c.check_objects_exist(reqs).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(res.iter().map(|r| r.revisions.len()).sum::<usize>(), 2);
    let reqs = tokio_stream::iter(vec![CheckObjectsExistRequest {
        repository: fx.repo(),
        revisions: vec![b"-bad".to_vec()],
    }]);
    let err = match c.check_objects_exist(reqs).await {
        Ok(s) => collect(s.into_inner()).await.unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(err.code(), Code::InvalidArgument);
    drop(guard);
}

#[tokio::test]
async fn find_commits_and_by_message() {
    let fx = Fixture::new("find-commits").await;
    let mut c = fx.client().await;

    let res = collect(
        c.find_commits(FindCommitsRequest {
            repository: fx.repo(),
            limit: 2,
            offset: 1,
            include_shortstat: true,
            include_referenced_by: vec![b"refs/heads/".to_vec(), b"refs/tags/".to_vec()],
            ..FindCommitsRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let commits: Vec<GitCommit> = res.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(subjects(&commits), ["Add submodule", "Add deep tree"]);
    let stats = commits[1].short_stats.unwrap();
    assert_eq!((stats.changed_files, stats.additions), (3, 7));
    assert!(commits[0].referenced_by.is_empty());

    let tagged = collect(
        c.find_commits(FindCommitsRequest {
            repository: fx.repo(),
            revision: b"v1.1.0".to_vec(),
            limit: 1,
            include_referenced_by: vec![b"refs/tags/".to_vec()],
            trailers: true,
            ..FindCommitsRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let commit = &tagged[0].commits[0];
    assert_eq!(commit.subject, b"Third commit");
    assert_eq!(commit.referenced_by, vec![b"refs/tags/v1.1.0".to_vec()]);

    let by_path = collect(
        c.find_commits(FindCommitsRequest {
            repository: fx.repo(),
            revision: b"main".to_vec(),
            limit: 10,
            paths: vec![b"dir".to_vec()],
            ..FindCommitsRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<GitCommit> = by_path.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(subjects(&got), ["Second commit", "Initial commit"]);

    let err = match c
        .find_commits(FindCommitsRequest {
            repository: fx.repo(),
            revision: b"does-not-exist".to_vec(),
            limit: 10,
            ..FindCommitsRequest::default()
        })
        .await
    {
        Ok(s) => collect(s.into_inner()).await.unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(err.message(), "commits not found");
    assert!(!err.details().is_empty());

    let err = c
        .find_commits(FindCommitsRequest {
            repository: fx.repo(),
            paths: vec![Vec::new()],
            ..FindCommitsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let msgs = collect(
        c.commits_by_message(CommitsByMessageRequest {
            repository: fx.repo(),
            query: "COMMIT".into(),
            limit: 10,
            ..CommitsByMessageRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<GitCommit> = msgs.iter().flat_map(|r| r.commits.clone()).collect();
    assert_eq!(
        subjects(&got),
        ["Third commit", "Second commit", "Initial commit"]
    );
    let err = c
        .commits_by_message(CommitsByMessageRequest {
            repository: fx.repo(),
            ..CommitsByMessageRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "empty Query");
}

#[tokio::test]
async fn batch_lookups_stats_and_messages() {
    let fx = Fixture::new("batch").await;
    let mut c = fx.client().await;
    let main = fx.oid("refs/heads/main");
    let feature = fx.oid("refs/heads/feature");

    let by_oid = collect(
        c.list_commits_by_oid(ListCommitsByOidRequest {
            repository: fx.repo(),
            oid: vec![main.clone(), "deadbeef".into(), feature[..10].to_owned()],
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let ids: Vec<String> = by_oid
        .iter()
        .flat_map(|r| r.commits.iter().map(|c| c.id.clone()))
        .collect();
    assert_eq!(ids, [main.clone(), feature.clone()]);

    let by_ref = collect(
        c.list_commits_by_ref_name(ListCommitsByRefNameRequest {
            repository: fx.repo(),
            ref_names: vec![
                b"refs/heads/feature".to_vec(),
                b"refs/heads/nope".to_vec(),
                b"v1.1.0".to_vec(),
            ],
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let refs: Vec<(Vec<u8>, String)> = by_ref
        .iter()
        .flat_map(|r| {
            r.commit_refs
                .iter()
                .map(|c| (c.ref_name.clone(), c.commit.clone().unwrap().id))
        })
        .collect();
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0], (b"refs/heads/feature".to_vec(), feature.clone()));

    let stats = c
        .commit_stats(CommitStatsRequest {
            repository: fx.repo(),
            revision: b"main~2".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((stats.additions, stats.deletions, stats.files), (7, 0, 3));
    let root = c
        .commit_stats(CommitStatsRequest {
            repository: fx.repo(),
            revision: b"main~5".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!((root.additions, root.files), (2, 2));
    let err = c
        .commit_stats(CommitStatsRequest {
            repository: fx.repo(),
            revision: b"nope".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);

    let msgs = collect(
        c.get_commit_messages(GetCommitMessagesRequest {
            repository: fx.repo(),
            commit_ids: vec![main.clone(), feature.clone()],
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let mut by_id: Vec<(String, Vec<u8>)> = Vec::new();
    for m in msgs {
        if !m.commit_id.is_empty() {
            by_id.push((m.commit_id, Vec::new()));
        } else if let Some(last) = by_id.last_mut() {
            last.1.extend(m.message);
        }
    }
    assert_eq!(by_id.len(), 2);
    assert!(by_id[0].1.len() > 30_000);
    assert_eq!(by_id[1].1, b"Feature commit\n");
    let err = match c
        .get_commit_messages(GetCommitMessagesRequest {
            repository: fx.repo(),
            commit_ids: vec!["deadbeef".into()],
        })
        .await
    {
        Ok(s) => collect(s.into_inner()).await.unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(err.code(), Code::Internal);
}

#[tokio::test]
async fn signatures() {
    let fx = Fixture::new("signatures").await;
    let mut c = fx.client().await;
    let signed = fx.oid("refs/heads/signed");
    let main = fx.oid("refs/heads/main");

    let res = collect(
        c.get_commit_signatures(GetCommitSignaturesRequest {
            repository: fx.repo(),
            commit_ids: vec![signed.clone(), main.clone()],
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(res[0].commit_id, signed);
    assert_eq!(
        res[0].signature,
        b"-----BEGIN PGP SIGNATURE-----\n\nabcdef\n-----END PGP SIGNATURE-----"
    );
    assert_eq!(
        res[0].signer,
        get_commit_signatures_response::Signer::User as i32
    );
    let signed_text: Vec<u8> = res
        .iter()
        .skip(1)
        .flat_map(|r| r.signed_text.clone())
        .collect();
    assert!(signed_text.starts_with(b"tree "));
    assert!(signed_text.ends_with(b"\n\nSigned commit\n"));
    assert!(!String::from_utf8_lossy(&signed_text).contains("gpgsig"));
    assert!(res.iter().skip(1).all(|r| r.commit_id.is_empty()));

    let err = c
        .get_commit_signatures(GetCommitSignaturesRequest {
            repository: fx.repo(),
            commit_ids: vec!["abc".into()],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let commit = c
        .find_commit(FindCommitRequest {
            repository: fx.repo(),
            revision: b"signed".to_vec(),
            trailers: false,
        })
        .await
        .unwrap()
        .into_inner()
        .commit
        .unwrap();
    assert_eq!(commit.signature_type, SignatureType::Pgp as i32);

    let reqs = tokio_stream::iter(vec![
        FilterShasWithSignaturesRequest {
            repository: fx.repo(),
            shas: vec![signed.clone().into_bytes(), main.clone().into_bytes()],
        },
        FilterShasWithSignaturesRequest {
            repository: None,
            shas: vec![b"deadbeef".to_vec()],
        },
    ]);
    let res = collect(
        c.filter_shas_with_signatures(reqs)
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(res.len(), 2);
    assert_eq!(res[0].shas, vec![signed.into_bytes()]);
    assert!(res[1].shas.is_empty());
    let reqs = tokio_stream::iter(vec![FilterShasWithSignaturesRequest {
        repository: missing_repo(),
        shas: vec![],
    }]);
    let err = c.filter_shas_with_signatures(reqs).await.unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn tree_entry() {
    let fx = Fixture::new("tree-entry").await;
    let mut c = fx.client().await;
    let req = |path: &str| TreeEntryRequest {
        repository: fx.repo(),
        revision: b"main".to_vec(),
        path: path.as_bytes().to_vec(),
        ..TreeEntryRequest::default()
    };

    let blob = collect(c.tree_entry(req("dir/a.txt")).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(blob.len(), 1);
    assert_eq!(blob[0].r#type, tree_entry_response::ObjectType::Blob as i32);
    assert_eq!(blob[0].data, b"one\ntwo\n");
    assert_eq!(blob[0].size, 8);
    assert_eq!(blob[0].mode, 0o100644);

    let tree = collect(c.tree_entry(req("deep/")).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(tree[0].r#type, tree_entry_response::ObjectType::Tree as i32);
    assert!(tree[0].data.is_empty());

    let sub = collect(c.tree_entry(req("sub")).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(
        sub[0].r#type,
        tree_entry_response::ObjectType::Commit as i32
    );
    assert_eq!(sub[0].oid, "1111111111111111111111111111111111111111");

    let mut limited = req("multiline.txt");
    limited.limit = 4;
    let res = collect(c.tree_entry(limited).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(res[0].data, b"line");
    assert_eq!(res[0].size, 27);

    let mut ranged = req("multiline.txt");
    ranged.line_range = Some(LineRange { start: 3, end: 10 });
    let res = collect(c.tree_entry(ranged).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(res[0].data, b"line 3\nline 4");
    let mut ranged = req("multiline.txt");
    ranged.line_range = Some(LineRange { start: 5, end: 10 });
    let res = collect(c.tree_entry(ranged).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(res.len(), 1);
    assert!(res[0].data.is_empty());
    assert!(!res[0].oid.is_empty());

    let mut too_big = req("multiline.txt");
    too_big.max_size = 10;
    let err = collect(c.tree_entry(too_big).await.unwrap().into_inner())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(
        err.message(),
        "object size (27) is bigger than the maximum allowed size (10)"
    );

    let err = collect(c.tree_entry(req("nope.txt")).await.unwrap().into_inner())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = c.tree_entry(req("")).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let mut bad_range = req("multiline.txt");
    bad_range.line_range = Some(LineRange { start: 0, end: 1 });
    let err = c.tree_entry(bad_range).await.unwrap_err();
    assert_eq!(err.message(), "line range start must be at least 1");
}

fn entry_paths(res: &[GetTreeEntriesResponse]) -> Vec<String> {
    res.iter()
        .flat_map(|r| {
            r.entries
                .iter()
                .map(|e| String::from_utf8_lossy(&e.path).into_owned())
        })
        .collect()
}

#[tokio::test]
async fn get_tree_entries() {
    let fx = Fixture::new("tree-entries").await;
    let mut c = fx.client().await;
    let req = |path: &str| GetTreeEntriesRequest {
        repository: fx.repo(),
        revision: b"main".to_vec(),
        path: path.as_bytes().to_vec(),
        ..GetTreeEntriesRequest::default()
    };

    let root = collect(c.get_tree_entries(req(".")).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(
        entry_paths(&root),
        [
            "README.md",
            "app.rb",
            "b.txt",
            "deep",
            "dir",
            "long.txt",
            "multiline.txt",
            "sub"
        ]
    );
    assert_eq!(
        root[0]
            .pagination_cursor
            .as_ref()
            .map(|c| c.next_cursor.as_str()),
        Some("")
    );
    let deep = root[0].entries.iter().find(|e| e.path == b"deep").unwrap();
    assert_eq!(deep.flat_path, b"deep/er/est");
    assert_eq!(deep.commit_oid, "main");
    assert_eq!(deep.r#type, tree_entry::EntryType::Tree as i32);

    let mut sorted = req("");
    sorted.path = b".".to_vec();
    sorted.sort = get_tree_entries_request::SortBy::TreesFirst as i32;
    let res = collect(c.get_tree_entries(sorted).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(&entry_paths(&res)[..3], ["deep", "dir", "README.md"]);
    assert_eq!(entry_paths(&res).last().map(String::as_str), Some("sub"));

    let mut recursive = req("deep");
    recursive.recursive = true;
    let res = collect(c.get_tree_entries(recursive).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(
        entry_paths(&res),
        ["deep/er", "deep/er/est", "deep/er/est/file.rb"]
    );

    // Pagination: two pages of the root via the cursor.
    let mut page = req(".");
    page.pagination_params = Some(PaginationParameter {
        page_token: String::new(),
        limit: 4,
    });
    let res = collect(c.get_tree_entries(page.clone()).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(entry_paths(&res), ["README.md", "app.rb", "b.txt", "deep"]);
    let cursor = res[0].pagination_cursor.clone().unwrap().next_cursor;
    assert!(!cursor.is_empty());
    page.pagination_params = Some(PaginationParameter {
        page_token: cursor,
        limit: 100,
    });
    let res = collect(c.get_tree_entries(page.clone()).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(entry_paths(&res).len(), 4);
    assert_eq!(
        res[0]
            .pagination_cursor
            .as_ref()
            .map(|c| c.next_cursor.as_str()),
        Some("")
    );
    // Offset-based pagination.
    let mut offset = req(".");
    offset.offset = 6;
    offset.pagination_params = Some(PaginationParameter {
        page_token: String::new(),
        limit: 10,
    });
    let res = collect(c.get_tree_entries(offset).await.unwrap().into_inner())
        .await
        .unwrap();
    assert_eq!(entry_paths(&res), ["multiline.txt", "sub"]);
    page.pagination_params = Some(PaginationParameter {
        page_token: "unknown".into(),
        limit: 1,
    });
    let err = collect(c.get_tree_entries(page).await.unwrap().into_inner())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let mut with_last = req("dir");
    with_last.with_last_commit = true;
    let res = collect(c.get_tree_entries(with_last).await.unwrap().into_inner())
        .await
        .unwrap();
    let last = res[0].entries[0].last_commit.clone().unwrap();
    assert_eq!(last.subject, b"Second commit");

    let err = c.get_tree_entries(req("")).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty path");
    let details = google_status(&err);
    let detail = GetTreeEntriesError::decode(details.as_slice()).unwrap();
    assert!(matches!(
        detail.error,
        Some(get_tree_entries_error::Error::Path(_))
    ));

    let err = collect(
        c.get_tree_entries(req("missing"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "invalid revision or path");
    let err = collect(
        c.get_tree_entries(req("README.md"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.message(), "path not treeish");
    let mut missing = req("missing");
    missing.recursive = true;
    let err = collect(c.get_tree_entries(missing).await.unwrap().into_inner())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

/// The first detail's payload of a status (google.rpc.Status in grpc-status-details-bin).
fn google_status(err: &tonic::Status) -> Vec<u8> {
    #[derive(Clone, PartialEq, prost::Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }
    let st = RpcStatus::decode(err.details()).unwrap();
    st.details[0].value.clone()
}

#[tokio::test]
async fn list_files_and_last_commits() {
    let fx = Fixture::new("list-files").await;
    let mut c = fx.client().await;

    let files = collect(
        c.list_files(ListFilesRequest {
            repository: fx.repo(),
            revision: Vec::new(),
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    let paths: Vec<String> = files
        .iter()
        .flat_map(|r| {
            r.paths
                .iter()
                .map(|p| String::from_utf8_lossy(p).into_owned())
        })
        .collect();
    assert!(paths.contains(&"deep/er/est/file.rb".to_owned()));
    assert!(!paths.contains(&"sub".to_owned()));
    assert_eq!(paths.len(), 7);
    let none = collect(
        c.list_files(ListFilesRequest {
            repository: fx.repo(),
            revision: b"nope".to_vec(),
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(none.len(), 1);
    assert!(none[0].paths.is_empty());

    let last = c
        .last_commit_for_path(LastCommitForPathRequest {
            repository: fx.repo(),
            revision: b"main".to_vec(),
            path: b"dir/a.txt".to_vec(),
            ..LastCommitForPathRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(last.commit.unwrap().subject, b"Second commit");
    let root = c
        .last_commit_for_path(LastCommitForPathRequest {
            repository: fx.repo(),
            revision: b"main".to_vec(),
            path: Vec::new(),
            ..LastCommitForPathRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(root.commit.unwrap().id, fx.oid("refs/heads/main"));
    let missing = c
        .last_commit_for_path(LastCommitForPathRequest {
            repository: fx.repo(),
            revision: b"nope".to_vec(),
            path: b"dir".to_vec(),
            ..LastCommitForPathRequest::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(missing.commit.is_none());
    let err = c
        .last_commit_for_path(LastCommitForPathRequest {
            repository: fx.repo(),
            revision: b"main".to_vec(),
            path: b"../etc".to_vec(),
            ..LastCommitForPathRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "path escapes repository");

    let res = collect(
        c.list_last_commits_for_tree(ListLastCommitsForTreeRequest {
            repository: fx.repo(),
            revision: "main".into(),
            path: Vec::new(),
            limit: 25,
            offset: 0,
            ..ListLastCommitsForTreeRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(res.len(), 1);
    let got: Vec<(String, String)> = res[0]
        .commits
        .iter()
        .map(|c| {
            (
                String::from_utf8_lossy(&c.path_bytes).into_owned(),
                String::from_utf8_lossy(&c.commit.as_ref().unwrap().subject).into_owned(),
            )
        })
        .collect();
    assert_eq!(got[0], ("deep".into(), "Add deep tree".into()));
    assert_eq!(got[1], ("dir".into(), "Second commit".into()));
    assert!(got.contains(&("b.txt".into(), "Third commit".into())));
    assert!(got.contains(&("sub".into(), "Add submodule".into())));
    assert_eq!(got.last().map(|g| g.0.as_str()), Some("sub"));

    let res = collect(
        c.list_last_commits_for_tree(ListLastCommitsForTreeRequest {
            repository: fx.repo(),
            revision: "main".into(),
            path: b"dir/".to_vec(),
            limit: 1,
            offset: 0,
            ..ListLastCommitsForTreeRequest::default()
        })
        .await
        .unwrap()
        .into_inner(),
    )
    .await
    .unwrap();
    assert_eq!(res[0].commits[0].path_bytes, b"dir/a.txt");
    let err = c
        .list_last_commits_for_tree(ListLastCommitsForTreeRequest {
            repository: fx.repo(),
            revision: "main".into(),
            limit: -1,
            ..ListLastCommitsForTreeRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "limit negative");
}

#[tokio::test]
async fn raw_blame() {
    let fx = Fixture::new("blame").await;
    let mut c = fx.client().await;
    let req = |path: &str, range: &str| RawBlameRequest {
        repository: fx.repo(),
        revision: b"main".to_vec(),
        path: path.as_bytes().to_vec(),
        range: range.as_bytes().to_vec(),
        ..RawBlameRequest::default()
    };
    let res = collect(
        c.raw_blame(req("dir/a.txt", ""))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let text: Vec<u8> = res.iter().flat_map(|r| r.data.clone()).collect();
    let text = String::from_utf8(text).unwrap();
    assert!(text.contains("\tone\n"));
    assert!(text.contains("summary Second commit"));

    let ranged = collect(
        c.raw_blame(req("multiline.txt", "2,3"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let text: Vec<u8> = ranged.iter().flat_map(|r| r.data.clone()).collect();
    let text = String::from_utf8(text).unwrap();
    assert!(text.contains("\tline 2\n") && !text.contains("\tline 1\n"));

    let err = collect(c.raw_blame(req("nope.txt", "")).await.unwrap().into_inner())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let detail = RawBlameError::decode(google_status(&err).as_slice()).unwrap();
    assert!(matches!(
        detail.error,
        Some(raw_blame_error::Error::PathNotFound(_))
    ));

    let err = collect(
        c.raw_blame(req("multiline.txt", "10,20"))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let detail = RawBlameError::decode(google_status(&err).as_slice()).unwrap();
    assert!(matches!(
        detail.error,
        Some(raw_blame_error::Error::OutOfRange(
            raw_blame_error::OutOfRangeError { actual_lines: 4 }
        ))
    ));

    let err = c.raw_blame(req("a.txt", "1-2")).await.unwrap_err();
    assert_eq!(err.message(), "invalid Range");
    let err = c.raw_blame(req("../x", "")).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn commit_languages() {
    let fx = Fixture::new("languages").await;
    let mut c = fx.client().await;
    let res = c
        .commit_languages(CommitLanguagesRequest {
            repository: fx.repo(),
            revision: Vec::new(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(res.languages.len(), 1);
    let ruby = &res.languages[0];
    assert_eq!(ruby.name, "Ruby");
    assert_eq!(ruby.color, "#701516");
    assert_eq!(ruby.bytes, 14 + 2);
    assert!((ruby.share - 100.0).abs() < f32::EPSILON);

    let err = c
        .commit_languages(CommitLanguagesRequest {
            repository: fx.repo(),
            revision: b"nope".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
}
