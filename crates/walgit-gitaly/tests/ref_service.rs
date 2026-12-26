#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use gitaly_proto::find_all_tags_request::SortBy as TagSortBy;
use gitaly_proto::find_all_tags_request::sort_by::Key as TagSortKey;
use gitaly_proto::find_local_branches_request::SortBy as LocalSortBy;
use gitaly_proto::list_refs_request::SortBy as ListRefsSortBy;
use gitaly_proto::list_refs_request::sort_by::Key as ListRefsSortKey;
use gitaly_proto::ref_service_client::RefServiceClient;
use gitaly_proto::update_references_request::Update;
use gitaly_proto::*;
use prost::Message;
use tonic::transport::Channel;
use tonic::{Code, Status, Streaming};

const ZERO: &str = "0000000000000000000000000000000000000000";

/// BASIC plus remote-tracking refs and a (fake-)signed annotated tag.
const FIXTURE: &str = r#"
git update-ref refs/remotes/origin/main main
git update-ref refs/remotes/origin/feature feature
oid=$(printf 'object %s\ntype commit\ntag signed\ntagger Jane Doe <jane@example.com> 1704067200 +0000\n\nSigned release\n-----BEGIN PGP SIGNATURE-----\nfake\n-----END PGP SIGNATURE-----\n' "$(git rev-parse main)" | git hash-object -t tag -w --stdin)
git update-ref refs/tags/signed $oid
"#;

struct Fixture {
    client: RefServiceClient<Channel>,
    repo: Repository,
    refs: Vec<(String, String)>,
    _server: common::TestServer,
}

impl Fixture {
    fn oid(&self, name: &str) -> String {
        self.refs
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, o)| o.clone())
            .unwrap_or_else(|| panic!("no ref {name}"))
    }
}

async fn setup(seed: &str) -> Fixture {
    let server = common::start().await;
    let path = common::hashed_path(seed);
    let script = format!("{}\n{FIXTURE}", common::BASIC);
    let refs = common::seed(&server, &path, &script).await;
    let client = RefServiceClient::connect(server.url.clone()).await.unwrap();
    Fixture {
        client,
        repo: common::repo(&path),
        refs,
        _server: server,
    }
}

async fn collect<T>(mut s: Streaming<T>) -> Result<Vec<T>, Status> {
    let mut out = Vec::new();
    while let Some(m) = s.message().await? {
        out.push(m);
    }
    Ok(out)
}

fn missing_repo() -> Repository {
    common::repo(&common::hashed_path("does-not-exist"))
}

/// Decode the single Gitaly error detail of a status.
fn detail<M: Message + Default>(status: &Status, type_name: &str) -> M {
    #[derive(Clone, PartialEq, Message)]
    struct RpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_types::Any>,
    }
    let st = RpcStatus::decode(status.details()).unwrap();
    assert_eq!(st.details.len(), 1);
    assert_eq!(
        st.details[0].type_url,
        format!("type.googleapis.com/gitaly.{type_name}")
    );
    M::decode(st.details[0].value.as_slice()).unwrap()
}

fn names(b: &[Vec<u8>]) -> Vec<String> {
    b.iter()
        .map(|n| String::from_utf8_lossy(n).into_owned())
        .collect()
}

#[tokio::test]
async fn find_default_branch_name() {
    let mut f = setup("default-branch").await;
    let resp = f
        .client
        .find_default_branch_name(FindDefaultBranchNameRequest {
            repository: Some(f.repo.clone()),
            head_only: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.name, b"refs/heads/main");

    let resp = f
        .client
        .find_default_branch_name(FindDefaultBranchNameRequest {
            repository: Some(f.repo.clone()),
            head_only: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.name, b"refs/heads/main");

    let err = f
        .client
        .find_default_branch_name(FindDefaultBranchNameRequest {
            repository: Some(missing_repo()),
            head_only: false,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    let err = f
        .client
        .find_default_branch_name(FindDefaultBranchNameRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn find_local_branches() {
    let mut f = setup("local-branches").await;
    let req = |pagination: Option<PaginationParameter>| FindLocalBranchesRequest {
        repository: Some(f.repo.clone()),
        pagination_params: pagination,
        ..FindLocalBranchesRequest::default()
    };
    let msgs = collect(
        f.client
            .find_local_branches(req(None))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let branches: Vec<_> = msgs.into_iter().flat_map(|m| m.local_branches).collect();
    let got: Vec<_> = branches
        .iter()
        .map(|b| String::from_utf8_lossy(&b.name).into_owned())
        .collect();
    assert_eq!(got, ["refs/heads/feature", "refs/heads/main"]);
    let main = branches[1].target_commit.as_ref().unwrap();
    assert_eq!(main.id, f.oid("refs/heads/main"));
    assert_eq!(main.subject, b"Third commit");
    assert_eq!(main.author.as_ref().unwrap().name, b"Jane Doe");
    assert_eq!(main.parent_ids.len(), 1);
    assert!(!main.tree_id.is_empty());

    // Pagination: after "feature", one item.
    let msgs = collect(
        f.client
            .find_local_branches(req(Some(PaginationParameter {
                page_token: "refs/heads/feature".into(),
                limit: 1,
            })))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = msgs
        .iter()
        .flat_map(|m| m.local_branches.iter().map(|b| b.name.clone()))
        .collect();
    assert_eq!(got, [b"refs/heads/main".to_vec()]);

    let err = collect(
        f.client
            .find_local_branches(req(Some(PaginationParameter {
                page_token: "refs/heads/nope".into(),
                limit: 10,
            })))
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "invalid page token: sending lines: could not find page token"
    );

    // Sorting by committer date descending and excluding a branch.
    let msgs = collect(
        f.client
            .find_local_branches(FindLocalBranchesRequest {
                repository: Some(f.repo.clone()),
                sort_by: LocalSortBy::UpdatedDesc as i32,
                exclude_patterns: vec![b"refs/heads/feature".to_vec()],
                ..FindLocalBranchesRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = msgs
        .iter()
        .flat_map(|m| m.local_branches.iter().map(|b| b.name.clone()))
        .collect();
    assert_eq!(got, [b"refs/heads/main".to_vec()]);

    let err = f
        .client
        .find_local_branches(FindLocalBranchesRequest {
            repository: Some(f.repo.clone()),
            exclude_patterns: vec![b"main".to_vec()],
            ..FindLocalBranchesRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        r#"exclude pattern must start with "refs/heads/": "main""#
    );
}

#[tokio::test]
async fn find_all_branches_and_merged() {
    let mut f = setup("all-branches").await;
    let all = collect(
        f.client
            .find_all_branches(FindAllBranchesRequest {
                repository: Some(f.repo.clone()),
                ..FindAllBranchesRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let branches: Vec<_> = all.into_iter().flat_map(|m| m.branches).collect();
    let got: Vec<_> = branches
        .iter()
        .map(|b| String::from_utf8_lossy(&b.name).into_owned())
        .collect();
    assert_eq!(
        got,
        [
            "refs/heads/feature",
            "refs/heads/main",
            "refs/remotes/origin/feature",
            "refs/remotes/origin/main"
        ]
    );
    assert_eq!(
        branches[0].target.as_ref().unwrap().subject,
        b"Feature commit"
    );

    let merged = collect(
        f.client
            .find_all_branches(FindAllBranchesRequest {
                repository: Some(f.repo.clone()),
                merged_only: true,
                merged_branches: vec![],
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = merged
        .iter()
        .flat_map(|m| m.branches.iter().map(|b| b.name.clone()))
        .collect();
    assert_eq!(
        got,
        [
            b"refs/heads/main".to_vec(),
            b"refs/remotes/origin/main".to_vec()
        ]
    );

    let err = f
        .client
        .find_all_branches(FindAllBranchesRequest {
            repository: Some(missing_repo()),
            ..FindAllBranchesRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn find_all_remote_branches() {
    let mut f = setup("remote-branches").await;
    let msgs = collect(
        f.client
            .find_all_remote_branches(FindAllRemoteBranchesRequest {
                repository: Some(f.repo.clone()),
                remote_name: "origin".into(),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let branches: Vec<_> = msgs.into_iter().flat_map(|m| m.branches).collect();
    let got: Vec<_> = branches
        .iter()
        .map(|b| String::from_utf8_lossy(&b.name).into_owned())
        .collect();
    assert_eq!(
        got,
        ["refs/remotes/origin/feature", "refs/remotes/origin/main"]
    );
    assert_eq!(
        branches[1].target_commit.as_ref().unwrap().id,
        f.oid("refs/heads/main")
    );

    let err = f
        .client
        .find_all_remote_branches(FindAllRemoteBranchesRequest {
            repository: Some(f.repo.clone()),
            remote_name: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty RemoteName");
}

#[tokio::test]
async fn find_all_tags() {
    let mut f = setup("all-tags").await;
    let msgs = collect(
        f.client
            .find_all_tags(FindAllTagsRequest {
                repository: Some(f.repo.clone()),
                ..FindAllTagsRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let tags: Vec<_> = msgs.into_iter().flat_map(|m| m.tags).collect();
    let got: Vec<_> = tags
        .iter()
        .map(|t| String::from_utf8_lossy(&t.name).into_owned())
        .collect();
    assert_eq!(got, ["signed", "v1.0.0", "v1.1.0"]);

    let signed = &tags[0];
    assert_eq!(signed.id, f.oid("refs/tags/signed"));
    assert_eq!(signed.signature_type, SignatureType::Pgp as i32);
    assert!(signed.message.starts_with(b"Signed release\n-----BEGIN"));
    assert_eq!(
        signed.tagger.as_ref().unwrap().date.unwrap().seconds,
        1_704_067_200
    );

    let light = &tags[1];
    assert_eq!(light.id, f.oid("refs/tags/v1.0.0"));
    assert!(light.message.is_empty());
    assert_eq!(
        light.target_commit.as_ref().unwrap().subject,
        b"Second commit"
    );

    let annotated = &tags[2];
    assert_eq!(annotated.id, f.oid("refs/tags/v1.1.0"));
    assert_eq!(annotated.message, b"Release 1.1.0");
    assert_eq!(annotated.message_size, 13);
    let target = annotated.target_commit.as_ref().unwrap();
    assert_eq!(target.id, f.oid("refs/heads/main"));

    // Descending refname with pagination.
    let msgs = collect(
        f.client
            .find_all_tags(FindAllTagsRequest {
                repository: Some(f.repo.clone()),
                sort_by: Some(TagSortBy {
                    key: TagSortKey::Refname as i32,
                    direction: SortDirection::Descending as i32,
                }),
                pagination_params: Some(PaginationParameter {
                    page_token: "refs/tags/v1.1.0".into(),
                    limit: 1,
                }),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = msgs
        .iter()
        .flat_map(|m| m.tags.iter().map(|t| t.name.clone()))
        .collect();
    assert_eq!(got, [b"v1.0.0".to_vec()]);

    let err = f
        .client
        .find_all_tags(FindAllTagsRequest {
            repository: Some(f.repo.clone()),
            sort_by: Some(TagSortBy {
                key: 42,
                direction: 0,
            }),
            ..FindAllTagsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = collect(
        f.client
            .find_all_tags(FindAllTagsRequest {
                repository: Some(f.repo.clone()),
                pagination_params: Some(PaginationParameter {
                    page_token: "refs/tags/nope".into(),
                    limit: 5,
                }),
                ..FindAllTagsRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn find_tag() {
    let mut f = setup("find-tag").await;
    let tag = f
        .client
        .find_tag(FindTagRequest {
            repository: Some(f.repo.clone()),
            tag_name: b"v1.1.0".to_vec(),
        })
        .await
        .unwrap()
        .into_inner()
        .tag
        .unwrap();
    assert_eq!(tag.name, b"v1.1.0");
    assert_eq!(tag.id, f.oid("refs/tags/v1.1.0"));
    assert_eq!(tag.message, b"Release 1.1.0");
    assert_eq!(tag.tagger.as_ref().unwrap().email, b"jane@example.com");
    assert_eq!(tag.target_commit.as_ref().unwrap().subject, b"Third commit");

    let tag = f
        .client
        .find_tag(FindTagRequest {
            repository: Some(f.repo.clone()),
            tag_name: b"v1.0.0".to_vec(),
        })
        .await
        .unwrap()
        .into_inner()
        .tag
        .unwrap();
    assert_eq!(tag.id, f.oid("refs/tags/v1.0.0"));
    assert!(tag.tagger.is_none());
    assert_eq!(
        tag.target_commit.as_ref().unwrap().subject,
        b"Second commit"
    );

    let err = f
        .client
        .find_tag(FindTagRequest {
            repository: Some(f.repo.clone()),
            tag_name: b"nope".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(err.message(), "tag does not exist");
    let d: FindTagError = detail(&err, "FindTagError");
    match d.error.unwrap() {
        find_tag_error::Error::TagNotFound(e) => assert_eq!(e.reference_name, b"refs/tags/nope"),
    }

    let err = f
        .client
        .find_tag(FindTagRequest {
            repository: Some(f.repo.clone()),
            tag_name: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "tag name is empty");
}

#[tokio::test]
async fn ref_exists() {
    let mut f = setup("ref-exists").await;
    for (name, want) in [
        ("refs/heads/main", true),
        ("refs/tags/v1.1.0", true),
        ("refs/heads/nope", false),
        ("refs/heads", false),
    ] {
        let got = f
            .client
            .ref_exists(RefExistsRequest {
                repository: Some(f.repo.clone()),
                r#ref: name.as_bytes().to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
            .value;
        assert_eq!(got, want, "{name}");
    }
    let err = f
        .client
        .ref_exists(RefExistsRequest {
            repository: Some(f.repo.clone()),
            r#ref: b"main".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "invalid refname");
}

#[tokio::test]
async fn find_branch() {
    let mut f = setup("find-branch").await;
    let branch = f
        .client
        .find_branch(FindBranchRequest {
            repository: Some(f.repo.clone()),
            name: b"feature".to_vec(),
        })
        .await
        .unwrap()
        .into_inner()
        .branch
        .unwrap();
    assert_eq!(branch.name, b"feature");
    let commit = branch.target_commit.unwrap();
    assert_eq!(commit.id, f.oid("refs/heads/feature"));
    assert_eq!(commit.subject, b"Feature commit");

    let resp = f
        .client
        .find_branch(FindBranchRequest {
            repository: Some(f.repo.clone()),
            name: b"nope".to_vec(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(resp.branch.is_none());

    let err = f
        .client
        .find_branch(FindBranchRequest {
            repository: Some(f.repo.clone()),
            name: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "Branch name cannot be empty");

    // `feat*` resolves to another ref first: ambiguous, like Gitaly's GetReference.
    let err = f
        .client
        .find_branch(FindBranchRequest {
            repository: Some(f.repo.clone()),
            name: b"feat*".to_vec(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("reference is ambiguous"));
}

#[tokio::test]
async fn update_references() {
    let mut f = setup("update-references").await;
    let main = f.oid("refs/heads/main");
    let feature = f.oid("refs/heads/feature");
    let upd = |r: &str, old: &str, new: &str| Update {
        reference: r.as_bytes().to_vec(),
        old_object_id: old.as_bytes().to_vec(),
        new_object_id: new.as_bytes().to_vec(),
    };

    // Two messages: create a ref (must not exist), then force-update another.
    let reqs = vec![
        UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![upd("refs/keep-around/x", ZERO, &main)],
        },
        UpdateReferencesRequest {
            repository: None,
            updates: vec![upd("refs/heads/feature", "", &main)],
        },
    ];
    f.client
        .update_references(tokio_stream::iter(reqs))
        .await
        .unwrap();
    let list = list_refs(&mut f, &["refs/keep-around/", "refs/heads/feature"]).await;
    assert_eq!(
        list,
        [
            ("refs/heads/feature".to_owned(), main.clone()),
            ("refs/keep-around/x".to_owned(), main.clone())
        ]
    );

    // Mismatching old value: Aborted with a ReferenceStateMismatchError.
    let err = f
        .client
        .update_references(tokio_stream::iter(vec![UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![upd("refs/heads/feature", &feature, &feature)],
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Aborted);
    let d: UpdateReferencesError = detail(&err, "UpdateReferencesError");
    match d.error.unwrap() {
        update_references_error::Error::ReferenceStateMismatch(e) => {
            assert_eq!(e.reference_name, b"refs/heads/feature");
            assert_eq!(e.expected_object_id, feature.as_bytes());
            assert_eq!(e.actual_object_id, main.as_bytes());
        }
        other => panic!("unexpected detail {other:?}"),
    }

    // Raceless update and deletion.
    f.client
        .update_references(tokio_stream::iter(vec![UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![
                upd("refs/heads/feature", &main, &feature),
                upd("refs/keep-around/x", &main, ZERO),
            ],
        }]))
        .await
        .unwrap();
    let list = list_refs(&mut f, &["refs/keep-around/", "refs/heads/feature"]).await;
    assert_eq!(list, [("refs/heads/feature".to_owned(), feature.clone())]);

    // Missing object.
    let err = f
        .client
        .update_references(tokio_stream::iter(vec![UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![upd("refs/heads/x", "", &"1".repeat(40))],
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(err.message(), "target object missing");

    // Invalid reference name: InvalidArgument with an InvalidRefFormatError.
    let err = f
        .client
        .update_references(tokio_stream::iter(vec![UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![upd("heads/x", "", &main)],
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "validating reference: reference is not fully qualified"
    );
    let d: UpdateReferencesError = detail(&err, "UpdateReferencesError");
    assert!(matches!(
        d.error.unwrap(),
        update_references_error::Error::InvalidFormat(e) if e.refs == [b"heads/x".to_vec()]
    ));

    let err = f
        .client
        .update_references(tokio_stream::iter(vec![UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![upd("refs/heads/x", "", "invalid-hex")],
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        r#"validating new object ID: invalid object ID: "invalid-hex", expected length 40, got 11"#
    );

    let err = f
        .client
        .update_references(tokio_stream::iter(vec![UpdateReferencesRequest {
            repository: Some(f.repo.clone()),
            updates: vec![],
        }]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "no updates specified");

    let err = f
        .client
        .update_references(tokio_stream::iter(vec![
            UpdateReferencesRequest {
                repository: Some(f.repo.clone()),
                updates: vec![upd("refs/heads/y", "", &main)],
            },
            UpdateReferencesRequest {
                repository: Some(f.repo.clone()),
                updates: vec![upd("refs/heads/z", "", &main)],
            },
        ]))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "repository set in subsequent request");
}

#[tokio::test]
async fn delete_refs() {
    let mut f = setup("delete-refs").await;
    f.client
        .delete_refs(DeleteRefsRequest {
            repository: Some(f.repo.clone()),
            refs: vec![b"refs/heads/feature".to_vec(), b"refs/heads/nope".to_vec()],
            except_with_prefix: vec![],
        })
        .await
        .unwrap();
    let left = list_refs(&mut f, &["refs/heads/"]).await;
    assert_eq!(
        left.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
        ["refs/heads/main"]
    );

    // Everything except branches and tags.
    f.client
        .delete_refs(DeleteRefsRequest {
            repository: Some(f.repo.clone()),
            refs: vec![],
            except_with_prefix: vec![b"refs/heads/".to_vec(), b"refs/tags/".to_vec()],
        })
        .await
        .unwrap();
    let left = list_refs(&mut f, &["refs/"]).await;
    assert_eq!(
        left.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(),
        [
            "refs/heads/main",
            "refs/tags/signed",
            "refs/tags/v1.0.0",
            "refs/tags/v1.1.0"
        ]
    );

    let err = f
        .client
        .delete_refs(DeleteRefsRequest {
            repository: Some(f.repo.clone()),
            refs: vec![b"refs/heads/a b".to_vec()],
            except_with_prefix: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "invalid references");
    let d: DeleteRefsError = detail(&err, "DeleteRefsError");
    assert!(matches!(
        d.error.unwrap(),
        delete_refs_error::Error::InvalidFormat(e) if e.refs == [b"refs/heads/a b".to_vec()]
    ));

    let err = f
        .client
        .delete_refs(DeleteRefsRequest {
            repository: Some(f.repo.clone()),
            refs: vec![b"refs/heads/main".to_vec()],
            except_with_prefix: vec![b"refs/".to_vec()],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(
        err.message(),
        "ExceptWithPrefix and Refs are mutually exclusive"
    );
    let err = f
        .client
        .delete_refs(DeleteRefsRequest {
            repository: Some(f.repo.clone()),
            ..DeleteRefsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.message(), "empty ExceptWithPrefix and Refs");
}

#[tokio::test]
async fn ref_names_containing_commit() {
    let mut f = setup("containing").await;
    let initial = {
        let open = f._server.state.open(Some(&f.repo)).await.unwrap();
        let out = open
            .read(|dir| async move {
                walgit_gitaly::git::run(&dir, ["rev-list", "--max-parents=0", "main"]).await
            })
            .await
            .unwrap();
        String::from_utf8(out).unwrap().trim().to_owned()
    };

    let msgs = collect(
        f.client
            .list_branch_names_containing_commit(ListBranchNamesContainingCommitRequest {
                repository: Some(f.repo.clone()),
                commit_id: initial.clone(),
                limit: 0,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = msgs.iter().flat_map(|m| names(&m.branch_names)).collect();
    assert_eq!(got, ["feature", "main"]);

    let msgs = collect(
        f.client
            .list_branch_names_containing_commit(ListBranchNamesContainingCommitRequest {
                repository: Some(f.repo.clone()),
                commit_id: f.oid("refs/heads/feature"),
                limit: 0,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = msgs.iter().flat_map(|m| names(&m.branch_names)).collect();
    assert_eq!(got, ["feature"]);

    let msgs = collect(
        f.client
            .list_tag_names_containing_commit(ListTagNamesContainingCommitRequest {
                repository: Some(f.repo.clone()),
                commit_id: initial.clone(),
                limit: 2,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let got: Vec<_> = msgs.iter().flat_map(|m| names(&m.tag_names)).collect();
    assert_eq!(got, ["signed", "v1.0.0"]);

    let err = f
        .client
        .list_tag_names_containing_commit(ListTagNamesContainingCommitRequest {
            repository: Some(f.repo.clone()),
            commit_id: "abc".into(),
            limit: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    let err = f
        .client
        .list_branch_names_containing_commit(ListBranchNamesContainingCommitRequest {
            repository: Some(missing_repo()),
            commit_id: initial,
            limit: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn tag_signatures_and_messages() {
    let mut f = setup("tag-signatures").await;
    let signed = f.oid("refs/tags/signed");
    let annotated = f.oid("refs/tags/v1.1.0");

    let msgs = collect(
        f.client
            .get_tag_signatures(GetTagSignaturesRequest {
                repository: Some(f.repo.clone()),
                tag_revisions: vec![signed.clone()],
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let sigs: Vec<_> = msgs.into_iter().flat_map(|m| m.signatures).collect();
    assert_eq!(sigs.len(), 1);
    assert_eq!(sigs[0].tag_id, signed);
    assert_eq!(
        sigs[0].signature,
        b"-----BEGIN PGP SIGNATURE-----\nfake\n-----END PGP SIGNATURE-----"
    );
    assert!(sigs[0].content.starts_with(b"object "));
    assert!(sigs[0].content.ends_with(b"\n\nSigned release\n"));

    let err = f
        .client
        .get_tag_signatures(GetTagSignaturesRequest {
            repository: Some(f.repo.clone()),
            tag_revisions: vec![],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "missing revisions");
    let err = f
        .client
        .get_tag_signatures(GetTagSignaturesRequest {
            repository: Some(f.repo.clone()),
            tag_revisions: vec!["-evil".into()],
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let msgs = collect(
        f.client
            .get_tag_messages(GetTagMessagesRequest {
                repository: Some(f.repo.clone()),
                tag_ids: vec![annotated.clone(), signed.clone()],
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let mut by_id: Vec<(String, Vec<u8>)> = Vec::new();
    for m in msgs {
        if !m.tag_id.is_empty() {
            by_id.push((m.tag_id, Vec::new()));
        }
        by_id.last_mut().unwrap().1.extend(m.message);
    }
    assert_eq!(by_id[0], (annotated, b"Release 1.1.0\n".to_vec()));
    assert_eq!(by_id[1].0, signed);
    assert!(by_id[1].1.starts_with(b"Signed release\n-----BEGIN PGP"));

    let err = collect(
        f.client
            .get_tag_messages(GetTagMessagesRequest {
                repository: Some(f.repo.clone()),
                tag_ids: vec![f.oid("refs/heads/main")],
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert!(err.message().contains("expected tag, got commit"));
}

async fn list_refs(f: &mut Fixture, patterns: &[&str]) -> Vec<(String, String)> {
    let msgs = collect(
        f.client
            .list_refs(ListRefsRequest {
                repository: Some(f.repo.clone()),
                patterns: patterns.iter().map(|p| p.as_bytes().to_vec()).collect(),
                ..ListRefsRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    msgs.into_iter()
        .flat_map(|m| m.references)
        .map(|r| (String::from_utf8(r.name).unwrap(), r.target))
        .collect()
}

#[tokio::test]
async fn list_refs_shapes() {
    let mut f = setup("list-refs").await;
    let main = f.oid("refs/heads/main");

    let all = list_refs(&mut f, &["refs/heads/", "refs/tags/v1.0.0"]).await;
    assert_eq!(
        all,
        [
            ("refs/heads/feature".to_owned(), f.oid("refs/heads/feature")),
            ("refs/heads/main".to_owned(), main.clone()),
            ("refs/tags/v1.0.0".to_owned(), f.oid("refs/tags/v1.0.0")),
        ]
    );
    let globbed = list_refs(&mut f, &["refs/tags/v*"]).await;
    assert_eq!(globbed.len(), 2);

    // HEAD, descending, excluded pattern, pagination with a cursor.
    let req = |token: &str| ListRefsRequest {
        repository: Some(f.repo.clone()),
        patterns: vec![b"refs/".to_vec()],
        head: true,
        sort_by: Some(ListRefsSortBy {
            key: ListRefsSortKey::Refname as i32,
            direction: SortDirection::Descending as i32,
        }),
        exclude_patterns: vec![b"refs/remotes/".to_vec()],
        pagination_params: Some(PaginationParameter {
            page_token: token.into(),
            limit: 2,
        }),
        ..ListRefsRequest::default()
    };
    let msgs = collect(f.client.list_refs(req("")).await.unwrap().into_inner())
        .await
        .unwrap();
    let refs: Vec<_> = msgs.iter().flat_map(|m| m.references.clone()).collect();
    let got: Vec<_> = refs
        .iter()
        .map(|r| String::from_utf8_lossy(&r.name).into_owned())
        .collect();
    assert_eq!(got, ["HEAD", "refs/tags/v1.1.0", "refs/tags/v1.0.0"]);
    assert_eq!(refs[0].target, main);
    let cursor = msgs
        .last()
        .unwrap()
        .pagination_cursor
        .as_ref()
        .unwrap()
        .next_cursor
        .clone();
    let msgs = collect(f.client.list_refs(req(&cursor)).await.unwrap().into_inner())
        .await
        .unwrap();
    let got: Vec<_> = msgs
        .iter()
        .flat_map(|m| m.references.iter().map(|r| r.name.clone()))
        .collect();
    assert_eq!(
        got,
        [
            b"HEAD".to_vec(),
            b"refs/tags/signed".to_vec(),
            b"refs/heads/main".to_vec()
        ]
    );
    assert!(msgs.last().unwrap().pagination_cursor.is_some());

    // Peeled tags and points-at go through git.
    let msgs = collect(
        f.client
            .list_refs(ListRefsRequest {
                repository: Some(f.repo.clone()),
                patterns: vec![b"refs/tags/".to_vec()],
                peel_tags: true,
                pointing_at_oids: vec![main.as_bytes().to_vec()],
                include_tagger_date: true,
                ..ListRefsRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    let refs: Vec<_> = msgs.into_iter().flat_map(|m| m.references).collect();
    let got: Vec<_> = refs
        .iter()
        .map(|r| String::from_utf8_lossy(&r.name).into_owned())
        .collect();
    assert_eq!(got, ["refs/tags/signed", "refs/tags/v1.1.0"]);
    assert!(refs.iter().all(|r| r.peeled_target == main));
    assert_eq!(refs[0].tagger_date.unwrap().seconds, 1_704_067_200);

    let err = f
        .client
        .list_refs(ListRefsRequest {
            repository: Some(f.repo.clone()),
            ..ListRefsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "patterns must have at least one entry");
    let err = f
        .client
        .list_refs(ListRefsRequest {
            repository: Some(f.repo.clone()),
            patterns: vec![b"refs/".to_vec()],
            exclude_patterns: vec![b"main".to_vec()],
            ..ListRefsRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(
        err.message(),
        r#"exclude pattern must start with "refs/": "main""#
    );
    // The error may arrive as the call's status or in the stream; GitLab sees the same.
    let result = f
        .client
        .list_refs(ListRefsRequest {
            repository: Some(f.repo.clone()),
            patterns: vec![b"refs/".to_vec()],
            pagination_params: Some(PaginationParameter {
                page_token: "refs/heads/nope".into(),
                limit: 1,
            }),
            ..ListRefsRequest::default()
        })
        .await;
    let err = match result {
        Ok(s) => collect(s.into_inner()).await.unwrap_err(),
        Err(e) => e,
    };
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn find_refs_by_oid() {
    let mut f = setup("refs-by-oid").await;
    let main = f.oid("refs/heads/main");
    let refs = f
        .client
        .find_refs_by_oid(FindRefsByOidRequest {
            repository: Some(f.repo.clone()),
            oid: main.clone(),
            sort_field: "refname".into(),
            ..FindRefsByOidRequest::default()
        })
        .await
        .unwrap()
        .into_inner()
        .refs;
    assert_eq!(
        refs,
        ["refs/heads/main", "refs/tags/signed", "refs/tags/v1.1.0"]
    );

    let refs = f
        .client
        .find_refs_by_oid(FindRefsByOidRequest {
            repository: Some(f.repo.clone()),
            oid: main[..10].to_owned(),
            ref_patterns: vec!["refs/heads/".into(), "refs/remotes/".into()],
            sort_field: "refname".into(),
            limit: 1,
        })
        .await
        .unwrap()
        .into_inner()
        .refs;
    assert_eq!(refs, ["refs/heads/main"]);

    let err = f
        .client
        .find_refs_by_oid(FindRefsByOidRequest {
            repository: Some(f.repo.clone()),
            ..FindRefsByOidRequest::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "empty Oid");

    let err = f
        .client
        .find_refs_by_oid(FindRefsByOidRequest {
            repository: Some(f.repo.clone()),
            oid: main,
            sort_field: "no-such-field".into(),
            ..FindRefsByOidRequest::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(err.code(), Code::InvalidArgument | Code::Internal));
}

#[tokio::test]
async fn empty_repository() {
    let server = common::start().await;
    let path = common::hashed_path("empty");
    common::create_repo(&server, &path).await;
    let mut client = RefServiceClient::connect(server.url.clone()).await.unwrap();
    let repo = common::repo(&path);
    let resp = client
        .find_default_branch_name(FindDefaultBranchNameRequest {
            repository: Some(repo.clone()),
            head_only: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert!(resp.name.is_empty());
    let resp = client
        .find_default_branch_name(FindDefaultBranchNameRequest {
            repository: Some(repo.clone()),
            head_only: true,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.name, b"refs/heads/main");
    let msgs = collect(
        client
            .find_local_branches(FindLocalBranchesRequest {
                repository: Some(repo.clone()),
                ..FindLocalBranchesRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    assert!(msgs.is_empty());
    let msgs = collect(
        client
            .list_refs(ListRefsRequest {
                repository: Some(repo.clone()),
                patterns: vec![b"refs/".to_vec()],
                head: true,
                ..ListRefsRequest::default()
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    assert!(msgs.is_empty());
}
