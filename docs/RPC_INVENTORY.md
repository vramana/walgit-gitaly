# Gitaly RPC inventory for GitLab CE/EE 19.6.3

This lists every Gitaly gRPC method that GitLab 19.6.3 (Omnibus) can call, taken from these sources:

- **Rails**: `gitlab-org/gitlab` at tag `v19.6.3-ee`. I scanned all non-spec Ruby under `lib/`, `app/`, `ee/lib/` and `ee/app/` for `GitalyClient.call(storage, :service, :rpc, ...)` and `gitaly_client_call(...)`. That found 116 static call sites. Three more call sites pass the RPC name in a variable; I resolved those by hand (`blob_service.rb:138`, `repository_service.rb:349` and `:382`). There is no `ee/lib/gitlab/gitaly_client/`, and `ee/` has no direct `GitalyClient.call`. EE code reaches Gitaly through the same CE client classes.
- **Workhorse**: `workhorse/` in the same tree (Go, `internal/gitaly/*.go`, `internal/git/ssh.go`).
- **gitlab-shell**: `v14.61.0`, the version in `GITLAB_SHELL_VERSION` (`internal/command/{uploadpack,receivepack,uploadarchive}/gitalycall.go`).
- **Protos**: `proto/gitaly/*.proto` in this repo, at Gitaly v19.6.3. They define 163 RPCs across 20 services. Rails' `Gemfile.lock` pins the `gitaly` gem at 19.5.2.

Columns:
- **Caller**: `rails`, `workhorse` or `shell`.
- **Streaming**: the shape from the proto: `unary`, `server` (server-stream), `client` (client-stream) or `bidi`.
- **Op**: the `op_type` from the proto (ACCESSOR/MUTATOR/MAINTENANCE).
- **Tier**:
  - **T1**: needed to boot, show or create a project, or to clone or push. This includes the push-time access checks and post-receive.
  - **T2**: browsing, merge requests, web edits.
  - **T3**: admin, housekeeping or rare paths (imports, mirrors, object pools, backups, Geo, Praefect).
  - Tiers are judgments made from the Ruby call sites.

Call-site paths: `gc/` = `lib/gitlab/gitaly_client/`, other paths are relative to `lib/gitlab/`.

## Summary

- **Distinct RPCs called: 125** out of 163 in the protos.
  - By caller: Rails calls 113, Workhorse 14, gitlab-shell 3. Some RPCs have more than one caller.
- **By tier: T1 = 33, T2 = 59, T3 = 33.**
- **By streaming shape: unary 62, server-stream 47, bidi 9, client-stream 7.**

| Service | Called / in proto | T1 | T2 | T3 |
|---|---|---|---|---|
| SmartHTTPService | 5 / 5 | 4 | 0 | 1 |
| SSHService | 3 / 3 | 2 | 0 | 1 |
| RepositoryService | 29 / 42 | 5 | 11 | 13 |
| RefService | 16 / 16 | 4 | 11 | 1 |
| CommitService | 22 / 22 | 10 | 12 | 0 |
| BlobService | 7 / 7 | 6 | 1 | 0 |
| DiffService | 8 / 10 | 1 | 7 | 0 |
| OperationService | 16 / 16 | 1 | 14 | 1 |
| ConflictsService | 2 / 2 | 0 | 2 | 0 |
| RemoteService | 3 / 3 | 0 | 0 | 3 |
| ObjectPoolService | 6 / 6 | 0 | 0 | 6 |
| CleanupService | 2 / 2 | 0 | 0 | 2 |
| AnalysisService | 1 / 1 | 0 | 1 | 0 |
| ServerService | 3 / 4 | 0 | 0 | 3 |
| PraefectInfoService | 1 / 6 | 0 | 0 | 1 |
| InternalGitaly | 1 / 5 | 0 | 0 | 1 |
| HookService, BackupService, PartitionService, RefTransaction | 0 / 13 | - | - | - |
| **Total** | **125 / 163** | **33** | **59** | **33** |

### Cross-check against the protos

- Every Gitaly RPC that GitLab calls exists in `proto/gitaly`. Two things need care:
  - **`grpc.health.v1.Health/Check`** (Rails `gc/health_check_service.rb:13`, the `:health_check` stub) is the standard gRPC health service. It is not in `proto/gitaly`. Rails uses it for `/-/readiness` and the Gitaly health checks, so the server **must also register the standard gRPC health service** (T1).
  - **`ScanPoolMetadata`**: `pool_repositories/discovery_service.rb:21` calls `:object_pool_service, :scan_pool_metadata`. The proto (19.6.3, and the 19.5.2 gem) defines that RPC only on **`InternalGitaly`**, not on `ObjectPoolService`. In the Ruby client the call would raise `NoMethodError` before anything goes on the wire. It is used only by the `gitlab:pool_repositories:*` rake tasks. It is listed under InternalGitaly below and is safe to skip.
- Ruby-to-proto name quirks: `:list_commits_by_oid` maps to `ListCommitsByOid`, `:user_ff_branch` to `UserFFBranch`, `:create_repository_from_url` to `CreateRepositoryFromURL`, and `:get_lfs_pointers`/`:list_lfs_pointers`/`:list_all_lfs_pointers` to `*LFSPointers`.

## Inventory by service

### SmartHTTPService (5 of 5 RPCs called; T1 4, T2 0, T3 1)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| InfoRefsReceivePack | workhorse | server | ACCESSOR | T1 | Workhorse `GET /info/refs?service=git-receive-pack` (HTTP push). |
| InfoRefsUploadPack | workhorse | server | ACCESSOR | T1 | Workhorse `GET /info/refs?service=git-upload-pack` (HTTP clone/fetch). |
| PostReceivePack | workhorse | bidi | MUTATOR | T1 | Workhorse `POST /git-receive-pack` (HTTP push). |
| PostUploadPackWithSidechannel | workhorse | unary | ACCESSOR | T1 | Workhorse `POST /git-upload-pack` (HTTP clone/fetch, sidechannel). |
| AdvertiseBundleURI | workhorse | unary | ACCESSOR | T3 | Workhorse upload-pack when `bundle_uri_dedicated_rpc` FF is on and client asks for bundle-uri. |

### SSHService (3 of 3 RPCs called; T1 2, T2 0, T3 1)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| SSHReceivePack | workhorse, shell | bidi | MUTATOR | T1 | gitlab-shell `git push` over SSH (client.ReceivePack); Workhorse `/ssh-receive-pack` route (git.SSHReceivePack). |
| SSHUploadPackWithSidechannel | workhorse, shell | unary | ACCESSOR | T1 | gitlab-shell `git clone/fetch` over SSH (client.UploadPackWithSidechannelWithResult); Workhorse `/ssh-upload-pack` route. |
| SSHUploadArchive | shell | bidi | ACCESSOR | T3 | gitlab-shell `git archive --remote` over SSH. |

### RepositoryService (29 of 42 RPCs called; T1 5, T2 11, T3 13)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| CreateRepository | rails | unary | MUTATOR | T1 | `create_repository` (project/wiki/snippet/design repo creation). Rails site: `gc/repository_service.rb:111` |
| HasLocalBranches | rails | unary | ACCESSOR | T1 | `has_local_branches?` (Repository#has_visible_content?: empty-project view vs files view). Rails site: `gc/repository_service.rb:116` |
| ObjectFormat | rails | unary | ACCESSOR | T1 | `object_format` (Projects::CreateService, project show, ProjectRepository). Rails site: `gc/repository_service.rb:318` |
| RepositoryExists | rails | unary | ACCESSOR | T1 | `exists?` (Repository#exists?: guards almost every repository operation). Rails site: `gc/repository_service.rb:22` |
| RepositoryInfo | rails | unary | ACCESSOR | T1 | `repository_info` (ProjectStatistics repository_size refresh after push). Rails site: `gc/repository_service.rb:58` |
| CreateFork | rails | unary | MUTATOR | T2 | `fork_repository` (Fork project). Rails site: `gc/repository_service.rb:140` |
| FetchSourceBranch | rails | unary | MUTATOR | T2 | `fetch_source_branch` (MR from fork: fetch source into target refs/merge-requests). Rails site: `gc/repository_service.rb:176` |
| FindLicense | rails | unary | ACCESSOR | T2 | `find_license` (license badge on project page; cached, empty result tolerated). Rails site: `gc/repository_service.rb:231` |
| FindMergeBase | rails | unary | ACCESSOR | T2 | `find_merge_base` (MR diff_refs, compare). Rails site: `gc/repository_service.rb:127` |
| GetArchive | workhorse | server | ACCESSOR | T2 | Workhorse `send_git_archive` (Download zip/tar.gz). |
| GetFileAttributes | rails | unary | ACCESSOR | T2 | `get_file_attributes` (gitattributes lookups: linguist-generated, LFS, diff hints). Rails site: `gc/repository_service.rb:312` |
| RemoveRepository | rails | unary | MUTATOR | T2 | `remove` (project/wiki deletion, storage moves). Rails site: `gc/repository_service.rb:275` |
| RepositorySize | rails | unary | ACCESSOR | T2 | `repository_size` (size limits, storage stats). Rails site: `gc/repository_service.rb:51` |
| SearchFilesByContent | rails | server | ACCESSOR | T2 | `search_files_by_content` (basic code search in project). Rails site: `gc/repository_service.rb:255` |
| SearchFilesByName | rails | server | ACCESSOR | T2 | `search_files_by_name`/`search_files_by_regexp` (file finder, CI config includes, search). Rails site: `gc/repository_service.rb:250`, `gc/repository_service.rb:261` |
| WriteRef | rails | unary | MUTATOR | T2 | `write_ref` (change HEAD/default branch, MR refs, fetch_source_branch). Rails site: `gc/repository_service.rb:225` |
| CalculateChecksum | rails | unary | ACCESSOR | T3 | `calculate_checksum` (Geo verification, repository checks). Rails site: `gc/repository_service.rb:236` |
| CreateBundle | rails | server | ACCESSOR | T3 | `create_bundle` (project export, Gitlab::ImportExport repo saver). Rails site: `gc/repository_service.rb:200→349` |
| CreateRepositoryFromBundle | rails | client | MUTATOR | T3 | `create_from_bundle` (project import from export). Rails site: `gc/repository_service.rb:209→382` |
| CreateRepositoryFromURL | rails | unary | MUTATOR | T3 | `import_repository` (Import project by URL, GitHub/Bitbucket importers). Rails site: `gc/repository_service.rb:159` |
| FetchRemote | rails | unary | MUTATOR | T3 | `fetch_remote` (pull mirroring, imports). Rails site: `gc/repository_service.rb:105` |
| Fsck | rails | unary | ACCESSOR | T3 | `fsck` (RepositoryCheck workers). Rails site: `gc/repository_service.rb:190` |
| GetInfoAttributes | rails | server | ACCESSOR | T3 | `info_attributes` (legacy info/attributes; DesignManagement repo). Rails site: `gc/repository_service.rb:71` |
| GetObjectDirectorySize | rails | unary | ACCESSOR | T3 | `get_object_directory_size` (repo size checks / storage moves). Rails site: `gc/repository_service.rb:63` |
| GetRawChanges | rails | server | ACCESSOR | T3 | `raw_changes_between` (Git::WikiPushService). Rails site: `gc/repository_service.rb:245` |
| GetSnapshot | workhorse | server | ACCESSOR | T3 | Workhorse `send_git_snapshot` (Geo / repository snapshot API). |
| OptimizeRepository | rails | unary | MAINTENANCE | T3 | `optimize_repository` (housekeeping after pushes, Projects::HousekeepingService). Rails site: `gc/repository_service.rb:41` |
| PruneUnreachableObjects | rails | unary | MAINTENANCE | T3 | `prune_unreachable_objects` (GitGarbageCollectMethods eager housekeeping). Rails site: `gc/repository_service.rb:46` |
| ReplicateRepository | rails | unary | MUTATOR | T3 | `replicate` (repository storage moves between shards). Rails site: `gc/repository_service.rb:284` |

### RefService (16 of 16 RPCs called; T1 4, T2 11, T3 1)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| FindBranch | rails | unary | ACCESSOR | T1 | `find_branch` (Repository#find_branch: post-receive, protected branch checks, MR source/target). Rails site: `gc/ref_service.rb:88` |
| FindDefaultBranchName | rails | unary | ACCESSOR | T1 | `default_branch_name` (Repository#root_ref: project show, default branch resolution after first push). Rails site: `gc/ref_service.rb:55` |
| ListRefs | rails | server | ACCESSOR | T1 | `list_refs` (branch_names/tag_names caches used across project pages, RefsFinder, post-receive). Rails site: `gc/ref_service.rb:265` |
| RefExists | rails | unary | ACCESSOR | T1 | `ref_exists?` (Repository#branch_exists?/tag_exists?, CI refs, persistent refs). Rails site: `gc/ref_service.rb:76` |
| DeleteRefs | rails | unary | MUTATOR | T2 | `delete_refs` (MR ref cleanup, pipeline/persistent refs, keep-around cleanup). Rails site: `gc/ref_service.rb:167` |
| FindAllBranches | rails | server | ACCESSOR | T2 | `branches`/`merged_branches` (branches page "merged" filter, API). Rails site: `gc/ref_service.rb:33`, `gc/ref_service.rb:49` |
| FindAllTags | rails | server | ACCESSOR | T2 | `tags` (tags page, releases, API). Rails site: `gc/ref_service.rb:70` |
| FindLocalBranches | rails | server | ACCESSOR | T2 | `local_branches` (branches page, BranchesFinder, API). Rails site: `gc/ref_service.rb:62` |
| FindRefsByOID | rails | unary | ACCESSOR | T2 | `find_refs_by_oid` (refs pointing at a commit: commit page / pipelines). Rails site: `gc/ref_service.rb:272` |
| FindTag | rails | unary | ACCESSOR | T2 | `find_tag` (tag page, releases, Go module proxy). Rails site: `gc/ref_service.rb:108` |
| GetTagMessages | rails | server | ACCESSOR | T2 | `get_tag_messages` (annotated tag messages on tags page). Rails site: `gc/ref_service.rb:219` |
| GetTagSignatures | rails | server | ACCESSOR | T2 | `get_tag_signatures` (signed tag badges). Rails site: `gc/ref_service.rb:231` |
| ListBranchNamesContainingCommit | rails | server | ACCESSOR | T2 | `branch_names_contains_sha` (commit page "branches containing"). Rails site: `gc/ref_service.rb:210` |
| ListTagNamesContainingCommit | rails | server | ACCESSOR | T2 | `tag_names_contains_sha` (commit page "tags containing"). Rails site: `gc/ref_service.rb:198` |
| UpdateReferences | rails | client | MUTATOR | T2 | `update_refs` (keep-around refs, MR head refs, pipeline refs, bulk ref updates). Rails site: `gc/ref_service.rb:144` |
| FindAllRemoteBranches | rails | server | ACCESSOR | T3 | `remote_branches` (pull mirroring, RepositoryMirroring, EE mirror comparator). Rails site: `gc/ref_service.rb:39` |

### CommitService (22 of 22 RPCs called; T1 10, T2 12, T3 0)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| CheckObjectsExist | rails | bidi | ACCESSOR | T1 | `object_existence_map` in Checks::ChangedBlobs and FileSizeCheck on push. Rails site: `gc/commit_service.rb:556` |
| CommitIsAncestor | rails | unary | ACCESSOR | T1 | `ancestor?`: post-receive (force-push detection, branch push), MR merge state, event collections. Rails site: `gc/commit_service.rb:58` |
| CountCommits | rails | unary | ACCESSOR | T1 | `commit_count` (ProjectStatistics, push events, project page commit count, compare). Rails site: `gc/commit_service.rb:221` |
| FindCommit | rails | unary | ACCESSOR | T1 | `call_find_commit` (Commit.find / last commit on project show, almost every page, post-receive). Rails site: `gc/commit_service.rb:721` |
| GetTreeEntries | rails | server | ACCESSOR | T1 | `tree_entries` (repository tree browsing; project show file list). Rails site: `gc/commit_service.rb:136` |
| LastCommitForPath | rails | unary | ACCESSOR | T1 | `last_commit_for_path` (tree/blob header last commit, wiki pages). Rails site: `gc/commit_service.rb:263` |
| ListAllCommits | rails | server | ACCESSOR | T1 | `list_new_commits` on quarantined push (Checks::ChangesAccess commit checks). Rails site: `gc/commit_service.rb:387` |
| ListCommits | rails | server | ACCESSOR | T1 | `list_commits` (new-commit detection on push, post-receive, commit lists, pipelines, compare). Rails site: `gc/commit_service.rb:358` |
| ListLastCommitsForTree | rails | server | ACCESSOR | T1 | `list_last_commits_for_tree` (TreeSummary: last-commit column on project/tree page). Rails site: `gc/commit_service.rb:245` |
| TreeEntry | rails | server | ACCESSOR | T1 | `tree_entry` (Blob.find for a path: README, .gitlab-ci.yml, CODEOWNERS, file view). Rails site: `gc/commit_service.rb:98` |
| CommitLanguages | rails | unary | MUTATOR | T2 | `languages` (DetectRepositoryLanguagesWorker, language bar on project page). Rails site: `gc/commit_service.rb:450` |
| CommitStats | rails | unary | ACCESSOR | T2 | `commit_stats` (Gitlab::Git::CommitStats: commit page +/- counts, push event stats). Rails site: `gc/commit_service.rb:513` |
| CommitsByMessage | rails | server | ACCESSOR | T2 | `commits_by_message` (commit search by message in project search). Rails site: `gc/commit_service.rb:444` |
| CountDivergingCommits | rails | unary | ACCESSOR | T2 | `diverging_commit_count` (branches page ahead/behind, fork sync details, changelog). Rails site: `gc/commit_service.rb:231` |
| FilterShasWithSignatures | rails | bidi | ACCESSOR | T2 | `filter_shas_with_signatures` (Commit signatures batch on commit list). Rails site: `gc/commit_service.rb:583` |
| FindCommits | rails | server | ACCESSOR | T2 | `find_commits` (commits list page with path/author filters, Repository#commits). Rails site: `gc/commit_service.rb:537` |
| GetCommitMessages | rails | server | ACCESSOR | T2 | `get_commit_messages` (Commit#get_messages_for, full message batching in MR/commit lists). Rails site: `gc/commit_service.rb:628` |
| GetCommitSignatures | rails | server | ACCESSOR | T2 | `get_commit_signatures` (GPG/SSH/X.509 signature badges). Rails site: `gc/commit_service.rb:591` |
| ListCommitsByOid | rails | server | ACCESSOR | T2 | `list_commits_by_oid` (Commit.batch_by_oid: MR commits, pipelines, notes). Rails site: `gc/commit_service.rb:426` |
| ListCommitsByRefName | rails | server | ACCESSOR | T2 | `list_commits_by_ref_name` (Ci::Pipeline batch ref lookup, MergeBase). Rails site: `gc/commit_service.rb:646` |
| ListFiles | rails | server | ACCESSOR | T2 | `ls_files` (Repository#ls_files: snippets file list, file finder "Go to file"). Rails site: `gc/commit_service.rb:45` |
| RawBlame | rails | server | ACCESSOR | T2 | `raw_blame` (blame view). Rails site: `gc/commit_service.rb:464` |

### BlobService (7 of 7 RPCs called; T1 6, T2 1, T3 0)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| GetBlob | rails, workhorse | server | ACCESSOR | T1 | Rails `get_blob`/`each_blob_chunk` (Blob.raw, wiki/snippet content); Workhorse `send_git_blob` (raw file download `/-/raw/`). Rails site: `gc/blob_service.rb:21`, `gc/blob_service.rb:32` |
| GetBlobs | rails | server | ACCESSOR | T1 | `get_blobs`/`get_blob_types` (Blob.batch: README/file viewer on project show, tree icons via blob types). Rails site: `gc/blob_service.rb:118`, `gc/blob_service.rb:95` |
| ListAllBlobs | rails | server | ACCESSOR | T1 | `list_all_blobs` in Gitlab::Checks::ChangedBlobs (push-time file-size / blob checks under quarantine). Rails site: `gc/blob_service.rb:182` |
| ListAllLFSPointers | rails | server | ACCESSOR | T1 | `get_new_lfs_pointers` when push is quarantined (GIT_OBJECT_DIRECTORY_RELATIVE set): Checks::LfsIntegrity on push. Rails site: `gc/blob_service.rb:138 (dynamic)` |
| ListBlobs | rails, workhorse | server | ACCESSOR | T1 | Rails `list_blobs` (ChangedBlobs on push); Workhorse `send_list_blobs` (`git-list-blobs:` send-data). Rails site: `gc/blob_service.rb:65` |
| ListLFSPointers | rails | server | ACCESSOR | T1 | `get_new_lfs_pointers` (non-quarantine LfsIntegrity push check), `get_all_lfs_pointers` (orphan LFS cleanup, LfsChanges). Rails site: `gc/blob_service.rb:154`, `gc/blob_service.rb:138 (dynamic)` |
| GetLFSPointers | rails | server | ACCESSOR | T2 | `batch_lfs_pointers` (LfsPointersFinder, BatchLfsOidLoader: LFS badge in file view). Rails site: `gc/blob_service.rb:77` |

### DiffService (8 of 10 RPCs called; T1 1, T2 7, T3 0)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| FindChangedPaths | rails, workhorse | server | ACCESSOR | T1 | Rails `find_changed_paths` (Checks::DiffCheck on push for LFS locks/path rules, ChangedBlobs, Compare, MR); Workhorse `send_changed_paths`. Rails site: `gc/commit_service.rb:312` |
| CommitDelta | rails | server | ACCESSOR | T2 | `commit_deltas` (Commit#deltas: changed-file list without patches). Rails site: `gc/commit_service.rb:78` |
| CommitDiff | rails | server | ACCESSOR | T2 | `call_commit_diff` (commit/compare/MR diffs, DiffCollection). Rails site: `gc/commit_service.rb:684` |
| DiffBlobs | rails | server | ACCESSOR | T2 | `diff_blobs` / `diff_blobs_with_raw_info` (BlobPairsDiffs; EE secret push protection payloads). Rails site: `gc/diff_service.rb:45`, `gc/diff_service.rb:73` |
| DiffStats | rails | server | ACCESSOR | T2 | `diff_stats` (MR/compare diff stats, commit +/- counts). Rails site: `gc/commit_service.rb:276` |
| GetPatchID | rails | unary | ACCESSOR | T2 | `get_patch_id` (MergeRequestDiff/MergeRequest: detect unchanged rebases to keep approvals). Rails site: `gc/commit_service.rb:662` |
| RawDiff | workhorse | server | ACCESSOR | T2 | Workhorse `send_git_diff` (`.diff` download of commit/MR). |
| RawPatch | workhorse | server | ACCESSOR | T2 | Workhorse `send_git_patch` (`.patch` download of commit/MR). |

### OperationService (16 of 16 RPCs called; T1 1, T2 14, T3 1)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| UserCommitFiles | rails | client | MUTATOR | T1 | `user_commit_files` (project creation "Initialize with README", web editor/Web IDE commits, Files API, templates). Rails site: `gc/operation_service.rb:595` |
| UserApplyPatch | rails | client | MUTATOR | T2 | `user_commit_patches` (Commits API / MR from patch files). Rails site: `gc/operation_service.rb:658` |
| UserCherryPick | rails | unary | MUTATOR | T2 | `user_cherry_pick` (Cherry-pick button on commit/MR). Rails site: `gc/operation_service.rb:304` |
| UserCreateBranch | rails | unary | MUTATOR | T2 | `user_create_branch` (new branch UI/API, branch from issue). Rails site: `gc/operation_service.rb:85` |
| UserCreateTag | rails | unary | MUTATOR | T2 | `add_tag` (new tag UI/API, releases). Rails site: `gc/operation_service.rb:46` |
| UserDeleteBranch | rails | unary | MUTATOR | T2 | `user_delete_branch` (delete branch UI/API, delete source branch after merge). Rails site: `gc/operation_service.rb:134` |
| UserDeleteTag | rails | unary | MUTATOR | T2 | `rm_tag` (delete tag UI/API). Rails site: `gc/operation_service.rb:29` |
| UserFFBranch | rails | unary | MUTATOR | T2 | `user_ff_branch` (MR merge with fast-forward merge method). Rails site: `gc/operation_service.rb:249` |
| UserMergeBranch | rails | bidi | MUTATOR | T2 | `user_merge_branch` (MR merge commit; bidi two-phase apply). Rails site: `gc/operation_service.rb:181` |
| UserMergeToRef | rails | unary | MUTATOR | T2 | `user_merge_to_ref` (MR mergeability check, refs/merge-requests/N/merge for pipelines). Rails site: `gc/operation_service.rb:164` |
| UserRebaseConfirmable | rails | bidi | MUTATOR | T2 | `rebase` (MR Rebase button; bidi two-phase). Rails site: `gc/operation_service.rb:402` |
| UserRebaseToRef | rails | unary | MUTATOR | T2 | `user_rebase_to_ref` (MR merge train / rebase-before-merge to a ref). Rails site: `gc/operation_service.rb:470` |
| UserRevert | rails | unary | MUTATOR | T2 | `user_revert` (Revert button on commit/MR). Rails site: `gc/operation_service.rb:353` |
| UserSquash | rails | unary | MUTATOR | T2 | `user_squash` (MR squash-on-merge). Rails site: `gc/operation_service.rb:488` |
| UserUpdateBranch | rails | unary | MUTATOR | T2 | `user_update_branch` (update branch ref with hooks: API, mirror updates). Rails site: `gc/operation_service.rb:118` |
| UserUpdateSubmodule | rails | unary | MUTATOR | T3 | `user_update_submodule` (Submodules API). Rails site: `gc/operation_service.rb:522` |

### ConflictsService (2 of 2 RPCs called; T1 0, T2 2, T3 0)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| ListConflictFiles | rails | server | ACCESSOR | T2 | `list_conflict_files` (MR conflict resolution UI, can_be_resolved_in_ui?). Rails site: `gc/conflicts_service.rb:30` |
| ResolveConflicts | rails | client | MUTATOR | T2 | `resolve_conflicts` (MR resolve conflicts in UI). Rails site: `gc/conflicts_service.rb:60` |

### RemoteService (3 of 3 RPCs called; T1 0, T2 0, T3 3)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| FindRemoteRepository | rails | unary | ACCESSOR | T3 | `exists?` on a URL (import URL validation / mirrors). Rails site: `gc/remote_service.rb:20` |
| FindRemoteRootRef | rails | unary | ACCESSOR | T3 | `find_remote_root_ref` (pull mirror / import default branch detection). Rails site: `gc/remote_service.rb:41` |
| UpdateRemoteMirror | rails | client | ACCESSOR | T3 | `update_remote_mirror` (push mirroring). Rails site: `gc/remote_service.rb:80` |

### ObjectPoolService (6 of 6 RPCs called; T1 0, T2 0, T3 6)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| CreateObjectPool | rails | unary | MUTATOR | T3 | Gitlab::Git::ObjectPool#create (fork networks of public projects; ObjectPool::CreateWorker). Rails site: `gc/object_pool_service.rb:21` |
| DeleteObjectPool | rails | unary | MUTATOR | T3 | ObjectPool#delete (ObjectPool::DestroyWorker). Rails site: `gc/object_pool_service.rb:29` |
| DisconnectGitAlternates | rails | unary | MUTATOR | T3 | `disconnect_alternates` (unlink fork from pool, project moves). Rails site: `gc/repository_service.rb:269` |
| FetchIntoObjectPool | rails | unary | MUTATOR | T3 | ObjectPool#fetch (ObjectPool::ScheduleJoinWorker / pool refresh). Rails site: `gc/object_pool_service.rb:52` |
| GetObjectPool | rails | unary | ACCESSOR | T3 | `object_pool` (Repository#object_pool, pool membership checks). Rails site: `gc/repository_service.rb:299` |
| LinkRepositoryToObjectPool | rails | unary | MUTATOR | T3 | ObjectPool#link (ObjectPool::JoinWorker after fork). Rails site: `gc/object_pool_service.rb:40` |

### CleanupService (2 of 2 RPCs called; T1 0, T2 0, T3 2)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| ApplyBfgObjectMapStream | rails | bidi | MUTATOR | T3 | Projects::CleanupService (repository cleanup via BFG object map upload). Rails site: `gc/cleanup_service.rb:21` |
| RewriteHistory | rails | client |  | T3 | Repositories::RewriteHistoryService (remove blobs / redact text). Rails site: `gc/cleanup_service.rb:45` |

### AnalysisService (1 of 1 RPCs called; T1 0, T2 1, T3 0)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| CheckBlobsGenerated | rails | bidi | ACCESSOR | T2 | `check_blobs_generated` (Repository#detect_generated_files): flag generated files in MR diffs. Rails site: `gc/analysis_service.rb:47` |

### ServerService (3 of 4 RPCs called; T1 0, T2 0, T3 3)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| DiskStatistics | rails | unary |  | T3 | Gitaly::Server#disk_* (Admin > Gitaly servers page). Rails site: `gc/server_service.rb:18` |
| ServerInfo | rails | unary |  | T3 | Gitaly::Server info/version (Admin > Gitaly servers, gitlab:gitaly:check, storage filesystem ids). Rails site: `gc/server_service.rb:14` |
| ServerSignature | rails | unary |  | T3 | Gitaly::Server#server_signature (public key used to verify web-commit signatures). Rails site: `gc/server_service.rb:22` |

### PraefectInfoService (1 of 6 RPCs called; T1 0, T2 0, T3 1)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| RepositoryReplicas | rails | unary |  | T3 | `replicas` (Praefect replica checksums; only meaningful behind Praefect). Rails site: `gc/praefect_info_service.rb:19` |

### InternalGitaly (1 of 5 RPCs called; T1 0, T2 0, T3 1)

| RPC | Caller | Streaming | Op | Tier | Key call sites / notes |
|---|---|---|---|---|---|
| ScanPoolMetadata | rails | server | ACCESSOR | T3 | Gitlab::PoolRepositories::DiscoveryService (rake gitlab:pool_repositories:*). GitLab calls it on the `:object_pool_service` stub, but the proto defines it in InternalGitaly, so the call fails in the Ruby client before reaching the server (see note below). Rails site: `pool_repositories/discovery_service.rb:21` |

## Proto RPCs that GitLab never calls directly (38)

| Service | RPCs | Who uses them instead |
|---|---|---|
| HookService (7) | PreReceiveHook, PostReceiveHook, UpdateHook, ReferenceTransactionHook, PackObjectsHookWithSidechannel, ReceiveReportHook, SignalPostReceiveReady | Gitaly's own `gitaly-hooks` binary calls these back into Gitaly while git runs. A server that runs hooks in-process does not need them, but it still has to call the GitLab internal API (`/api/v4/internal/allowed`, `/pre_receive`, `/post_receive`) the way Gitaly's hooks do. |
| RefTransaction (2) | VoteTransaction, StopTransaction | Praefect and Gitaly only. |
| PraefectInfoService (5) | Dataloss, GetRepositoryMetadata, MarkUnverified, SetAuthoritativeStorage, SetReplicationFactor | `praefect` CLI only. |
| InternalGitaly (4) | WalkRepos, StorePoolMetadata, ListPoolMetadata, ListPoolUpstreams | Gitaly and Praefect internals. |
| PartitionService (2) | BackupPartition, ListPartitions | Gitaly-internal or WAL tooling. |
| BackupService (2) | WriteBackupID, ReadLatestBackupID | Not called by Rails or the `gitaly-backup` CLI. |
| DiffService (2) | RangeDiff, RawRangeDiff | Not used by GitLab 19.6.3. |
| ServerService (1) | ReadinessCheck | Not used by GitLab 19.6.3. Rails uses grpc.health instead. |
| RepositoryService (13) | BackupCustomHooks, BackupRepository, CreateBundleFromRefList, CreateRepositoryFromSnapshot, FastExport, FetchBundle, GenerateBundleURI, GetConfig, GetCustomHooks, ObjectsSize, RestoreCustomHooks, RestoreRepository, SetCustomHooks | See the note below on `gitaly-backup`. `CreateRepositoryFromSnapshot` is Praefect/Gitaly replication. `GenerateBundleURI`, `FastExport` and `ObjectsSize` are unused here. |

### Indirect callers: `gitaly-backup` (shipped with Gitaly, run by `gitlab-backup` / `lib/backup/gitaly_backup.rb`)

The binary belongs to Gitaly, not GitLab. If `gitlab-backup create/restore` has to work against this server, these RPCs are needed as well (all T3). I took them from Gitaly v19.6.3 `internal/backup/`:

- **Bundle mode**:
  - RepositoryService: CreateBundle, CreateBundleFromRefList, FetchBundle, CreateRepository, RemoveRepository, RepositoryExists, ObjectFormat, GetCustomHooks, SetCustomHooks, CalculateChecksum, WriteRef
  - RefService: ListRefs, FindDefaultBranchName, UpdateReferences
- **Server-side mode** (`-server-side`): RepositoryService.BackupRepository and RestoreRepository.

## Notes for implementers

- **Minimum to boot, create a project and clone/push (T1)**: grpc.health `Check`, the five SmartHTTP and SSH pack RPCs, and the T1 rows above. Push-time checks (`/internal/allowed`) depend on these:
  - ListCommits and ListAllCommits
  - ListBlobs, ListAllBlobs and CheckObjectsExist
  - ListLFSPointers and ListAllLFSPointers
  - FindChangedPaths

  Post-receive and the project page then depend on FindCommit, ListRefs, RefExists, FindBranch, FindDefaultBranchName, HasLocalBranches, GetTreeEntries, ListLastCommitsForTree, TreeEntry and GetBlobs.
- **Quarantine**: the `All*` variants (ListAllCommits, ListAllBlobs, ListAllLFSPointers) are sent during pre-receive. The `Repository` message carries `git_object_directory`/`git_alternate_object_directories`, and the RPCs must enumerate only the quarantined objects.
- **Sidechannel**: PostUploadPackWithSidechannel and SSHUploadPackWithSidechannel move pack data over Gitaly's sidechannel protocol (a yamux-multiplexed backchannel on the same connection) rather than gRPC messages. Workhorse and gitlab-shell dial with `gitalyclient.DialSidechannel`.
- **Two-phase bidi RPCs**: UserMergeBranch and UserRebaseConfirmable send `apply=true` as a second message after the client has seen the computed commit.
