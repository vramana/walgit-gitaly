//! `git receive-pack` re-implemented on walgit's write path, shared by `PostReceivePack` (HTTP,
//! stateless) and `SSHReceivePack` (SSH, full duplex).
//!
//! The steps and the strings the client sees follow `builtin/receive-pack.c`:
//!
//! 1. read the commands (`<old> <new> <ref>`, capabilities on the first) and push options;
//! 2. unless every command is a deletion, index the pack into a quarantine
//!    ([`write::Scratch`], alternates → the synced cache) with `git index-pack --fix-thin
//!    --strict`; failure → `unpack <reason>` and `ng <ref> unpacker error`;
//! 3. connectivity: `git rev-list --objects --not --all` over cache + quarantine
//!    (`missing necessary objects`), then hidden refs (`deny updating a hidden ref`);
//! 4. GitLab's pre-receive (`/allowed`, `/pre_receive`) with the quarantine registered so its
//!    callbacks can read the new objects (`pre-receive hook declined`);
//! 5. publish the pack and all ref updates through the WAL — one manifest CAS — honouring
//!    `atomic` (`failed to update ref`, `atomic push failure`, `atomic transaction failed`);
//! 6. report-status (v1/v2, side-band framed when negotiated) — only after the CAS;
//! 7. GitLab's post-receive, whose messages go to the client on side-band 2, then the final
//!    flush.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tonic::Status;
use walgit_git::pkt::{self, PktLine};
use walgit_proto::v1::{RefTransaction, RefUpdate};

use crate::git::{self, GitDir};
use crate::gitlab::{Change, HookContext, HookError, PostReceiveMessage};
use crate::pack_upload::{self, RECEIVE_PACK_HIDDEN_REFS};
use crate::state::{AppState, OpenRepo};
use crate::write::Scratch;

/// Bytes for the client: what `git receive-pack` writes to stdout and stderr.
#[derive(Debug)]
pub enum Out {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// Where the output goes; a closed receiver (client gone) is ignored.
#[derive(Clone)]
pub struct Sink(pub mpsc::Sender<Out>);

impl Sink {
    async fn stdout(&self, data: Vec<u8>) {
        let _ = self.0.send(Out::Stdout(data)).await;
    }
    async fn stderr(&self, data: Vec<u8>) {
        let _ = self.0.send(Out::Stderr(data)).await;
    }
}

/// A failure git itself would die on (exit 128): no report-status is written.
#[derive(Debug)]
pub struct Fatal(pub String);

/// The ref advertisement (`git receive-pack --advertise-refs`). With `stateless` it is the
/// HTTP `info/refs` body after the service header; without, the first bytes of an SSH session.
pub async fn advertise(
    dir: &GitDir,
    config: &[OsString],
    git_protocol: &str,
    stateless: bool,
) -> Result<Vec<u8>, Status> {
    let mut args: Vec<OsString> = vec!["receive-pack".into()];
    if stateless {
        args.push("--stateless-rpc".into());
    }
    args.push("--advertise-refs".into());
    args.push(dir.path.clone().into());
    let mut all = pack_upload::receive_pack_defaults();
    all.extend(config.iter().cloned());
    let mut cmd = pack_upload::command(dir, &all, git_protocol, &args);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = cmd
        .output()
        .await
        .map_err(|e| Status::internal(format!("cmd: {e}")))?;
    if !out.status.success() {
        return Err(Status::internal(format!(
            "wait: {}: {}",
            pack_upload::exit_text(&out.status),
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    Ok(out.stdout)
}

#[derive(Debug, Default, Clone)]
#[allow(clippy::struct_excessive_bools)]
struct Caps {
    report_status: bool,
    report_status_v2: bool,
    side_band_64k: bool,
    quiet: bool,
    atomic: bool,
    push_options: bool,
    agent: String,
}

#[derive(Debug, Clone)]
struct Command {
    old: String,
    new: String,
    name: String,
    error: Option<String>,
}

impl Command {
    fn is_delete(&self) -> bool {
        is_zero(&self.new)
    }
}

fn is_zero(oid: &str) -> bool {
    !oid.is_empty() && oid.bytes().all(|b| b == b'0')
}

fn is_oid(s: &str) -> bool {
    (s.len() == 40 || s.len() == 64) && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn chomp(b: &[u8]) -> &[u8] {
    b.strip_suffix(b"\n").unwrap_or(b)
}

/// Commands, capabilities and push options (`read_head_info` + `read_push_options`).
async fn read_request<R: AsyncRead + Unpin>(
    r: &mut R,
) -> Result<(Vec<Command>, Caps, Vec<String>), Fatal> {
    let protocol = |e: walgit_git::GitError| Fatal(format!("protocol error: {e}"));
    let mut commands = Vec::new();
    let mut caps = Caps::default();
    let mut first = true;
    loop {
        let line = match pkt::read_pkt_line(r).await.map_err(protocol)? {
            None | Some(PktLine::Flush) => break,
            Some(PktLine::Delim | PktLine::ResponseEnd) => {
                return Err(Fatal("protocol error: unexpected special packet".into()));
            }
            Some(PktLine::Data(b)) => b,
        };
        let line = chomp(&line);
        // Shallow clients announce their shallow boundary first; it only matters for
        // connectivity of what the client has, which is never assumed here.
        if line.starts_with(b"shallow ") {
            continue;
        }
        let (cmd, cap_bytes) = match line.iter().position(|&b| b == 0) {
            Some(i) => (&line[..i], Some(&line[i + 1..])),
            None => (line, None),
        };
        if first && let Some(cap_bytes) = cap_bytes {
            for tok in String::from_utf8_lossy(cap_bytes).split(' ') {
                match tok {
                    "report-status" => caps.report_status = true,
                    "report-status-v2" => caps.report_status_v2 = true,
                    "side-band-64k" => caps.side_band_64k = true,
                    "quiet" => caps.quiet = true,
                    "atomic" => caps.atomic = true,
                    "push-options" => caps.push_options = true,
                    t => {
                        if let Some(agent) = t.strip_prefix("agent=") {
                            caps.agent = agent.to_owned();
                        }
                    }
                }
            }
        }
        first = false;
        let text = String::from_utf8_lossy(cmd).into_owned();
        let mut parts = text.splitn(3, ' ');
        let (Some(old), Some(new), Some(name)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(Fatal(format!(
                "protocol error: expected old/new/ref, got '{text}'"
            )));
        };
        if !is_oid(old) || !is_oid(new) || old.len() != new.len() {
            return Err(Fatal(format!(
                "protocol error: expected old/new/ref, got '{text}'"
            )));
        }
        commands.push(Command {
            old: old.to_ascii_lowercase(),
            new: new.to_ascii_lowercase(),
            name: name.to_owned(),
            error: None,
        });
    }
    let mut push_options = Vec::new();
    if caps.push_options && !commands.is_empty() {
        loop {
            match pkt::read_pkt_line(r).await.map_err(protocol)? {
                None | Some(PktLine::Flush) => break,
                Some(PktLine::Data(b)) => {
                    push_options.push(String::from_utf8_lossy(chomp(&b)).into_owned());
                }
                Some(_) => {}
            }
        }
    }
    Ok((commands, caps, push_options))
}

/// `-c receive.maxInputSize=<n>` from the request (GitLab's push size limit).
fn max_input_size(config: &[String]) -> Option<u64> {
    config
        .iter()
        .filter_map(|o| o.split_once('='))
        .filter(|(k, _)| k.eq_ignore_ascii_case("receive.maxInputSize"))
        .filter_map(|(_, v)| v.trim().parse::<u64>().ok())
        .next_back()
        .filter(|&n| n > 0)
}

/// Run one receive-pack session over `input`. Returns `Err` only where git would die without a
/// report (malformed request); every per-ref outcome is reported in-band.
pub async fn receive<R>(
    state: &Arc<AppState>,
    open: &OpenRepo,
    mut ctx: HookContext,
    config: &[String],
    mut input: R,
    sink: &Sink,
) -> Result<(), Fatal>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let (mut commands, caps, push_options) = read_request(&mut input).await?;
    if commands.is_empty() {
        return Ok(());
    }
    ctx.push_options = push_options.clone();

    for cmd in &mut commands {
        if !cmd.name.starts_with("refs/")
            || !check_ref_format(&cmd.name)
            || walgit_git::validate_ref_name(&cmd.name).is_err()
        {
            remote_message(
                sink,
                &caps,
                &format!(
                    "error: refusing to update funny ref '{}' remotely\n",
                    cmd.name
                ),
            )
            .await;
            cmd.error = Some("funny refname".into());
        }
    }

    let delete_only = commands.iter().all(Command::is_delete);
    let max_input = max_input_size(config);
    let phase = {
        let sink = sink.clone();
        let mut commands = commands.clone();
        let caps = caps.clone();
        open.read(move |dir| async move {
            let mut scratch = None;
            let mut pack = None;
            let mut unpack_error = None;
            if !delete_only {
                let s = Scratch::new(&dir).await?;
                match index_pack(&s, input, max_input).await? {
                    Ok(p) => pack = p,
                    Err((reason, stderr)) => {
                        if !stderr.is_empty() {
                            remote_message(&sink, &caps, &stderr).await;
                        }
                        unpack_error = Some(reason);
                    }
                }
                scratch = Some(s);
            }
            if unpack_error.is_none() {
                let quarantined = GitDir {
                    path: dir.path.clone(),
                    object_dir: scratch.as_ref().map(Scratch::object_dir),
                    exec: dir.exec.clone(),
                    live_packs: dir.live_packs.clone(),
                };
                connectivity(&quarantined, &mut commands).await?;
            }
            Ok((scratch, pack, unpack_error, commands))
        })
        .await
    };
    let (scratch, pack, unpack_error, checked) = match phase {
        Ok(v) => v,
        Err(status) => {
            tracing::warn!(error = %status.message(), "receive-pack: preparing the push failed");
            remote_message(sink, &caps, &format!("error: {}\n", status.message())).await;
            let mut commands = commands;
            for cmd in &mut commands {
                cmd.error.get_or_insert_with(|| "unpacker error".into());
            }
            report(sink, &caps, Some("unpack-objects abnormal exit"), &commands).await;
            finish(sink, &caps).await;
            return Ok(());
        }
    };
    let mut commands = checked;

    if let Some(reason) = &unpack_error {
        for cmd in &mut commands {
            cmd.error = Some("unpacker error".into());
        }
        report(sink, &caps, Some(reason), &commands).await;
        finish(sink, &caps).await;
        return Ok(());
    }

    for cmd in &mut commands {
        if cmd.error.is_none()
            && RECEIVE_PACK_HIDDEN_REFS
                .iter()
                .any(|p| cmd.name.starts_with(p))
        {
            cmd.error = Some(if cmd.is_delete() {
                "deny deleting a hidden ref".into()
            } else {
                "deny updating a hidden ref".into()
            });
        }
    }

    let changes = changes_of(&commands);
    if !changes.is_empty() {
        let quarantine = scratch
            .as_ref()
            .map(|s| state.register_quarantine(s.object_dir()));
        let verdict = state
            .hooks
            .pre_receive(
                &ctx,
                &changes,
                quarantine.as_ref().map(|q| q.token.as_str()),
            )
            .await;
        drop(quarantine);
        if let Err(e) = verdict {
            let message = match e {
                HookError::Rejected(m) => format!("GitLab: {m}"),
                HookError::Failed(s) => s.message().to_owned(),
            };
            remote_message(sink, &caps, &format!("{}\n", message.trim_end())).await;
            for cmd in &mut commands {
                cmd.error
                    .get_or_insert_with(|| "pre-receive hook declined".into());
            }
        }
    }

    if commands.iter().any(|c| c.error.is_none()) {
        publish(open, &ctx, &caps, &push_options, pack, &mut commands, sink).await;
    }
    drop(scratch);

    report(sink, &caps, None, &commands).await;

    let done = changes_of(&commands);
    if !done.is_empty() {
        let messages = state.hooks.post_receive(&ctx, &done).await;
        let text = format_messages(&messages);
        if !text.is_empty() {
            remote_message(sink, &caps, &text).await;
        }
    }
    finish(sink, &caps).await;
    Ok(())
}

fn changes_of(commands: &[Command]) -> Vec<Change> {
    commands
        .iter()
        .filter(|c| c.error.is_none())
        .map(|c| Change {
            old: c.old.clone(),
            new: c.new.clone(),
            reference: c.name.clone(),
        })
        .collect()
}

/// `check_refname_format` (git-check-ref-format(1) rules) for a full `refs/...` name.
fn check_ref_format(name: &str) -> bool {
    if name.is_empty()
        || name == "@"
        || name.starts_with('/')
        || name.ends_with('/')
        || name.ends_with('.')
        || name.contains("..")
        || name.contains("//")
        || name.contains("@{")
    {
        return false;
    }
    if name
        .bytes()
        .any(|b| b < 0x20 || b == 0x7f || b" ~^:?*[\\".contains(&b))
    {
        return false;
    }
    name.split('/')
        .all(|c| !c.is_empty() && !c.starts_with('.') && !c.ends_with(".lock"))
}

/// A message for the user (`remote: ...`): side-band 2, or stderr without side-band.
async fn remote_message(sink: &Sink, caps: &Caps, text: &str) {
    if text.is_empty() {
        return;
    }
    if caps.side_band_64k {
        sink.stdout(pack_upload::sideband(2, text.as_bytes())).await;
    } else {
        sink.stderr(text.as_bytes().to_vec()).await;
    }
}

/// The final flush that ends a side-band session.
async fn finish(sink: &Sink, caps: &Caps) {
    if caps.side_band_64k {
        sink.stdout(b"0000".to_vec()).await;
    }
}

/// `report()` / `report_v2()`: `unpack <status>`, `ok <ref>` / `ng <ref> <reason>`, flush.
async fn report(sink: &Sink, caps: &Caps, unpack_error: Option<&str>, commands: &[Command]) {
    if !(caps.report_status || caps.report_status_v2) {
        return;
    }
    let mut buf = Vec::new();
    pkt::encode_data(
        &mut buf,
        format!("unpack {}\n", unpack_error.unwrap_or("ok")).as_bytes(),
    );
    for cmd in commands {
        let line = match &cmd.error {
            None => format!("ok {}\n", cmd.name),
            Some(reason) => format!("ng {} {reason}\n", cmd.name),
        };
        pkt::encode_data(&mut buf, line.as_bytes());
    }
    pkt::encode_flush(&mut buf);
    if caps.side_band_64k {
        sink.stdout(pack_upload::sideband(1, &buf)).await;
    } else {
        sink.stdout(buf).await;
    }
}

/// Gitaly's `printMessages` for post-receive messages.
pub fn format_messages(messages: &[PostReceiveMessage]) -> String {
    const WIDTH: usize = 80 - "remote: ".len();
    const TEXT_WIDTH: usize = WIDTH - 4;
    let center = |line: &str| {
        let line = line.trim();
        let pad = WIDTH.saturating_sub(line.len()) / 2;
        format!("{}{line}", " ".repeat(pad))
    };
    let mut out = String::new();
    for m in messages {
        out.push('\n');
        match m.kind.as_str() {
            "alert" => {
                out.push_str(&"=".repeat(WIDTH));
                out.push_str("\n\n");
                let mut line = String::new();
                for word in m.message.split_whitespace() {
                    if line.len() + 1 + word.len() > TEXT_WIDTH {
                        out.push_str(&center(&line));
                        out.push('\n');
                        line.clear();
                    }
                    line.push_str(word);
                    line.push(' ');
                }
                out.push_str(&center(&line));
                out.push_str("\n\n");
                out.push_str(&"=".repeat(WIDTH));
            }
            _ => out.push_str(&m.message),
        }
        out.push_str("\n\n");
    }
    out
}

type IndexResult = Result<Option<PathBuf>, (String, String)>;

/// Index the pushed pack into the quarantine. `Ok(Err((reason, stderr)))` is an unpack failure
/// to report; `Ok(Ok(None))` an empty pack.
async fn index_pack<R>(
    scratch: &Scratch,
    mut input: R,
    max_input: Option<u64>,
) -> Result<IndexResult, Status>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    let mut args: Vec<OsString> = vec![
        "index-pack".into(),
        "--stdin".into(),
        "--fix-thin".into(),
        "--strict=badtimezone=ignore,missingspacebeforedate=ignore,zeropaddedfilemode=ignore"
            .into(),
    ];
    if let Some(max) = max_input {
        args.push(format!("--max-input-size={max}").into());
    }
    let mut cmd = git::command(scratch.git(), args);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("spawning index-pack: {e}")))?;
    let Some(mut stdin) = child.stdin.take() else {
        return Err(Status::internal("index-pack: missing stdin"));
    };
    // index-pack stops at the pack trailer; over SSH the client then waits for the report, so
    // the copier is aborted rather than awaited.
    let copier = tokio::spawn(async move {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = match input.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            if stdin.write_all(&buf[..n]).await.is_err() {
                break;
            }
        }
    });
    let out = child
        .wait_with_output()
        .await
        .map_err(|e| Status::internal(format!("waiting for index-pack: {e}")))?;
    copier.abort();
    if !out.status.success() {
        return Ok(Err((
            "index-pack abnormal exit".into(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let Some(hash) = stdout.lines().find_map(|l| {
        l.strip_prefix("pack\t")
            .or_else(|| l.strip_prefix("keep\t"))
    }) else {
        return Ok(Err(("index-pack abnormal exit".into(), String::new())));
    };
    let pack = scratch
        .path()
        .join("objects/pack")
        .join(format!("pack-{}.pack", hash.trim()));
    let idx = pack.with_extension("idx");
    if object_count(&idx).await? == 0 {
        return Ok(Ok(None));
    }
    Ok(Ok(Some(pack)))
}

/// Object count of a v2 pack index (the last fan-out entry).
async fn object_count(idx: &std::path::Path) -> Result<u32, Status> {
    let mut f = tokio::fs::File::open(idx)
        .await
        .map_err(|e| Status::internal(format!("opening pack index: {e}")))?;
    let mut header = vec![0u8; 8 + 256 * 4];
    f.read_exact(&mut header)
        .await
        .map_err(|e| Status::internal(format!("reading pack index: {e}")))?;
    if header[..4] != [0xff, 0x74, 0x4f, 0x63] {
        return Err(Status::internal("unsupported pack index version"));
    }
    let last = &header[8 + 255 * 4..8 + 256 * 4];
    Ok(u32::from_be_bytes([last[0], last[1], last[2], last[3]]))
}

/// `check_connected`: every new tip and everything it references must exist, stopping at
/// what existing refs already reach. On failure each command is checked on its own.
async fn connectivity(dir: &GitDir, commands: &mut [Command]) -> Result<(), Status> {
    let tips: Vec<String> = commands
        .iter()
        .filter(|c| c.error.is_none() && !c.is_delete())
        .map(|c| c.new.clone())
        .collect();
    if tips.is_empty() || rev_list_connected(dir, &tips).await? {
        return Ok(());
    }
    for cmd in commands.iter_mut() {
        if cmd.error.is_some() || cmd.is_delete() {
            continue;
        }
        if !rev_list_connected(dir, std::slice::from_ref(&cmd.new)).await? {
            cmd.error = Some("missing necessary objects".into());
        }
    }
    Ok(())
}

async fn rev_list_connected(dir: &GitDir, tips: &[String]) -> Result<bool, Status> {
    let mut input = tips.join("\n");
    input.push('\n');
    let out = git::run_raw(
        dir,
        [
            "rev-list",
            "--objects",
            "--stdin",
            "--not",
            "--all",
            "--quiet",
        ],
        Some(input.as_bytes()),
    )
    .await?;
    Ok(out.success())
}

/// Install the quarantined pack in the cache and publish every surviving command in one WAL
/// entry. Per-ref outcomes are written back into `commands`.
async fn publish(
    open: &OpenRepo,
    ctx: &HookContext,
    caps: &Caps,
    push_options: &[String],
    pack: Option<PathBuf>,
    commands: &mut [Command],
    sink: &Sink,
) {
    let fail_all = |commands: &mut [Command], reason: &str| {
        for cmd in commands.iter_mut() {
            cmd.error.get_or_insert_with(|| reason.to_owned());
        }
    };
    let ingested = match pack {
        Some(path) => {
            let file = match tokio::fs::File::open(&path).await {
                Ok(f) => f,
                Err(e) => {
                    remote_message(sink, caps, &format!("error: {e}\n")).await;
                    fail_all(commands, "unable to migrate objects to permanent storage");
                    return;
                }
            };
            match open
                .handle
                .local()
                .ingest_pack(
                    file,
                    walgit_git::IngestOptions {
                        fsck: false,
                        max_bytes: None,
                        thin: false,
                    },
                )
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    tracing::error!(error = %e, "receive-pack: installing the pack failed");
                    remote_message(sink, caps, &format!("error: {e}\n")).await;
                    fail_all(commands, "unable to migrate objects to permanent storage");
                    return;
                }
            }
        }
        None => None,
    };

    // A pack no ref update commits must not stay in the cache (see `write::PackClaim`).
    let _claim = ingested
        .as_ref()
        .map(|p| crate::write::PackClaim::new(open, p));
    let mut meta = HashMap::new();
    meta.insert("agent".to_owned(), caps.agent.clone());
    meta.insert("principal".to_owned(), ctx.gl_id.clone());
    meta.insert("gl_username".to_owned(), ctx.gl_username.clone());
    meta.insert("protocol".to_owned(), ctx.protocol.clone());
    meta.insert("push_options".to_owned(), push_options.join("\n"));

    // A WAL submission is all-or-nothing. A non-atomic push (git's default: each ref on its
    // own) is retried without the refs that failed on their own merits.
    let mut pending: Vec<usize> = (0..commands.len())
        .filter(|&i| commands[i].error.is_none())
        .collect();
    let mut any_failed = false;
    while !pending.is_empty() {
        let mut txn = RefTransaction {
            updates: pending
                .iter()
                .map(|&i| RefUpdate {
                    name: commands[i].name.clone(),
                    old_oid: commands[i].old.clone(),
                    new_oid: commands[i].new.clone(),
                    new_symbolic_target: String::new(),
                    new_peeled: String::new(),
                })
                .collect(),
            push_options: push_options.to_vec(),
            atomic: caps.atomic,
        };
        open.handle.local().fill_peeled(&mut txn);
        let result = match crate::write::commit(open, ingested.as_ref(), txn, meta.clone()).await {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e.message(), "receive-pack: publish failed");
                remote_message(sink, caps, &format!("error: {}\n", e.message())).await;
                for &i in &pending {
                    commands[i].error = Some("failed to update ref".into());
                }
                any_failed = true;
                break;
            }
        };
        let mut retry = Vec::new();
        let mut failed_now = false;
        for (name, outcome) in result.per_ref {
            let Some(&i) = pending.iter().find(|&&i| commands[i].name == name) else {
                continue;
            };
            match outcome {
                Ok(()) => {}
                Err(walgit_wal::RefError::Rejected(m)) if m == SIBLING_REJECTED => retry.push(i),
                Err(e) => {
                    remote_message(
                        sink,
                        caps,
                        &format!("error: cannot update ref '{name}': {e}\n"),
                    )
                    .await;
                    commands[i].error = Some("failed to update ref".into());
                    failed_now = true;
                    any_failed = true;
                }
            }
        }
        if result.seq != 0 {
            tracing::info!(seq = result.seq, repo = %open.r.relative_path, "push published");
        }
        if caps.atomic || !failed_now {
            for i in retry {
                commands[i].error = Some("failed to update ref".into());
                any_failed = true;
            }
            break;
        }
        pending = retry;
    }
    if caps.atomic && any_failed {
        // Nothing of an atomic push lands when one ref fails.
        for cmd in commands.iter_mut() {
            if cmd.error.is_none() || cmd.error.as_deref() == Some("failed to update ref") {
                cmd.error = Some("atomic transaction failed".into());
            }
        }
    }
}

/// walgit's per-ref status for the innocent refs of a rejected submission.
const SIBLING_REJECTED: &str = "another ref in the submission was rejected";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_and_alert_messages() {
        let msgs = vec![
            PostReceiveMessage {
                message: "To create a merge request, visit:\n  http://x/mr".into(),
                kind: "basic".into(),
            },
            PostReceiveMessage {
                message: "Hello".into(),
                kind: "alert".into(),
            },
        ];
        let text = format_messages(&msgs);
        assert!(text.starts_with("\nTo create a merge request, visit:\n  http://x/mr\n\n\n"));
        let eq = "=".repeat(72);
        assert!(text.ends_with(&format!(
            "{eq}\n\n{}Hello\n\n{eq}\n\n",
            " ".repeat((72 - 5) / 2)
        )));
    }

    #[test]
    fn ref_format() {
        assert!(check_ref_format("refs/heads/main"));
        assert!(check_ref_format("refs/heads/feature/a-b_c"));
        for bad in [
            "refs/heads/a..b",
            "refs/heads/a.lock",
            "refs/heads/.x",
            "refs/heads/a b",
            "refs/heads/a~1",
            "refs/heads/a:b",
            "refs/heads/a@{1}",
            "refs/heads/",
            "refs//x",
            "refs/heads/x.",
        ] {
            assert!(!check_ref_format(bad), "{bad}");
        }
    }

    #[test]
    fn max_input_size_option() {
        assert_eq!(
            max_input_size(&["receive.maxInputSize=100".into()]),
            Some(100)
        );
        assert_eq!(max_input_size(&["a=b".into()]), None);
    }

    #[tokio::test]
    async fn request_parsing() {
        let zero = "0".repeat(40);
        let a = "a".repeat(40);
        let mut body = Vec::new();
        pkt::encode_data(
            &mut body,
            format!("{zero} {a} refs/heads/x\0report-status side-band-64k push-options atomic agent=git/2\n").as_bytes(),
        );
        pkt::encode_data(&mut body, format!("{a} {zero} refs/heads/y\n").as_bytes());
        pkt::encode_flush(&mut body);
        pkt::encode_data(&mut body, b"ci.skip\n");
        pkt::encode_flush(&mut body);
        body.extend_from_slice(b"PACK");
        let mut r = std::io::Cursor::new(body);
        let (cmds, caps, opts) = read_request(&mut r).await.unwrap();
        assert_eq!(cmds.len(), 2);
        assert!(cmds[1].is_delete());
        assert!(caps.atomic && caps.side_band_64k && caps.report_status && caps.push_options);
        assert_eq!(caps.agent, "git/2");
        assert_eq!(opts, ["ci.skip"]);
        let mut rest = Vec::new();
        r.read_to_end(&mut rest).await.unwrap();
        assert_eq!(rest, b"PACK");
    }
}
