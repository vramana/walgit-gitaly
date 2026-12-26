//! `git upload-pack` (and friends) the way Gitaly runs them: config defaults, `GIT_PROTOCOL`,
//! request `git_config_options`, negotiation statistics, and the plumbing that connects the
//! process to a sidechannel (stateless HTTP, or full duplex with side-band for SSH).

use std::ffi::OsString;
use std::process::{ExitStatus, Stdio};

use gitaly_proto::PackfileNegotiationStatistics;
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::process::{Child, ChildStdin};
use tonic::Status;

use crate::git::{self, GitDir};
use crate::sidechannel::{SidechannelReader, SidechannelWriter};

/// Hidden from fetches (Gitaly's `InternalReferenceTypeHidden`).
pub const UPLOAD_PACK_HIDDEN_REFS: &[&str] = &["refs/keep-around/", "refs/remotes/", "refs/tmp/"];
/// Hidden from (and not writable by) pushes: hidden and read-only internal refs.
pub const RECEIVE_PACK_HIDDEN_REFS: &[&str] = &[
    "refs/environments/",
    "refs/keep-around/",
    "refs/merge-requests/",
    "refs/pipelines/",
    "refs/remotes/",
    "refs/tmp/",
];

/// How long to wait for the rest of a stateless request once upload-pack has exited.
const REQUEST_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Largest side-band payload per packet (`LARGE_PACKET_MAX` - 4 length - 1 band).
pub const MAX_SIDEBAND_DATA: usize = 65520 - 5;

/// `key=value` request options → `-c key=value` arguments (Gitaly's `ConvertConfigOptions`).
pub fn config_args(options: &[String]) -> Result<Vec<OsString>, String> {
    let mut args = Vec::with_capacity(options.len() * 2);
    for option in options {
        if !option.contains('=') {
            return Err(format!("cannot convert invalid config key: {option:?}"));
        }
        args.push("-c".into());
        args.push(option.into());
    }
    Ok(args)
}

fn pairs(pairs: &[(&str, &str)]) -> Vec<OsString> {
    pairs
        .iter()
        .flat_map(|(k, v)| ["-c".into(), format!("{k}={v}").into()])
        .collect()
}

/// Gitaly's defaults for `git upload-pack`.
pub fn upload_pack_defaults(advertise_bundle_uris: bool) -> Vec<OsString> {
    let mut out = pairs(&[
        ("uploadpack.allowFilter", "true"),
        ("uploadpack.allowAnySHA1InWant", "true"),
        ("pack.windowMemory", "100m"),
        ("pack.writeReverseIndex", "true"),
    ]);
    for prefix in UPLOAD_PACK_HIDDEN_REFS {
        out.extend(pairs(&[("uploadpack.hideRefs", prefix)]));
    }
    out.extend(pairs(&[(
        "uploadpack.advertiseBundleURIs",
        if advertise_bundle_uris {
            "true"
        } else {
            "false"
        },
    )]));
    out
}

/// Gitaly's defaults for `git receive-pack` (advertisement).
pub fn receive_pack_defaults() -> Vec<OsString> {
    let mut out = pairs(&[
        ("core.alternateRefsCommand", "exit 0 #"),
        ("receive.advertisePushOptions", "true"),
        ("receive.autogc", "false"),
        ("receive.unpackLimit", "0"),
    ]);
    for prefix in RECEIVE_PACK_HIDDEN_REFS {
        out.extend(pairs(&[("receive.hideRefs", prefix)]));
    }
    out
}

/// `GIT_PROTOCOL` for a request's `git_protocol` (only `version=1`/`version=2` are passed on).
pub fn protocol_env(git_protocol: &str) -> Option<&'static str> {
    match git_protocol {
        "version=2" => Some("version=2"),
        "version=1" => Some("version=1"),
        _ => None,
    }
}

/// A git command with the given `-c` options before the subcommand.
pub fn command(
    dir: &GitDir,
    config: &[OsString],
    git_protocol: &str,
    args: &[OsString],
) -> tokio::process::Command {
    let mut all: Vec<OsString> = config.to_vec();
    all.extend(args.iter().cloned());
    let mut cmd = git::command(dir, all);
    if let Some(p) = protocol_env(git_protocol) {
        cmd.env("GIT_PROTOCOL", p);
    }
    cmd
}

/// Go's `exec.ExitError` text.
pub fn exit_text(status: &ExitStatus) -> String {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit status {code}"),
        (None, Some(sig)) => format!("signal: {sig}"),
        _ => "exit status unknown".into(),
    }
}

pub fn exit_code(status: &ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    status
        .code()
        .unwrap_or_else(|| status.signal().map_or(1, |s| 128 + s))
}

/// Gitaly's `PackfileNegotiation`: what a fetch asked for, parsed from the request pkt-lines.
#[derive(Debug, Default, Clone)]
pub struct Negotiation {
    pub payload_size: i64,
    pub packets: i64,
    pub caps: Vec<String>,
    pub wants: i64,
    pub haves: i64,
    pub shallows: i64,
    pub deepen: String,
    pub filter: String,
}

impl Negotiation {
    pub fn to_proto(&self) -> PackfileNegotiationStatistics {
        PackfileNegotiationStatistics {
            payload_size: self.payload_size,
            packets: self.packets,
            caps: self.caps.clone(),
            wants: self.wants,
            haves: self.haves,
            shallows: self.shallows,
            deepen: self.deepen.clone(),
            filter: self.filter.clone(),
        }
    }
}

/// Incremental parser over the request bytes; on a malformed request the statistics are empty,
/// as in Gitaly (which only logs the parse error).
#[derive(Default)]
pub struct NegotiationParser {
    buf: Vec<u8>,
    stats: Negotiation,
    caps_seen: bool,
    stopped: bool,
    failed: bool,
}

impl NegotiationParser {
    pub fn feed(&mut self, data: &[u8]) {
        if self.stopped {
            return;
        }
        self.buf.extend_from_slice(data);
        let mut pos = 0;
        while !self.stopped {
            let Some(header) = self.buf.get(pos..pos + 4) else {
                break;
            };
            let Some(len) = std::str::from_utf8(header)
                .ok()
                .and_then(|s| usize::from_str_radix(s, 16).ok())
            else {
                self.fail();
                break;
            };
            let total = if len < 4 { 4 } else { len };
            let Some(pkt) = self.buf.get(pos + 4..pos + total) else {
                break;
            };
            let pkt = pkt.to_vec();
            pos += total;
            self.packet(&pkt);
        }
        self.buf.drain(..pos.min(self.buf.len()));
    }

    fn fail(&mut self) {
        self.failed = true;
        self.stopped = true;
        self.buf.clear();
    }

    fn packet(&mut self, data: &[u8]) {
        let text = String::from_utf8_lossy(data);
        let line = text.strip_suffix('\n').unwrap_or(&text);
        let split: Vec<&str> = line.split(' ').collect();
        self.stats.payload_size += line.len() as i64;
        let first = split.first().copied().unwrap_or_default();
        if first.starts_with("command=") || first.starts_with("agent=") {
            self.stats.packets += 1;
            return;
        }
        match first {
            "want" => {
                if split.len() < 2 || (split.len() > 2 && self.caps_seen) {
                    return self.fail();
                }
                self.stats.wants += 1;
                if split.len() > 2 {
                    self.caps_seen = true;
                    self.stats.caps = split[2..].iter().map(|s| (*s).to_owned()).collect();
                }
            }
            "shallow" => {
                if split.len() != 2 {
                    return self.fail();
                }
                self.stats.shallows += 1;
            }
            "deepen" | "deepen-since" | "deepen-not" => {
                if split.len() != 2 {
                    return self.fail();
                }
                self.stats.deepen = line.to_owned();
            }
            "filter" => {
                if split.len() != 2 {
                    return self.fail();
                }
                self.stats.filter = split[1].to_owned();
            }
            "have" => {
                if split.len() != 2 {
                    return self.fail();
                }
                self.stats.haves += 1;
            }
            "done" => {
                self.stopped = true;
                return;
            }
            _ => {}
        }
        self.stats.packets += 1;
    }

    pub fn finish(self) -> Negotiation {
        if self.failed {
            Negotiation::default()
        } else {
            self.stats
        }
    }
}

/// Matches Gitaly's `IsUploadPackMissingObject`.
pub fn is_missing_object(filter: &str, stderr: &str) -> bool {
    if filter != "blob:none" {
        return false;
    }
    let Some(rest) = stderr.strip_prefix("fatal: git upload-pack: not our ref ") else {
        return false;
    };
    let Some(oid) = rest.strip_suffix('\n') else {
        return false;
    };
    (oid.len() == 40 || oid.len() == 64)
        && oid.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Pump the client's request from the sidechannel into `stdin`, feeding the negotiation parser.
/// Ends at the client's flush; stdin is closed by dropping it.
async fn pump_stdin(
    mut reader: SidechannelReader,
    mut stdin: ChildStdin,
) -> (NegotiationParser, std::io::Result<()>) {
    let mut parser = NegotiationParser::default();
    let result = async {
        while let Some(chunk) = reader.read_chunk().await? {
            parser.feed(&chunk);
            if stdin.write_all(&chunk).await.is_err() {
                // git stopped reading (exited); keep draining for the statistics.
                while let Some(chunk) = reader.read_chunk().await? {
                    parser.feed(&chunk);
                }
                break;
            }
        }
        Ok(())
    }
    .await;
    drop(stdin);
    (parser, result)
}

fn spawn(mut cmd: tokio::process::Command) -> Result<Child, Status> {
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd.spawn()
        .map_err(|e| Status::failed_precondition(format!("spawning upload-pack: {e}")))
}

/// `git upload-pack --stateless-rpc` for one HTTP request over a sidechannel
/// (`PostUploadPackWithSidechannel`). Errors carry Gitaly's codes and messages.
pub async fn stateless(
    dir: &GitDir,
    config: &[OsString],
    git_protocol: &str,
    reader: SidechannelReader,
    writer: &mut SidechannelWriter,
) -> Result<Negotiation, Status> {
    let args: Vec<OsString> = vec![
        "upload-pack".into(),
        "--stateless-rpc".into(),
        dir.path.clone().into(),
    ];
    let mut child = spawn(command(dir, config, git_protocol, &args)).map_err(|s| {
        Status::failed_precondition(format!("running upload-pack: {}", s.message()))
    })?;
    let (Some(stdin), Some(mut stdout), Some(mut stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        return Err(Status::internal("upload-pack: missing pipes"));
    };
    let pump = tokio::spawn(pump_stdin(reader, stdin));
    let stderr_task = tokio::spawn(async move {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf).await;
        buf
    });
    let copied = copy_buffered(&mut stdout, writer).await;
    let status = child
        .wait()
        .await
        .map_err(|e| Status::internal(format!("waiting for upload-pack: {e}")))?;
    let stderr = String::from_utf8_lossy(&stderr_task.await.unwrap_or_default()).into_owned();
    // The client half-closes after its request; don't hang on one that never does.
    let abort = pump.abort_handle();
    let (parser, pumped) = match tokio::time::timeout(REQUEST_DRAIN_TIMEOUT, pump).await {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => (NegotiationParser::default(), Err(std::io::Error::other(e))),
        Err(_) => {
            abort.abort();
            (
                NegotiationParser::default(),
                Err(std::io::Error::other("request not closed")),
            )
        }
    };
    let stats = parser.finish();
    if let Err(e) = copied {
        return Err(Status::failed_precondition(format!(
            "running upload-pack: copying stdout from upload-pack: {e}"
        )));
    }
    if !status.success() {
        if !stats.deepen.is_empty() {
            return Ok(stats);
        }
        let exit = exit_text(&status);
        if is_missing_object(&stats.filter, &stderr) {
            return Err(Status::not_found(format!(
                "running upload-pack: waiting for upload-pack: {exit}, stderr: {stderr:?}"
            )));
        }
        return Err(Status::failed_precondition(format!(
            "running upload-pack: waiting for upload-pack: {exit}"
        )));
    }
    if let Err(e) = pumped {
        tracing::debug!(error = %e, "upload-pack request stream ended abnormally");
    }
    Ok(stats)
}

async fn copy_buffered<R, W>(from: &mut R, to: &mut W) -> std::io::Result<u64>
where
    R: tokio::io::AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = from.read(&mut buf).await?;
        if n == 0 {
            to.flush().await?;
            return Ok(total);
        }
        to.write_all(&buf[..n]).await?;
        total += n as u64;
    }
}

/// Frame `data` as side-band packets on `band`.
pub fn sideband(band: u8, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + 5 * (data.len() / MAX_SIDEBAND_DATA + 1));
    for chunk in data.chunks(MAX_SIDEBAND_DATA) {
        out.extend_from_slice(format!("{:04x}", chunk.len() + 5).as_bytes());
        out.push(band);
        out.extend_from_slice(chunk);
    }
    out
}

/// Outcome of a full-duplex upload command whose process exited non-zero (or was cancelled).
pub struct DuplexFailure {
    pub status: Status,
}

/// `git upload-pack` (no `--stateless-rpc`) for an SSH session over a sidechannel: the
/// client's stdin arrives framed; stdout and stderr go back multiplexed as side-band 1 and 2
/// (`SSHUploadPackWithSidechannel`).
pub async fn duplex(
    dir: &GitDir,
    config: &[OsString],
    git_protocol: &str,
    reader: SidechannelReader,
    writer: &mut SidechannelWriter,
) -> Result<Negotiation, DuplexFailure> {
    let args: Vec<OsString> = vec!["upload-pack".into(), dir.path.clone().into()];
    let internal = |m: String| DuplexFailure {
        status: Status::internal(m),
    };
    let mut child = spawn(command(dir, config, git_protocol, &args)).map_err(|s| {
        internal(format!(
            "running upload-pack: starting command: {}",
            s.message()
        ))
    })?;
    let (Some(stdin), Some(mut stdout), Some(mut stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        return Err(internal("upload-pack: missing pipes".into()));
    };
    let pump = tokio::spawn(pump_stdin(reader, stdin));

    let mut stderr_text = Vec::new();
    let mut out_buf = vec![0u8; MAX_SIDEBAND_DATA];
    let mut err_buf = vec![0u8; MAX_SIDEBAND_DATA];
    let (mut out_done, mut err_done) = (false, false);
    let mut write_failed = None;
    while !(out_done && err_done) {
        let (band, n) = tokio::select! {
            r = stdout.read(&mut out_buf), if !out_done => match r {
                Ok(0) | Err(_) => { out_done = true; continue; }
                Ok(n) => (1u8, n),
            },
            r = stderr.read(&mut err_buf), if !err_done => match r {
                Ok(0) | Err(_) => { err_done = true; continue; }
                Ok(n) => (2u8, n),
            },
        };
        let data = if band == 1 {
            &out_buf[..n]
        } else {
            stderr_text.extend_from_slice(&err_buf[..n]);
            &err_buf[..n]
        };
        if write_failed.is_none()
            && let Err(e) = writer.write_all(&sideband(band, data)).await
        {
            write_failed = Some(e);
        }
    }
    let _ = writer.flush().await;
    let status = child
        .wait()
        .await
        .map_err(|e| internal(format!("running upload-pack: cmd wait: {e}")))?;
    // The client may keep its side open after upload-pack exits; don't wait for its flush.
    pump.abort();
    let stats = match pump.await {
        Ok((parser, _)) => parser.finish(),
        Err(_) => Negotiation::default(),
    };
    let stderr_text = String::from_utf8_lossy(&stderr_text).into_owned();
    if !status.success() {
        if stderr_text == "fatal: the remote end hung up unexpectedly\n" {
            return Err(DuplexFailure {
                status: Status::cancelled("running upload-pack: user canceled the request"),
            });
        }
        let msg = format!(
            "running upload-pack: cmd wait: {}, stderr: {stderr_text:?}",
            exit_text(&status)
        );
        if is_missing_object(&stats.filter, &stderr_text) {
            return Err(DuplexFailure {
                status: Status::not_found(msg),
            });
        }
        return Err(internal(msg));
    }
    if let Some(e) = write_failed {
        return Err(internal(format!(
            "running upload-pack: writing to client: {e}"
        )));
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pkt(s: &str) -> Vec<u8> {
        let mut v = format!("{:04x}", s.len() + 4).into_bytes();
        v.extend_from_slice(s.as_bytes());
        v
    }

    #[test]
    fn negotiation_v0() {
        let mut p = NegotiationParser::default();
        let mut req = pkt(
            "want 1111111111111111111111111111111111111111 multi_ack side-band-64k agent=git/2.47\n",
        );
        req.extend(pkt("want 2222222222222222222222222222222222222222\n"));
        req.extend(pkt("deepen 1\n"));
        req.extend(b"0000");
        req.extend(pkt("have 3333333333333333333333333333333333333333\n"));
        req.extend(pkt("done\n"));
        // Feed in awkward pieces.
        for chunk in req.chunks(7) {
            p.feed(chunk);
        }
        let n = p.finish();
        assert_eq!(n.wants, 2);
        assert_eq!(n.haves, 1);
        assert_eq!(n.deepen, "deepen 1");
        assert_eq!(n.caps, ["multi_ack", "side-band-64k", "agent=git/2.47"]);
        assert_eq!(n.packets, 5);
    }

    #[test]
    fn negotiation_v2_filter() {
        let mut p = NegotiationParser::default();
        let mut req = pkt("command=fetch\n");
        req.extend(pkt("agent=git/2.47\n"));
        req.extend(b"0001");
        req.extend(pkt("filter blob:none\n"));
        req.extend(pkt("want 1111111111111111111111111111111111111111\n"));
        req.extend(pkt("done\n"));
        p.feed(&req);
        let n = p.finish();
        assert_eq!(n.filter, "blob:none");
        assert_eq!(n.wants, 1);
        assert!(n.caps.is_empty());
    }

    #[test]
    fn missing_object_detection() {
        let oid = "a".repeat(40);
        let stderr = format!("fatal: git upload-pack: not our ref {oid}\n");
        assert!(is_missing_object("blob:none", &stderr));
        assert!(!is_missing_object("", &stderr));
        assert!(!is_missing_object(
            "blob:none",
            &format!("error: x\n{stderr}")
        ));
    }

    #[test]
    fn sideband_framing_splits() {
        let data = vec![b'x'; MAX_SIDEBAND_DATA + 10];
        let framed = sideband(1, &data);
        assert_eq!(&framed[..5], b"fff0\x01");
        assert_eq!(framed.len(), data.len() + 10);
    }
}
