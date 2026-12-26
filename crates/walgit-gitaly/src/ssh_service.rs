//! `gitaly.SshService`: Git over SSH as gitlab-shell (and Workhorse's SSH routes) proxy it.
//!
//! * `SSHUploadPackWithSidechannel`: full-duplex `git upload-pack`; the client's stdin arrives
//!   on a sidechannel, stdout/stderr go back multiplexed as side-band 1/2.
//! * `SSHReceivePack`: the ref advertisement, then a push ([`crate::pack_receive`]); stdin,
//!   stdout and stderr in gRPC messages, a non-zero exit status sent before the error.
//! * `SSHUploadArchive`: `git upload-archive` (`git archive --remote`).

use std::ffi::OsString;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;

use futures::{Stream, StreamExt};
use gitaly_proto::ssh_service_server::SshService;
use gitaly_proto::{
    ExitStatus, SshReceivePackRequest, SshReceivePackResponse, SshUploadArchiveRequest,
    SshUploadArchiveResponse, SshUploadPackWithSidechannelRequest,
    SshUploadPackWithSidechannelResponse,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::pack_receive::{self, Out, Sink};
use crate::pack_upload;
use crate::sidechannel;
use crate::smarthttp_service::{CHUNK, hook_context, warn_remote_served};
use crate::state::AppState;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

type ReceivePackStream = Pin<Box<dyn Stream<Item = Result<SshReceivePackResponse, Status>> + Send>>;
type UploadArchiveStream =
    Pin<Box<dyn Stream<Item = Result<SshUploadArchiveResponse, Status>> + Send>>;

#[tonic::async_trait]
impl SshService for Service {
    async fn ssh_upload_pack_with_sidechannel(
        &self,
        request: Request<SshUploadPackWithSidechannelRequest>,
    ) -> Result<Response<SshUploadPackWithSidechannelResponse>, Status> {
        let req = request.get_ref();
        let open = self.state.open(req.repository.as_ref()).await?;
        let mut config = pack_upload::upload_pack_defaults(false);
        config.extend(pack_upload::config_args(&req.git_config_options).map_err(Status::internal)?);
        let git_protocol = req.git_protocol.clone();
        // Gitaly's message, typo included.
        let channel = sidechannel::open(&request)
            .await
            .map_err(|e| sidechannel::open_status("opennig sidechannel", &e, false))?;
        let (reader, writer) = channel.split();
        warn_remote_served(&open);
        let (result, writer) = open
            .read(|dir| async move {
                let mut writer = writer;
                let result =
                    pack_upload::duplex(&dir, &config, &git_protocol, reader, &mut writer).await;
                Ok((result, writer))
            })
            .await?;
        let closed = writer.close().await;
        let stats = result.map_err(|f| f.status)?;
        closed.map_err(|e| Status::internal(format!("close sidechannel: {e}")))?;
        Ok(Response::new(SshUploadPackWithSidechannelResponse {
            packfile_negotiation_statistics: Some(stats.to_proto()),
        }))
    }

    async fn ssh_receive_pack(
        &self,
        request: Request<Streaming<SshReceivePackRequest>>,
    ) -> Result<Response<ReceivePackStream>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| Status::internal(e.message().to_owned()))?
            .ok_or_else(|| Status::internal("EOF"))?;
        if first.gl_id.is_empty() {
            return Err(Status::invalid_argument("empty GlId"));
        }
        if !first.stdin.is_empty() {
            return Err(Status::invalid_argument("non-empty data in first request"));
        }
        let open = self.state.open(first.repository.as_ref()).await?;
        let user_config =
            pack_upload::config_args(&first.git_config_options).map_err(Status::internal)?;
        let ctx = hook_context(
            first.repository.as_ref(),
            &first.gl_id,
            &first.gl_username,
            &first.gl_repository,
            "ssh",
        );
        let input = tokio_util::io::StreamReader::new(stream.map(|m| {
            m.map(|m| bytes::Bytes::from(m.stdin))
                .map_err(std::io::Error::other)
        }));
        let state = self.state.clone();
        let config = first.git_config_options;
        let git_protocol = first.git_protocol;
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            warn_remote_served(&open);
            let advertisement = open
                .read(|dir| async move {
                    pack_receive::advertise(&dir, &user_config, &git_protocol, false).await
                })
                .await;
            match advertisement {
                Ok(data) => {
                    for chunk in data.chunks(CHUNK) {
                        let _ = tx
                            .send(Ok(SshReceivePackResponse {
                                stdout: chunk.to_vec(),
                                ..Default::default()
                            }))
                            .await;
                    }
                }
                Err(status) => {
                    let _ = tx.send(Err(status)).await;
                    return;
                }
            }
            let (out_tx, mut out_rx) = mpsc::channel::<Out>(16);
            let work = async move {
                let sink = Sink(out_tx);
                pack_receive::receive(&state, &open, ctx, &config, input, &sink).await
            };
            let tx_fwd = tx.clone();
            let forward = async move {
                while let Some(out) = out_rx.recv().await {
                    let (data, is_err) = match out {
                        Out::Stdout(d) => (d, false),
                        Out::Stderr(d) => (d, true),
                    };
                    for chunk in data.chunks(CHUNK) {
                        let msg = if is_err {
                            SshReceivePackResponse {
                                stderr: chunk.to_vec(),
                                ..Default::default()
                            }
                        } else {
                            SshReceivePackResponse {
                                stdout: chunk.to_vec(),
                                ..Default::default()
                            }
                        };
                        let _ = tx_fwd.send(Ok(msg)).await;
                    }
                }
            };
            let (result, ()) = tokio::join!(work, forward);
            if let Err(fatal) = result {
                tracing::warn!(error = %fatal.0, "receive-pack failed");
                let _ = tx
                    .send(Ok(SshReceivePackResponse {
                        stderr: format!("fatal: {}\n", fatal.0).into_bytes(),
                        ..Default::default()
                    }))
                    .await;
                let _ = tx
                    .send(Ok(SshReceivePackResponse {
                        exit_status: Some(ExitStatus { value: 128 }),
                        ..Default::default()
                    }))
                    .await;
                let _ = tx
                    .send(Err(Status::internal("cmd wait: exit status 128")))
                    .await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn ssh_upload_archive(
        &self,
        request: Request<Streaming<SshUploadArchiveRequest>>,
    ) -> Result<Response<UploadArchiveStream>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await
            .map_err(|e| Status::internal(e.message().to_owned()))?
            .ok_or_else(|| Status::internal("EOF"))?;
        let open = self.state.open(first.repository.as_ref()).await?;
        if !first.stdin.is_empty() {
            return Err(Status::invalid_argument("non-empty stdin in first request"));
        }
        let input = tokio_util::io::StreamReader::new(stream.map(|m| {
            m.map(|m| bytes::Bytes::from(m.stdin))
                .map_err(std::io::Error::other)
        }));
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            let tx_run = tx.clone();
            let result = open
                .read(|dir| async move { upload_archive(&dir, input, &tx_run).await })
                .await;
            if let Err(status) = result {
                let _ = tx.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

/// `git upload-archive`: stdin from the client, stdout/stderr back, then the exit status.
async fn upload_archive<R>(
    dir: &crate::git::GitDir,
    mut input: R,
    tx: &mpsc::Sender<Result<SshUploadArchiveResponse, Status>>,
) -> Result<(), Status>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let args: Vec<OsString> = vec!["upload-archive".into(), dir.path.clone().into()];
    let mut cmd = pack_upload::command(dir, &[], "", &args);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| Status::internal(format!("running upload-archive: starting command: {e}")))?;
    let (Some(mut stdin), Some(mut stdout), Some(mut stderr)) =
        (child.stdin.take(), child.stdout.take(), child.stderr.take())
    else {
        return Err(Status::internal("upload-archive: missing pipes"));
    };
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
    let mut stderr_text = Vec::new();
    let mut out_buf = vec![0u8; 32 * 1024];
    let mut err_buf = vec![0u8; 32 * 1024];
    let (mut out_done, mut err_done) = (false, false);
    while !(out_done && err_done) {
        let msg = tokio::select! {
            r = stdout.read(&mut out_buf), if !out_done => match r {
                Ok(0) | Err(_) => { out_done = true; continue; }
                Ok(n) => SshUploadArchiveResponse { stdout: out_buf[..n].to_vec(), ..Default::default() },
            },
            r = stderr.read(&mut err_buf), if !err_done => match r {
                Ok(0) | Err(_) => { err_done = true; continue; }
                Ok(n) => {
                    stderr_text.extend_from_slice(&err_buf[..n]);
                    SshUploadArchiveResponse { stderr: err_buf[..n].to_vec(), ..Default::default() }
                }
            },
        };
        let _ = tx.send(Ok(msg)).await;
    }
    let status = child
        .wait()
        .await
        .map_err(|e| Status::internal(format!("running upload-archive: {e}")))?;
    copier.abort();
    let code = pack_upload::exit_code(&status);
    let _ = tx
        .send(Ok(SshUploadArchiveResponse {
            exit_status: Some(ExitStatus { value: code }),
            ..Default::default()
        }))
        .await;
    if !status.success() {
        let stderr_text = String::from_utf8_lossy(&stderr_text);
        if stderr_text == "fatal: the remote end hung up unexpectedly\n" {
            return Err(Status::cancelled("send: user canceled the request"));
        }
        return Err(Status::internal(format!(
            "send: cmd wait: {}, stderr: {stderr_text:?}",
            pack_upload::exit_text(&status)
        )));
    }
    Ok(())
}
