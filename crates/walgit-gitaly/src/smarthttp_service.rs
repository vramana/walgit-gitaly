//! `gitaly.SmartHttpService`: Git over HTTP as Workhorse proxies it.
//!
//! * `InfoRefs*`: the `info/refs?service=...` body — `# service=git-<svc>` header, flush, then
//!   `git <svc> --stateless-rpc --advertise-refs` (protocol v2 capabilities when
//!   `git_protocol` is `version=2`).
//! * `PostUploadPackWithSidechannel` / `AdvertiseBundleURI`: `git upload-pack --stateless-rpc`
//!   with the request and response on a sidechannel ([`crate::sidechannel`]).
//! * `PostReceivePack`: a push ([`crate::pack_receive`]), request and response in gRPC messages.

use std::ffi::OsString;
use std::pin::Pin;
use std::sync::Arc;

use futures::{Stream, StreamExt};
use gitaly_proto::smart_http_service_server::SmartHttpService;
use gitaly_proto::{
    AdvertiseBundleUriRequest, AdvertiseBundleUriResponse, InfoRefsRequest, InfoRefsResponse,
    PostReceivePackRequest, PostReceivePackResponse, PostUploadPackWithSidechannelRequest,
    PostUploadPackWithSidechannelResponse, Repository,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::gitlab::HookContext;
use crate::pack_receive::{self, Out, Sink};
use crate::pack_upload::{self, Negotiation};
use crate::sidechannel;
use crate::state::{AppState, OpenRepo};

/// Gitaly's `streamio` chunk size.
pub const CHUNK: usize = 128 * 1024;

pub struct Service {
    state: Arc<AppState>,
}

impl Service {
    pub fn new(state: Arc<AppState>) -> Self {
        Self { state }
    }
}

type InfoRefsStream = Pin<Box<dyn Stream<Item = Result<InfoRefsResponse, Status>> + Send>>;

/// Warn when the repository is too large to be fully local: git cannot read remote-served packs.
pub fn warn_remote_served(open: &OpenRepo) {
    let remote = open.handle.remote_served();
    if !remote.is_empty() {
        tracing::warn!(
            repo = %open.r.relative_path,
            packs = remote.len(),
            "repository has remote-served packs; git upload-pack/receive-pack cannot read them"
        );
    }
}

impl Service {
    async fn info_refs(
        &self,
        req: InfoRefsRequest,
        service: &'static str,
    ) -> Result<Response<InfoRefsStream>, Status> {
        let open = self.state.open(req.repository.as_ref()).await?;
        let user_config =
            pack_upload::config_args(&req.git_config_options).map_err(Status::internal)?;
        let (tx, rx) = mpsc::channel::<Result<InfoRefsResponse, Status>>(16);
        tokio::spawn(async move {
            let tx_err = tx.clone();
            let result = open
                .read(|dir| async move {
                    let mut header = Vec::new();
                    walgit_git::pkt::encode_data(
                        &mut header,
                        format!("# service=git-{service}\n").as_bytes(),
                    );
                    walgit_git::pkt::encode_flush(&mut header);
                    if tx
                        .send(Ok(InfoRefsResponse { data: header }))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                    let body = if service == "upload-pack" {
                        let mut config = pack_upload::upload_pack_defaults(false);
                        config.extend(user_config);
                        upload_pack_advertisement(&dir, &config, &req.git_protocol).await?
                    } else {
                        pack_receive::advertise(&dir, &user_config, &req.git_protocol, true).await?
                    };
                    for chunk in body.chunks(CHUNK) {
                        if tx
                            .send(Ok(InfoRefsResponse {
                                data: chunk.to_vec(),
                            }))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Ok(())
                })
                .await;
            if let Err(status) = result {
                let _ = tx_err.send(Err(status)).await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn upload_pack(
        &self,
        request: Request<PostUploadPackWithSidechannelRequest>,
        advertise_bundle_uris: bool,
    ) -> Result<Negotiation, Status> {
        let req = request.get_ref();
        let open = self.state.open(req.repository.as_ref()).await?;
        let mut config = pack_upload::upload_pack_defaults(advertise_bundle_uris);
        config.extend(
            pack_upload::config_args(&req.git_config_options).map_err(Status::invalid_argument)?,
        );
        let git_protocol = req.git_protocol.clone();
        let channel = sidechannel::open(&request)
            .await
            .map_err(|e| sidechannel::open_status("open sidechannel", &e, true))?;
        let (reader, writer) = channel.split();
        warn_remote_served(&open);
        let (result, writer) = open
            .read(|dir| async move {
                let mut writer = writer;
                let result =
                    pack_upload::stateless(&dir, &config, &git_protocol, reader, &mut writer).await;
                Ok((result, writer))
            })
            .await?;
        let closed = writer.close().await;
        let stats = result?;
        closed.map_err(|e| Status::internal(format!("close sidechannel connection: {e}")))?;
        Ok(stats)
    }
}

/// `git upload-pack --stateless-rpc --advertise-refs`.
async fn upload_pack_advertisement(
    dir: &crate::git::GitDir,
    config: &[OsString],
    git_protocol: &str,
) -> Result<Vec<u8>, Status> {
    let args: Vec<OsString> = vec![
        "upload-pack".into(),
        "--stateless-rpc".into(),
        "--advertise-refs".into(),
        dir.path.clone().into(),
    ];
    let mut cmd = pack_upload::command(dir, config, git_protocol, &args);
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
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

/// Who is pushing, for GitLab's hooks.
pub fn hook_context(
    repo: Option<&Repository>,
    gl_id: &str,
    gl_username: &str,
    gl_repository: &str,
    protocol: &str,
) -> HookContext {
    let repo = repo.cloned().unwrap_or_default();
    HookContext {
        gl_id: gl_id.to_owned(),
        gl_username: gl_username.to_owned(),
        gl_repository: if repo.gl_repository.is_empty() {
            gl_repository.to_owned()
        } else {
            repo.gl_repository
        },
        gl_project_path: repo.gl_project_path,
        relative_path: repo.relative_path,
        protocol: protocol.to_owned(),
        push_options: Vec::new(),
    }
}

type ReceivePackStream =
    Pin<Box<dyn Stream<Item = Result<PostReceivePackResponse, Status>> + Send>>;

#[tonic::async_trait]
impl SmartHttpService for Service {
    async fn info_refs_upload_pack(
        &self,
        request: Request<InfoRefsRequest>,
    ) -> Result<Response<InfoRefsStream>, Status> {
        self.info_refs(request.into_inner(), "upload-pack").await
    }

    async fn info_refs_receive_pack(
        &self,
        request: Request<InfoRefsRequest>,
    ) -> Result<Response<InfoRefsStream>, Status> {
        self.info_refs(request.into_inner(), "receive-pack").await
    }

    async fn post_upload_pack_with_sidechannel(
        &self,
        request: Request<PostUploadPackWithSidechannelRequest>,
    ) -> Result<Response<PostUploadPackWithSidechannelResponse>, Status> {
        let stats = self.upload_pack(request, false).await?;
        Ok(Response::new(PostUploadPackWithSidechannelResponse {
            packfile_negotiation_statistics: Some(stats.to_proto()),
        }))
    }

    async fn advertise_bundle_uri(
        &self,
        request: Request<AdvertiseBundleUriRequest>,
    ) -> Result<Response<AdvertiseBundleUriResponse>, Status> {
        let (meta, ext, req) = request.into_parts();
        let request = Request::from_parts(
            meta,
            ext,
            PostUploadPackWithSidechannelRequest {
                repository: req.repository,
                git_config_options: req.git_config_options,
                git_protocol: req.git_protocol,
            },
        );
        let stats = self.upload_pack(request, true).await?;
        Ok(Response::new(AdvertiseBundleUriResponse {
            packfile_negotiation_statistics: Some(stats.to_proto()),
        }))
    }

    async fn post_receive_pack(
        &self,
        request: Request<Streaming<PostReceivePackRequest>>,
    ) -> Result<Response<ReceivePackStream>, Status> {
        let mut stream = request.into_inner();
        let first = stream
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty request"))?;
        if first.gl_id.is_empty() {
            return Err(Status::invalid_argument("empty GlId"));
        }
        if !first.data.is_empty() {
            return Err(Status::invalid_argument("non-empty Data"));
        }
        let open = self.state.open(first.repository.as_ref()).await?;
        pack_upload::config_args(&first.git_config_options).map_err(Status::internal)?;
        let ctx = hook_context(
            first.repository.as_ref(),
            &first.gl_id,
            &first.gl_username,
            &first.gl_repository,
            "http",
        );
        let input = tokio_util::io::StreamReader::new(stream.map(|m| {
            m.map(|m| bytes::Bytes::from(m.data))
                .map_err(std::io::Error::other)
        }));
        let state = self.state.clone();
        let config = first.git_config_options;
        let (tx, rx) = mpsc::channel(16);
        tokio::spawn(async move {
            warn_remote_served(&open);
            let (out_tx, mut out_rx) = mpsc::channel::<Out>(16);
            let work = async move {
                let sink = Sink(out_tx);
                pack_receive::receive(&state, &open, ctx, &config, input, &sink).await
            };
            let tx_fwd = tx.clone();
            let forward = async move {
                while let Some(out) = out_rx.recv().await {
                    if let Out::Stdout(data) = out {
                        for chunk in data.chunks(CHUNK) {
                            let _ = tx_fwd
                                .send(Ok(PostReceivePackResponse {
                                    data: chunk.to_vec(),
                                }))
                                .await;
                        }
                    }
                }
            };
            let (result, ()) = tokio::join!(work, forward);
            if let Err(fatal) = result {
                tracing::warn!(error = %fatal.0, "receive-pack failed");
                let _ = tx
                    .send(Err(Status::failed_precondition(format!(
                        "waiting for receive-pack: exit status 128: {}",
                        fatal.0
                    ))))
                    .await;
            }
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
