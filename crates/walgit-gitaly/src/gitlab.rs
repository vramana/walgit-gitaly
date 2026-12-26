//! GitLab's internal API, called around every ref change the way Gitaly's hooks do:
//!
//! * before publishing: `POST /api/v4/internal/allowed` (access checks, push rules; GitLab may
//!   call back into this server with `Repository.git_object_directory` = the quarantine token
//!   to inspect the new objects), then `POST /api/v4/internal/pre_receive` (reference counter);
//! * after the manifest CAS: `POST /api/v4/internal/post_receive` (pipelines, MR refresh,
//!   counter decrement, messages for the pusher).
//!
//! Requests carry `Gitlab-Shell-Api-Request: <HS256 JWT, iss=gitlab-shell>` signed with
//! `.gitlab_shell_secret`. When no `[gitlab]` section is configured every change is allowed
//! and post-receive is skipped (tests, standalone use).

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tonic::Status;

use crate::config::GitlabConfig;

/// Who is changing what, from the request (`PostReceivePackRequest`, `User`, ...).
#[derive(Debug, Clone, Default)]
pub struct HookContext {
    /// `user-<id>`, `key-<id>` or `username-<name>`.
    pub gl_id: String,
    pub gl_username: String,
    pub gl_repository: String,
    pub gl_project_path: String,
    pub relative_path: String,
    /// `web`, `http`, `ssh`.
    pub protocol: String,
    pub push_options: Vec<String>,
}

/// One ref change: `<old> <new> <ref>`.
#[derive(Debug, Clone)]
pub struct Change {
    pub old: String,
    pub new: String,
    pub reference: String,
}

pub fn changes_text(changes: &[Change]) -> String {
    changes
        .iter()
        .map(|c| format!("{} {} {}\n", c.old, c.new, c.reference))
        .collect()
}

#[derive(Debug)]
pub enum HookError {
    /// GitLab refused the change; `message` is shown to the user.
    Rejected(String),
    /// GitLab could not be reached or answered nonsense.
    Failed(Status),
}

impl From<HookError> for Status {
    fn from(e: HookError) -> Self {
        match e {
            HookError::Rejected(m) => Status::permission_denied(m),
            HookError::Failed(s) => s,
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PostReceiveMessage {
    pub message: String,
    #[serde(rename = "type")]
    pub kind: String,
}

pub struct Gitlab {
    base: String,
    secret: Vec<u8>,
    http: reqwest::Client,
}

#[derive(Serialize)]
struct Claims {
    iss: &'static str,
    iat: u64,
    exp: u64,
}

#[derive(Serialize, Default)]
struct AllowedRequest<'a> {
    action: &'a str,
    gl_repository: &'a str,
    project: &'a str,
    changes: &'a str,
    protocol: &'a str,
    relative_path: &'a str,
    #[serde(skip_serializing_if = "String::is_empty")]
    env: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    username: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    user_id: Option<&'a str>,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    push_options: &'a [String],
}

#[derive(Deserialize)]
struct AllowedResponse {
    status: bool,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct PostReceiveResponse {
    #[serde(default)]
    messages: Vec<PostReceiveMessage>,
}

impl Gitlab {
    pub fn new(cfg: &GitlabConfig) -> anyhow::Result<Self> {
        let secret = std::fs::read_to_string(&cfg.secret_file)?
            .trim()
            .as_bytes()
            .to_vec();
        Ok(Self {
            base: format!("{}/api/v4/internal", cfg.url.trim_end_matches('/')),
            secret,
            // Internal API: never through a proxy taken from the environment.
            http: reqwest::Client::builder()
                .no_proxy()
                .user_agent(concat!("walgit-gitaly/", env!("CARGO_PKG_VERSION")))
                .build()?,
        })
    }

    fn token(&self) -> Result<String, Status> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        jsonwebtoken::encode(
            &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
            &Claims {
                iss: "gitlab-shell",
                iat: now,
                exp: now + 60,
            },
            &jsonwebtoken::EncodingKey::from_secret(&self.secret),
        )
        .map_err(|e| Status::internal(format!("signing GitLab API token: {e}")))
    }

    async fn post<T: Serialize + ?Sized>(
        &self,
        path: &str,
        body: &T,
    ) -> Result<reqwest::Response, HookError> {
        let token = self.token().map_err(HookError::Failed)?;
        self.http
            .post(format!("{}{path}", self.base))
            .header("Gitlab-Shell-Api-Request", token)
            .json(body)
            .send()
            .await
            .map_err(|e| HookError::Failed(Status::unavailable(format!("GitLab API {path}: {e}"))))
    }

    /// `/allowed` + `/pre_receive`. `quarantine` is the token GitLab passes back as
    /// `git_object_directory` when it inspects the new objects.
    pub async fn pre_receive(
        &self,
        ctx: &HookContext,
        changes: &[Change],
        quarantine: Option<&str>,
    ) -> Result<(), HookError> {
        let changes = changes_text(changes);
        let env = quarantine
            .map(|q| {
                serde_json::json!({
                    "GIT_OBJECT_DIRECTORY_RELATIVE": q,
                    "GIT_ALTERNATE_OBJECT_DIRECTORIES_RELATIVE": ["objects"],
                })
                .to_string()
            })
            .unwrap_or_default();
        let (kind, id) = ctx.gl_id.split_once('-').unwrap_or(("", ""));
        let req = AllowedRequest {
            action: "git-receive-pack",
            gl_repository: &ctx.gl_repository,
            project: &ctx.gl_project_path,
            changes: &changes,
            protocol: &ctx.protocol,
            relative_path: &ctx.relative_path,
            env,
            username: (kind == "username").then_some(id),
            key_id: (kind == "key").then_some(id),
            user_id: (kind == "user").then_some(id),
            push_options: &ctx.push_options,
        };
        let resp = self.post("/allowed", &req).await?;
        let status = resp.status();
        if !(status.is_success() || status.as_u16() == 300 || status.is_client_error()) {
            return Err(HookError::Failed(Status::internal(format!(
                "GitLab API is not accessible: {status}"
            ))));
        }
        let allowed: AllowedResponse = resp.json().await.map_err(|e| {
            HookError::Failed(Status::internal(format!("decoding /allowed response: {e}")))
        })?;
        if !allowed.status {
            return Err(HookError::Rejected(allowed.message));
        }

        let resp = self
            .post(
                "/pre_receive",
                &serde_json::json!({ "gl_repository": ctx.gl_repository }),
            )
            .await?;
        if !resp.status().is_success() {
            return Err(HookError::Failed(Status::internal(format!(
                "pre-receive call failed with status: {}",
                resp.status()
            ))));
        }
        Ok(())
    }

    /// `/post_receive`, after the change is durable. Returns messages for the user.
    pub async fn post_receive(
        &self,
        ctx: &HookContext,
        changes: &[Change],
    ) -> Result<Vec<PostReceiveMessage>, HookError> {
        let body = serde_json::json!({
            "gl_repository": ctx.gl_repository,
            "identifier": ctx.gl_id,
            "changes": changes_text(changes),
            "push_options": ctx.push_options,
        });
        let resp = self.post("/post_receive", &body).await?;
        if !resp.status().is_success() {
            return Err(HookError::Failed(Status::internal(format!(
                "post-receive call failed with status: {}",
                resp.status()
            ))));
        }
        let out: PostReceiveResponse = resp.json().await.map_err(|e| {
            HookError::Failed(Status::internal(format!(
                "decoding /post_receive response: {e}"
            )))
        })?;
        Ok(out.messages)
    }
}

/// A hook invocation seen by a [`HookRecorder`].
#[derive(Debug, Clone)]
pub struct HookCall {
    /// `pre-receive` or `post-receive`.
    pub hook: &'static str,
    pub ctx: HookContext,
    pub changes: Vec<Change>,
    /// The quarantine token passed to pre-receive.
    pub quarantine: Option<String>,
}

/// Test double: records every hook call and can refuse pre-receive like GitLab's `/allowed`.
#[derive(Debug, Default)]
pub struct HookRecorder {
    pub calls: std::sync::Mutex<Vec<HookCall>>,
    /// When set, pre-receive fails with `HookError::Rejected(<message>)`.
    pub reject: std::sync::Mutex<Option<String>>,
}

impl HookRecorder {
    fn record(&self, call: HookCall) {
        if let Ok(mut calls) = self.calls.lock() {
            calls.push(call);
        }
    }

    fn rejection(&self) -> Option<String> {
        self.reject.lock().ok().and_then(|r| r.clone())
    }
}

/// Hooks for one server: GitLab when configured, otherwise allow-all.
pub struct Hooks {
    gitlab: Option<Gitlab>,
    recorder: Option<std::sync::Arc<HookRecorder>>,
}

impl Hooks {
    pub fn new(cfg: Option<&GitlabConfig>) -> anyhow::Result<Self> {
        Ok(Self {
            gitlab: cfg.map(Gitlab::new).transpose()?,
            recorder: None,
        })
    }

    pub fn disabled() -> Self {
        Self {
            gitlab: None,
            recorder: None,
        }
    }

    /// Allow-all hooks that record every call into `recorder` (tests).
    pub fn recording(recorder: std::sync::Arc<HookRecorder>) -> Self {
        Self {
            gitlab: None,
            recorder: Some(recorder),
        }
    }

    pub async fn pre_receive(
        &self,
        ctx: &HookContext,
        changes: &[Change],
        quarantine: Option<&str>,
    ) -> Result<(), HookError> {
        if let Some(r) = &self.recorder {
            r.record(HookCall {
                hook: "pre-receive",
                ctx: ctx.clone(),
                changes: changes.to_vec(),
                quarantine: quarantine.map(str::to_owned),
            });
            if let Some(message) = r.rejection() {
                return Err(HookError::Rejected(message));
            }
        }
        match &self.gitlab {
            Some(g) => g.pre_receive(ctx, changes, quarantine).await,
            None => Ok(()),
        }
    }

    /// Never fails the change (it is already durable); errors are logged.
    pub async fn post_receive(
        &self,
        ctx: &HookContext,
        changes: &[Change],
    ) -> Vec<PostReceiveMessage> {
        if let Some(r) = &self.recorder {
            r.record(HookCall {
                hook: "post-receive",
                ctx: ctx.clone(),
                changes: changes.to_vec(),
                quarantine: None,
            });
        }
        let Some(g) = &self.gitlab else {
            return Vec::new();
        };
        match g.post_receive(ctx, changes).await {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!(error = ?e, repo = %ctx.gl_repository, "post-receive failed");
                Vec::new()
            }
        }
    }
}
