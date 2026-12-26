//! Gitaly token authentication (v2), as GitLab sends it.
//!
//! `authorization: Bearer v2.<hex(HMAC-SHA256(secret, issued_at))>.<issued_at>` where
//! `issued_at` is a Unix timestamp that must be within 30 s of now. A missing token is
//! `Unauthenticated`; a wrong or stale one is `PermissionDenied`. The health check is exempt,
//! as in Gitaly.

use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use sha2::Sha256;
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::http::{Request, Response};
use tower::{Layer, Service};

const SKEW_SECS: i64 = 30;
const UNAUTHENTICATED_METHODS: &[&str] = &["/grpc.health.v1.Health/Check"];

#[derive(Clone)]
pub struct AuthLayer {
    secret: Option<Arc<[u8]>>,
}

impl AuthLayer {
    pub fn new(secret: Option<&str>) -> Self {
        Self {
            secret: secret.map(|s| Arc::from(s.as_bytes())),
        }
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = Auth<S>;
    fn layer(&self, inner: S) -> Self::Service {
        Auth {
            inner,
            secret: self.secret.clone(),
        }
    }
}

#[derive(Clone)]
pub struct Auth<S> {
    inner: S,
    secret: Option<Arc<[u8]>>,
}

impl<S, B> Service<Request<B>> for Auth<S>
where
    S: Service<Request<B>, Response = Response<Body>>,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        if let Some(secret) = &self.secret
            && !UNAUTHENTICATED_METHODS.contains(&req.uri().path())
        {
            let header = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok());
            if let Err(status) = check(secret, header, now()) {
                return Box::pin(async move { Ok(status.into_http()) });
            }
        }
        Box::pin(self.inner.call(req))
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

/// Verify an `authorization` header value against `secret` at time `now`.
pub fn check(secret: &[u8], header: Option<&str>, now: i64) -> Result<(), Status> {
    let token = header
        .and_then(|h| h.strip_prefix("Bearer "))
        .ok_or_else(|| Status::unauthenticated("authentication required"))?;
    let denied = || Status::permission_denied("permission denied");
    let rest = token.strip_prefix("v2.").ok_or_else(denied)?;
    let (mac_hex, issued) = rest.split_once('.').ok_or_else(denied)?;
    let issued_at: i64 = issued.parse().map_err(|_| denied())?;
    if (now - issued_at).abs() > SKEW_SECS {
        return Err(denied());
    }
    let mac_bytes = hex::decode(mac_hex).map_err(|_| denied())?;
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| denied())?;
    mac.update(issued.as_bytes());
    mac.verify_slice(&mac_bytes).map_err(|_| denied())
}

/// A v2 token for `secret` issued at `issued_at` (clients and tests).
pub fn sign(secret: &[u8], issued_at: i64) -> String {
    let issued = issued_at.to_string();
    let mut mac = match Hmac::<Sha256>::new_from_slice(secret) {
        Ok(m) => m,
        Err(_) => return String::new(),
    };
    mac.update(issued.as_bytes());
    format!("v2.{}.{issued}", hex::encode(mac.finalize().into_bytes()))
}

/// The `authorization` header value for a fresh token.
pub fn bearer(secret: &str) -> String {
    format!("Bearer {}", sign(secret.as_bytes(), now()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v2_tokens() {
        let s = b"secret";
        let t = format!("Bearer {}", sign(s, 1000));
        assert!(check(s, Some(&t), 1010).is_ok());
        assert_eq!(
            check(s, Some(&t), 1100).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            check(b"other", Some(&t), 1000).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(
            check(s, None, 1000).unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
    }
}
