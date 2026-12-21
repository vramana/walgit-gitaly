//! Generated Gitaly protocol types, servers and clients.
//!
//! The `.proto` files live in `proto/gitaly` and are pinned to the Gitaly release named in
//! `proto/gitaly/VERSION`. Refresh them with `scripts/update-gitaly-proto.sh`.

#[allow(clippy::all, clippy::pedantic, missing_docs)]
pub mod gitaly {
    tonic::include_proto!("gitaly");
}

pub use gitaly::*;

/// The Gitaly release these bindings were generated from.
pub const GITALY_PROTO_VERSION: &str = include_str!("../../../proto/gitaly/VERSION");
