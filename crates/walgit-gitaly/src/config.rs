use std::net::SocketAddr;
use std::path::Path;

use anyhow::{Context, bail};
use serde::Deserialize;

/// Server configuration, loaded from TOML (see `walgit-gitaly.example.toml`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// TCP address GitLab connects to (`tcp://host:port` in `gitlab.rb`).
    pub listen_addr: SocketAddr,
    /// This server's identity: recorded as the writer in every manifest and lease it writes,
    /// and embedded in the quarantine tokens it hands GitLab. Unique per running instance.
    pub instance_name: String,
    /// How callers authenticate. Required: there is no implicit "open" mode.
    pub auth: AuthConfig,
    /// What decides whether a ref change is allowed. Required: there is no implicit allow-all.
    pub hooks: HooksConfig,
    /// The subprocess environment (git binary, PATH, scratch dir).
    pub process: crate::exec::ProcessConfig,
    /// `tracing` filter, e.g. `info,walgit_gitaly=debug`. (`RUST_LOG` is not read.)
    #[serde(default = "default_log_filter")]
    pub log_filter: String,
    /// Gitaly storages this server owns. Names must match `repositories_storages` in `gitlab.rb`.
    #[serde(rename = "storage")]
    pub storages: Vec<StorageConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthConfig {
    /// Gitaly v2 tokens signed with `token` (`gitaly_token` in `gitlab.rb`).
    Token { token: String },
    /// No authentication (tests, or a trusted private network you have decided to trust).
    None,
}

fn default_log_filter() -> String {
    "info,tower_http=debug".to_owned()
}

impl AuthConfig {
    pub fn token(&self) -> Option<&str> {
        match self {
            Self::Token { token } => Some(token),
            Self::None => None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum HooksConfig {
    /// GitLab's internal API decides (`/allowed`, `/pre_receive`, `/post_receive`).
    Gitlab(GitlabConfig),
    /// Every ref change is allowed and post-receive is skipped. Never for a real GitLab.
    AllowAll,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitlabConfig {
    /// e.g. `http://127.0.0.1:8080` or `https://code.example.com`.
    pub url: String,
    /// Path to GitLab's `.gitlab_shell_secret`.
    pub secret_file: std::path::PathBuf,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub name: String,
    /// walgit engine settings for this storage (a `walgit.toml` document: `[store]`, `[cache]`,
    /// `[wal]`, ...). Each storage is one walgit store; give storages distinct buckets or
    /// `store.prefix` values and distinct `cache.dir`s.
    #[serde(default)]
    pub walgit: toml::Table,
}

impl StorageConfig {
    /// The walgit engine config, exactly as written in this file. Unlike `walgit.toml`,
    /// `WALGIT__*` environment overrides are *not* applied.
    pub fn walgit_config(&self) -> anyhow::Result<walgit_config::Config> {
        let cfg: walgit_config::Config = self
            .walgit
            .clone()
            .try_into()
            .with_context(|| format!("storage {:?}: walgit config", self.name))?;
        cfg.validate()
            .with_context(|| format!("storage {:?}: walgit config", self.name))?;
        Ok(cfg)
    }
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let config: Self =
            toml::from_str(&raw).with_context(|| format!("parsing config {}", path.display()))?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if self.storages.is_empty() {
            bail!("at least one [[storage]] is required");
        }
        let mut names: Vec<&str> = self.storages.iter().map(|s| s.name.as_str()).collect();
        names.sort_unstable();
        if names.windows(2).any(|pair| pair.first() == pair.last()) {
            bail!("storage names must be unique");
        }
        if self.instance_name.is_empty()
            || !self
                .instance_name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
        {
            bail!("instance_name must be non-empty ASCII [A-Za-z0-9._-]");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
listen_addr = "127.0.0.1:8075"
instance_name = "a"
[auth]
mode = "none"
[hooks]
mode = "allow_all"
[process]
scratch_dir = "/tmp/x"
[[storage]]
name = "default"
"#;

    #[test]
    fn example_config_parses() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../walgit-gitaly.example.toml");
        let cfg = Config::load(&path).unwrap();
        assert_eq!(cfg.auth.token(), Some("change-me"));
        assert!(matches!(cfg.hooks, HooksConfig::Gitlab(_)));
        let walgit = cfg.storages[0].walgit_config().unwrap();
        assert_eq!(walgit.store.bucket, "gitlab-repositories");
    }

    #[test]
    fn no_implicit_defaults_for_auth_hooks_process() {
        let cfg: Config = toml::from_str(MINIMAL).unwrap();
        assert!(cfg.auth.token().is_none());
        for section in [
            "[auth]\nmode = \"none\"\n",
            "[hooks]\nmode = \"allow_all\"\n",
        ] {
            let without = MINIMAL.replace(section, "");
            assert!(
                toml::from_str::<Config>(&without).is_err(),
                "{section} must be required"
            );
        }
        let without = MINIMAL.replace("[process]\nscratch_dir = \"/tmp/x\"\n", "");
        assert!(toml::from_str::<Config>(&without).is_err());
    }

    #[test]
    fn walgit_env_overrides_are_ignored() {
        let mut table = toml::Table::new();
        table.insert(
            "store".into(),
            toml::Value::Table(toml::toml! { bucket = "from-file" }),
        );
        let sc = StorageConfig {
            name: "s".into(),
            walgit: table,
        };
        // Config::parse would apply WALGIT__STORE__BUCKET; walgit_config must not.
        let cfg = sc.walgit_config().unwrap();
        assert_eq!(cfg.store.bucket, "from-file");
    }
}
