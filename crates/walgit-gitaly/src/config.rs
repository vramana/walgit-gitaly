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
    /// Shared secret GitLab sends with every call (`gitaly_token` in `gitlab.rb`).
    /// Not enforced yet; see docs/PLAN.md.
    #[serde(default)]
    pub auth_token: Option<String>,
    /// Gitaly storages this server owns. Names must match `repositories_storages` in `gitlab.rb`.
    #[serde(rename = "storage")]
    pub storages: Vec<StorageConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub name: String,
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
        Ok(())
    }
}
