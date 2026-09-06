use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use mu_core::{
    controller::Controller,
    error::{Error, Result},
    interface::SharedConnector,
    model::*,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    connectors::{
        ble::{Ble, BleConfig},
        pikvm::{Pikvm, PikvmConfig},
        simulator::Simulator,
        ssh::{Ssh, SshConfig},
        upstream::{Upstream, UpstreamConfig},
    },
    jupyter::JupyterConfig,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MachineConfig {
    pub id: Id,
    pub name: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConnectorConfig {
    pub id: Id,
    pub machine: Id,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub settings: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub listen: std::net::SocketAddr,
    pub public_url: Option<String>,
    pub state_dir: PathBuf,
    pub queue_capacity: usize,
    pub observation_capacity: usize,
    pub jupyter: Option<JupyterConfig>,
    #[serde(default)]
    pub expose_capabilities: bool,
    #[serde(default)]
    pub machines: Vec<MachineConfig>,
    #[serde(default)]
    pub connectors: Vec<ConnectorConfig>,
}

impl Config {
    pub async fn read(path: &Path) -> anyhow::Result<Self> {
        let mut config: Self = toml::from_str(&tokio::fs::read_to_string(path).await?)?;
        let absolute = tokio::fs::canonicalize(path).await?;
        let parent = absolute.parent().unwrap_or(Path::new("."));
        if config.state_dir.is_relative() {
            config.state_dir = parent.join(&config.state_dir);
        }
        if let Some(url) = &config.public_url {
            let url = reqwest::Url::parse(url)?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
                || url.path() != "/"
                || url.query().is_some()
                || url.fragment().is_some()
            {
                anyhow::bail!(
                    "public_url must be an HTTP(S) origin without credentials, path, query, or fragment"
                );
            }
            config.public_url = Some(url.origin().ascii_serialization());
        }
        if let Some(jupyter) = &mut config.jupyter {
            if let Some(path) = &mut jupyter.sdk_path
                && path.is_relative()
            {
                *path = parent.join(&path);
            }
            if jupyter.python.is_relative() && jupyter.python.components().count() > 1 {
                jupyter.python = parent.join(&jupyter.python);
            }
        }
        for connector in &mut config.connectors {
            let paths: &[&str] = match connector.kind.as_str() {
                "ssh" => &["identity_file", "known_hosts"],
                "pikvm" => &["ca_file"],
                "mcp" => &["cwd"],
                _ => &[],
            };
            for key in paths {
                if let Some(value) = connector.settings.get_mut(*key)
                    && let Some(path) = value.as_str().map(PathBuf::from)
                    && path.is_relative()
                {
                    *value = serde_json::to_value(parent.join(path))?;
                }
            }
            if connector.kind == "mcp" && connector.settings.get("program").is_some() {
                if connector.settings.get("cwd").is_none() {
                    connector.settings["cwd"] = serde_json::to_value(parent)?;
                }
                if let Some(program) = connector.settings.get_mut("program")
                    && let Some(path) = program.as_str().map(PathBuf::from)
                    && path.is_relative()
                    && path.components().count() > 1
                {
                    *program = serde_json::to_value(parent.join(path))?;
                }
            }
        }
        Ok(config)
    }

    pub fn example(state_dir: PathBuf) -> Self {
        let machine = Id::new_v4();
        Self {
            listen: std::net::SocketAddr::from(([127, 0, 0, 1], 7331)),
            public_url: None,
            state_dir,
            queue_capacity: 128,
            observation_capacity: 256,
            jupyter: None,
            expose_capabilities: false,
            machines: vec![MachineConfig {
                id: machine,
                name: "simulated-lab".into(),
            }],
            connectors: vec![ConnectorConfig {
                id: Id::new_v4(),
                machine,
                kind: "simulator".into(),
                settings: Value::Null,
            }],
        }
    }

    pub async fn attach(&self, controller: &Controller) -> Result<()> {
        for machine in &self.machines {
            match controller
                .store()
                .get::<Machine>(&machine.id.to_string())
                .await
            {
                Ok(_) => {}
                Err(Error::NotFound(_)) => {
                    controller
                        .machine(machine.name.clone(), Some(machine.id))
                        .await?;
                }
                Err(error) => return Err(error),
            }
        }
        for connection in &self.connectors {
            let connector: SharedConnector = match connection.kind.as_str() {
                "simulator" => Arc::new(Simulator::new()),
                "pikvm" => Arc::new(
                    Pikvm::new(serde_json::from_value::<PikvmConfig>(
                        connection.settings.clone(),
                    )?)
                    .await?,
                ),
                "ssh" => Arc::new(Ssh::new(serde_json::from_value::<SshConfig>(
                    connection.settings.clone(),
                )?)?),
                "ble" => Arc::new(Ble::new(serde_json::from_value::<BleConfig>(
                    connection.settings.clone(),
                )?)?),
                "mcp" => Arc::new(
                    Upstream::connect(serde_json::from_value::<UpstreamConfig>(
                        connection.settings.clone(),
                    )?)
                    .await?,
                ),
                _ => {
                    return Err(Error::Unsupported(format!(
                        "connector kind {}; implement it through MCP or register a native connector",
                        connection.kind
                    )));
                }
            };
            if let Err(error) = controller
                .attach(connection.machine, connection.id, connector)
                .await
            {
                if matches!(error, Error::Unavailable(_)) {
                    tracing::warn!(connector=%connection.id,%error,"connector is unavailable");
                } else {
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}
