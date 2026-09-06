use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{error::Result, model::*, observation::Observations, store::Store};

#[derive(Clone)]
pub struct Context {
    pub operation: Id,
    pub root: Id,
    pub machine: Id,
    pub deadline: u64,
    pub cancellation: CancellationToken,
    pub store: Store,
    pub observations: Observations,
}

impl Context {
    pub async fn progress(&self, value: Value) -> Result<()> {
        self.store
            .event(Some(self.operation), "progress", value)
            .await?;
        Ok(())
    }

    pub async fn observe(&self, topic: &str, value: Value, critical: bool) -> Result<Observation> {
        self.observations
            .publish(Observation {
                sequence: 0,
                machine: self.machine,
                topic: topic.into(),
                captured_at: now(),
                received_at: now(),
                frame: None,
                calibration: None,
                value,
                critical,
            })
            .await
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Report {
    pub identity: BTreeMap<String, String>,
    pub compatibility: String,
    pub capabilities: Vec<Capability>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiscoveryReport {
    pub report: Report,
    pub complete: bool,
    pub limitations: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscoveryStage {
    Attachment,
    Identification,
    Enumeration,
    Enrichment,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Outcome {
    pub state: State,
    pub value: Value,
    pub evidence: Vec<Evidence>,
    pub network_ms: Option<u64>,
    #[serde(default)]
    pub round_trip_ms: Option<u64>,
    pub device_ms: Option<u64>,
}

impl Outcome {
    pub fn completed(value: Value) -> Self {
        Self {
            state: State::Completed,
            value,
            evidence: vec![],
            network_ms: None,
            round_trip_ms: None,
            device_ms: None,
        }
    }
    pub fn acknowledged(value: Value) -> Self {
        Self {
            state: State::Acknowledged,
            ..Self::completed(value)
        }
    }
}

#[async_trait]
pub trait Connector: Send + Sync {
    fn kind(&self) -> &str;
    async fn attach(&self) -> Result<()> {
        Ok(())
    }
    async fn identify(&self) -> Result<BTreeMap<String, String>> {
        Ok(BTreeMap::new())
    }
    async fn discover(&self) -> Result<Report>;
    async fn enumerate(&self) -> Result<DiscoveryReport> {
        Ok(DiscoveryReport {
            report: self.discover().await?,
            complete: true,
            limitations: vec![],
        })
    }
    async fn enrich(&self, _report: &mut DiscoveryReport) -> Result<()> {
        Ok(())
    }
    async fn validate(&self, key: &str, input: &Value) -> Result<()>;
    async fn execute(&self, key: &str, input: Value, context: Context) -> Result<Outcome>;
    async fn cancel(&self, _operation: Id) -> Result<()> {
        Err(crate::error::Error::Unsupported(
            "connector cancellation".into(),
        ))
    }
    async fn watch(
        &self,
        _machine: Id,
        _observations: Observations,
        cancel: CancellationToken,
    ) -> Result<()> {
        cancel.cancelled().await;
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct KernelOutput {
    pub outputs: Vec<Value>,
    pub result: Option<Value>,
    pub error: Option<String>,
}

#[async_trait]
pub trait ExecutionBackend: Send + Sync {
    fn name(&self) -> &str;
    async fn create(&self, session: Id, actor: &str) -> Result<String>;
    async fn execute(&self, kernel: &str, source: &str, context: Context) -> Result<KernelOutput>;
    async fn interrupt(&self, kernel: &str) -> Result<()>;
    async fn close(&self, kernel: &str) -> Result<()>;
}

#[derive(Clone, Debug)]
pub enum PolicyDecision {
    Allow,
    Confirm(String),
    Deny(String),
    Abstain,
}

#[async_trait]
pub trait Hook: Send + Sync {
    async fn discovery_stage(
        &self,
        _machine: Id,
        _connector: Id,
        _stage: &DiscoveryStage,
    ) -> Result<()> {
        Ok(())
    }
    async fn discovery(&self, _machine: Id, _report: &Report) -> Result<()> {
        Ok(())
    }
    async fn connection(&self, _connection: &Connection) -> Result<()> {
        Ok(())
    }
    async fn before(&self, _operation: &Operation) -> Result<()> {
        Ok(())
    }
    async fn after(&self, _operation: &Operation) -> Result<()> {
        Ok(())
    }
    async fn policy(
        &self,
        _principal: &Principal,
        _operation: &Operation,
    ) -> Result<PolicyDecision> {
        Ok(PolicyDecision::Abstain)
    }
}

pub type SharedConnector = Arc<dyn Connector>;
