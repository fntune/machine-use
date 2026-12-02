use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub type Id = Uuid;

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub id: Id,
    pub version: u32,
}

impl Version {
    pub fn key(&self) -> String {
        format!("{}@{}", self.id, self.version)
    }
}

pub trait Record: Serialize + serde::de::DeserializeOwned + Send + Sync {
    const KIND: &'static str;
    fn key(&self) -> String;
}

macro_rules! record {
    ($t:ty, $kind:literal, $field:ident) => {
        impl Record for $t {
            const KIND: &'static str = $kind;
            fn key(&self) -> String {
                self.$field.to_string()
            }
        }
    };
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Machine {
    pub id: Id,
    pub name: String,
    pub connectors: Vec<Id>,
    pub created_at: u64,
}
record!(Machine, "machine", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct Evidence {
    pub source: String,
    pub artifact: Option<Id>,
    pub note: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    Connector,
    Device,
    Documentation,
    Catalog,
    Inferred,
    Operator,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityKind {
    PropertyRead,
    PropertyWrite,
    Action,
    Event,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    Observe,
    Configure,
    Actuate,
    Destructive,
    Unknown,
}

impl Effect {
    pub fn writes(&self) -> bool {
        !matches!(self, Self::Observe)
    }

    /// The name this effect serializes to. Agents read the same word in a capability
    /// definition and in the description of the tool that invokes it.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Configure => "configure",
            Self::Actuate => "actuate",
            Self::Destructive => "destructive",
            Self::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for Effect {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.name())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StopKind {
    Cancel,
    Stop,
    EmergencyStop,
    Disconnect,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq)]
pub struct Capability {
    pub key: String,
    pub description: String,
    pub kind: CapabilityKind,
    pub input_schema: Value,
    pub output_schema: Value,
    pub effect: Effect,
    pub origin: Origin,
    #[serde(default)]
    pub evidence: Vec<Evidence>,
    #[serde(default)]
    pub units: BTreeMap<String, String>,
    #[serde(default)]
    pub coordinates: BTreeMap<String, String>,
    #[serde(default)]
    pub calibrations: Vec<Version>,
    pub stop: Option<StopKind>,
    pub cancellation: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Connection {
    pub id: Id,
    pub machine: Id,
    pub kind: String,
    pub identity: BTreeMap<String, String>,
    pub compatibility: String,
    pub available: bool,
    pub reason: Option<String>,
    pub capabilities: BTreeMap<String, Version>,
}
record!(Connection, "connection", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "from", content = "value", rename_all = "snake_case")]
pub enum Argument {
    Input(String),
    Literal(Value),
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Binding {
    pub definition: Version,
    pub arguments: BTreeMap<String, Argument>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Publication {
    Draft,
    Tested,
    Published,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Definition {
    pub reference: Version,
    pub machine: Id,
    pub connector: Id,
    pub compatibility: String,
    pub capability: Capability,
    pub binding: Option<Binding>,
    pub publication: Publication,
}
impl Record for Definition {
    const KIND: &'static str = "definition";
    fn key(&self) -> String {
        self.reference.key()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Classification {
    pub id: Id,
    pub reported: Capability,
    pub compatibility: String,
    pub effect: Effect,
    pub evidence: Vec<Evidence>,
}
record!(Classification, "classification", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Head {
    pub id: Id,
    pub reference: Version,
}
record!(Head, "head", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Principal {
    pub actor: String,
    pub operator: bool,
    pub session: Option<Id>,
    /// The execution that owns a worker call; it must still be active in this session.
    #[serde(default)]
    pub execution: Option<Id>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    PendingApproval,
    Queued,
    Running,
    Acknowledged,
    Completed,
    Failed,
    Unknown,
    Cancelled,
    Paused,
}

#[derive(PartialEq, Eq)]
enum Disposition {
    Unsettled,
    NeedsReconciliation,
    Resolved,
}

impl State {
    fn disposition(&self) -> Disposition {
        match self {
            Self::PendingApproval | Self::Queued | Self::Running => Disposition::Unsettled,
            Self::Acknowledged | Self::Unknown | Self::Paused => Disposition::NeedsReconciliation,
            Self::Completed | Self::Failed | Self::Cancelled => Disposition::Resolved,
        }
    }

    /// Whether the state is neither pending approval, queued, nor running.
    /// A settled outcome may still need reconciliation.
    pub fn settled(&self) -> bool {
        self.disposition() != Disposition::Unsettled
    }

    pub(crate) fn resolved(&self) -> bool {
        self.disposition() == Disposition::Resolved
    }

    pub(crate) fn needs_reconciliation(&self) -> bool {
        self.disposition() == Disposition::NeedsReconciliation
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Task {
    Capability {
        definition: Version,
        input: Value,
        completion: Vec<Condition>,
    },
    Routine {
        routine: Version,
        input: Value,
        session: Option<Id>,
    },
    Code {
        session: Id,
        code: String,
        write_machines: Vec<Id>,
    },
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, JsonSchema)]
pub struct Timings {
    /// Wall time from operation creation to running, including approval and ownership waits.
    pub queue_ms: u64,
    /// Time to acquire or create a routine session; zero for direct capability and code calls.
    pub worker_ms: u64,
    /// Final capability resolution, authorization, dispatch checkpoint, and connector execution.
    /// This includes any network and device time within the connector; it is not additive to them.
    pub dispatch_ms: u64,
    /// Isolated network time, only when the connector can measure it separately from device work.
    pub network_ms: Option<u64>,
    #[serde(default)]
    /// Complete connector request duration, when measured; includes network and remote processing.
    pub round_trip_ms: Option<u64>,
    /// Isolated device execution time, only when the connector provides a separate measurement.
    pub device_ms: Option<u64>,
    /// Completion-condition waits and retention of their supporting observation artifact.
    pub verification_ms: u64,
    /// Time for the final operation checkpoint. Other SQLite writes are not included.
    pub persistence_ms: u64,
    /// Serialized task bytes, excluding subsequent nested requests and binary artifacts.
    pub request_bytes: usize,
    /// Serialized final result bytes, excluding evidence artifacts and protocol framing.
    pub result_bytes: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Operation {
    pub id: Id,
    pub root: Id,
    #[serde(default)]
    pub parent: Option<Id>,
    pub caller: Principal,
    pub authorization: Option<Authorization>,
    pub task: Task,
    pub state: State,
    pub machines: Vec<Id>,
    pub created_at: u64,
    pub updated_at: u64,
    pub deadline: u64,
    pub dispatched: bool,
    pub dispatched_at: Option<u64>,
    pub result: Option<Value>,
    pub error: Option<String>,
    pub evidence: Vec<Evidence>,
    pub timings: Timings,
}
record!(Operation, "operation", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum Authorization {
    Observation,
    TrustedExecution,
    Approval { id: Id },
    Grant { id: Id },
    Root { id: Id },
    Parent { id: Id },
    Extension,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Grant {
    pub id: Id,
    pub actor: String,
    pub routine: Option<Version>,
    pub machines: Vec<Id>,
    pub definitions: Vec<Version>,
    pub input_schema: Value,
    pub expires_at: u64,
    pub revoked: bool,
}
record!(Grant, "grant", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Approval {
    pub id: Id,
    pub operation: Id,
    pub approved: Option<bool>,
    pub reason: String,
    pub decided_by: Option<String>,
    pub expires_at: u64,
}
record!(Approval, "approval", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Changed,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Condition {
    pub machine: Id,
    pub topic: String,
    pub pointer: String,
    pub comparison: Comparison,
    pub value: Value,
    pub max_age_ms: u64,
    pub after: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Observation {
    pub sequence: u64,
    pub machine: Id,
    pub topic: String,
    pub captured_at: u64,
    pub received_at: u64,
    pub frame: Option<Id>,
    pub calibration: Option<Version>,
    pub value: Value,
    pub critical: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct ObservationPage {
    pub observations: Vec<Observation>,
    pub cursor: u64,
    pub gap: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Calibration {
    pub reference: Version,
    pub camera: Id,
    pub machine: Id,
    pub source_frame: String,
    pub target_frame: String,
    pub affine: [f64; 6],
    pub compatibility: BTreeMap<Id, String>,
    pub evidence: Vec<Evidence>,
}
impl Record for Calibration {
    const KIND: &'static str = "calibration";
    fn key(&self) -> String {
        self.reference.key()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Routine {
    pub reference: Version,
    pub name: String,
    pub source: String,
    pub input_schema: Value,
    pub output_schema: Value,
    pub requirements: Vec<Version>,
    pub write_machines: Vec<Id>,
    pub preconditions: Vec<Condition>,
    pub completion: Vec<Condition>,
    pub calibrations: Vec<Version>,
    pub publication: Publication,
    pub evidence: Vec<Evidence>,
}
impl Record for Routine {
    const KIND: &'static str = "routine";
    fn key(&self) -> String {
        self.reference.key()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Ready,
    Busy,
    Lost,
    Closed,
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Session {
    pub id: Id,
    pub actor: String,
    pub backend: String,
    pub kernel: String,
    pub state: SessionState,
    pub created_at: u64,
}
record!(Session, "session", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct SavedData {
    pub session: Id,
    pub name: String,
    pub value: Value,
}
impl Record for SavedData {
    const KIND: &'static str = "saved_data";
    fn key(&self) -> String {
        format!("{}:{}", self.session, self.name)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Artifact {
    pub id: Id,
    pub sha256: String,
    pub mime: String,
    pub size: usize,
    pub operation: Option<Id>,
    pub derived_from: Vec<Id>,
    pub metadata: Value,
}
record!(Artifact, "artifact", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct View {
    pub id: Id,
    pub title: String,
    pub operation: Id,
    pub assets: BTreeMap<String, Id>,
    pub machines: Vec<Id>,
    pub controls: Vec<Version>,
}
record!(View, "view", id);

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
pub struct Event {
    pub sequence: u64,
    pub timestamp: u64,
    pub operation: Option<Id>,
    pub kind: String,
    pub data: Value,
}

#[cfg(test)]
mod tests {
    use super::State;

    #[test]
    fn operation_states_distinguish_settlement_and_resolution() {
        for (state, settled, resolved, needs_reconciliation) in [
            (State::PendingApproval, false, false, false),
            (State::Queued, false, false, false),
            (State::Running, false, false, false),
            (State::Acknowledged, true, false, true),
            (State::Unknown, true, false, true),
            (State::Paused, true, false, true),
            (State::Completed, true, true, false),
            (State::Failed, true, true, false),
            (State::Cancelled, true, true, false),
        ] {
            assert_eq!(state.settled(), settled, "settlement: {state:?}");
            assert_eq!(state.resolved(), resolved, "resolution: {state:?}");
            assert_eq!(
                state.needs_reconciliation(),
                needs_reconciliation,
                "reconciliation: {state:?}"
            );
        }
    }
}
