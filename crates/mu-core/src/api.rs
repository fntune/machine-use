use std::collections::BTreeMap;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    error::{Error, Result},
    model::*,
};

fn deadline_default() -> u64 {
    30000
}
fn limit_default() -> u32 {
    100
}

#[derive(Clone, Debug, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "method",
    content = "params",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Request {
    Machines {},
    MachineCreate {
        name: String,
        id: Option<Id>,
    },
    Connections {},
    Discover {
        connector: Id,
    },
    Definitions {
        machine: Option<Id>,
    },
    DefinitionGet {
        reference: Version,
    },
    DefinitionCreate {
        base: Version,
        name: String,
        input_schema: Value,
        arguments: BTreeMap<String, Argument>,
        evidence: Vec<Evidence>,
    },
    DefinitionPublish {
        reference: Version,
        test_operation: Id,
    },
    DefinitionRevise {
        reference: Version,
        input_schema: Value,
        arguments: BTreeMap<String, Argument>,
        evidence: Vec<Evidence>,
    },
    DefinitionClassify {
        reference: Version,
        effect: Effect,
        evidence: Vec<Evidence>,
    },
    Invoke {
        definition: Version,
        input: Value,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
        #[serde(default)]
        completion: Vec<Condition>,
    },
    Operation {
        id: Id,
    },
    OperationFamily {
        id: Id,
    },
    OperationVerify {
        id: Id,
        conditions: Vec<Condition>,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
    },
    Operations {
        #[serde(default = "limit_default")]
        limit: u32,
    },
    Wait {
        id: Id,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
    },
    Cancel {
        id: Id,
    },
    Resolve {
        id: Id,
        state: State,
        evidence: Vec<Evidence>,
    },
    Approvals {},
    Approve {
        id: Id,
        allow: bool,
        reason: String,
    },
    Grants {},
    GrantCreate {
        grant: Grant,
    },
    GrantRevoke {
        id: Id,
    },
    Observe {
        machine: Id,
        topic: String,
        since: Option<u64>,
        #[serde(default = "limit_default")]
        limit: u32,
    },
    ObserveWait {
        condition: Condition,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
    },
    Sessions {},
    SessionCreate {},
    Execute {
        session: Id,
        code: String,
        #[serde(default)]
        write_machines: Vec<Id>,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
    },
    SessionInterrupt {
        id: Id,
    },
    SessionClose {
        id: Id,
    },
    DataSave {
        session: Id,
        name: String,
        value: Value,
    },
    DataGet {
        session: Id,
        name: String,
    },
    RoutineSave {
        routine: Routine,
    },
    Routines {},
    RoutineGet {
        reference: Version,
    },
    RoutineCurrent {
        id: Id,
    },
    RoutineTest {
        reference: Version,
        input: Value,
        session: Option<Id>,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
    },
    RoutinePublish {
        reference: Version,
        test_operation: Id,
    },
    RoutineRollback {
        reference: Version,
    },
    RoutineInvoke {
        reference: Version,
        input: Value,
        session: Option<Id>,
        #[serde(default = "deadline_default")]
        timeout_ms: u64,
    },
    CalibrationSave {
        calibration: Calibration,
    },
    CalibrationGet {
        reference: Version,
    },
    CalibrationTransform {
        reference: Version,
        point: [f64; 2],
    },
    ArtifactPut {
        mime: String,
        base64: String,
        operation: Option<Id>,
        #[serde(default)]
        derived_from: Vec<Id>,
        #[serde(default)]
        metadata: Value,
    },
    ArtifactGet {
        id: Id,
        #[serde(default)]
        include_data: bool,
    },
    EventAppend {
        operation: Id,
        kind: String,
        data: Value,
    },
    Events {
        operation: Option<Id>,
        #[serde(default)]
        since: u64,
        #[serde(default = "limit_default")]
        limit: u32,
    },
    ViewPublish {
        view: View,
    },
    Views {},
    Describe {
        method: Option<String>,
    },
}

pub fn schema(method: Option<&str>) -> Result<Value> {
    let schema = serde_json::to_value(schemars::schema_for!(Request))?;
    let Some(method) = method else {
        return Ok(
            serde_json::json!({"methods": schema["oneOf"].as_array().into_iter().flatten()
            .filter_map(|variant| variant["properties"]["method"]["const"].as_str())
            .collect::<Vec<_>>() }),
        );
    };
    let mut selected = schema["oneOf"]
        .as_array()
        .and_then(|variants| {
            variants
                .iter()
                .find(|variant| variant["properties"]["method"]["const"] == method)
        })
        .cloned()
        .ok_or_else(|| Error::Unsupported(format!("method {method}")))?;
    let mut needed = BTreeMap::new();
    fn collect(value: &Value, definitions: &Value, needed: &mut BTreeMap<String, Value>) {
        match value {
            Value::Object(values) => {
                if let Some(name) = values
                    .get("$ref")
                    .and_then(Value::as_str)
                    .and_then(|v| v.strip_prefix("#/$defs/"))
                    && !needed.contains_key(name)
                    && let Some(definition) = definitions.get(name)
                {
                    needed.insert(name.into(), definition.clone());
                    collect(definition, definitions, needed);
                }
                for value in values.values() {
                    collect(value, definitions, needed);
                }
            }
            Value::Array(values) => {
                for value in values {
                    collect(value, definitions, needed);
                }
            }
            _ => {}
        }
    }
    collect(&selected, &schema["$defs"], &mut needed);
    selected["$defs"] = serde_json::to_value(needed)?;
    Ok(selected)
}
