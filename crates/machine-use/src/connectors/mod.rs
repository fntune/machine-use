pub mod ble;
pub mod pikvm;
pub mod simulator;
pub mod ssh;
pub mod upstream;

use mu_core::{
    error::{Error, Result},
    model::*,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub fn capability(
    key: &str,
    description: &str,
    effect: Effect,
    properties: Value,
    required: &[&str],
) -> Capability {
    Capability {
        key: key.into(),
        description: description.into(),
        kind: if effect == Effect::Observe {
            CapabilityKind::PropertyRead
        } else {
            CapabilityKind::Action
        },
        input_schema: json!({"type":"object","properties":properties,"required":required,"additionalProperties":false}),
        output_schema: json!({"type":"object"}),
        effect,
        origin: Origin::Connector,
        evidence: vec![],
        units: BTreeMap::new(),
        coordinates: BTreeMap::new(),
        calibrations: vec![],
        stop: None,
        cancellation: false,
    }
}

pub fn number(value: &Value, field: &str) -> Result<f64> {
    value
        .get(field)
        .and_then(Value::as_f64)
        .ok_or_else(|| Error::Invalid(format!("{field} must be a number")))
}

pub fn string<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::Invalid(format!("{field} must be a string")))
}
