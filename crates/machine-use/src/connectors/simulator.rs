use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use mu_core::{
    error::{Error, Result},
    interface::*,
    model::*,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::{capability, number};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LabState {
    pub x: f64,
    pub y: f64,
    pub gripped: bool,
    pub focus: f64,
    pub rate: f64,
    pub target: [f64; 2],
    pub visible: bool,
    pub stale_ms: u64,
}

impl Default for LabState {
    fn default() -> Self {
        Self {
            x: 0.,
            y: 0.,
            gripped: false,
            focus: 0.,
            rate: 0.,
            target: [12., 8.],
            visible: true,
            stale_ms: 0,
        }
    }
}

#[derive(Clone, Default)]
pub struct Simulator {
    pub state: Arc<Mutex<LabState>>,
    pub dispatches: Arc<AtomicU64>,
    pub reject: Arc<AtomicBool>,
    pub disconnect_after: Arc<AtomicBool>,
    pub acknowledge: Arc<AtomicBool>,
    active: Arc<Mutex<BTreeMap<Id, CancellationToken>>>,
}

impl Simulator {
    pub fn new() -> Self {
        Self::default()
    }

    async fn image(&self, context: &Context) -> Result<Value> {
        let state = self.state.lock().await.clone();
        let (width, height) = (160usize, 120usize);
        let mut pixels = vec![20u8; width * height * 3];
        let x = 80. + (state.target[0] - state.x) * 2.;
        let y = 60. + (state.target[1] - state.y) * 2.;
        if state.visible {
            for row in 0..height {
                for col in 0..width {
                    if (col as f64 - x).powi(2) + (row as f64 - y).powi(2) <= 25. {
                        let offset = (row * width + col) * 3;
                        pixels[offset..offset + 3].copy_from_slice(&[245, 40, 40]);
                    }
                }
            }
        }
        let mut bytes = vec![];
        {
            let mut encoder = png::Encoder::new(&mut bytes, width as u32, height as u32);
            encoder.set_color(png::ColorType::Rgb);
            encoder.set_depth(png::BitDepth::Eight);
            let mut writer = encoder
                .write_header()
                .map_err(|e| Error::Backend(e.to_string()))?;
            writer
                .write_image_data(&pixels)
                .map_err(|e| Error::Backend(e.to_string()))?;
        }
        let captured_at = now().saturating_sub(state.stale_ms);
        let artifact = context
            .store
            .artifact(
                &bytes,
                "image/png".into(),
                Some(context.operation),
                vec![],
                json!({"simulation":true,"captured_at":captured_at,"width":width,"height":height}),
            )
            .await?;
        let value = json!({"artifact":artifact.id,"captured_at":captured_at,"width":width,"height":height,"frame":Id::new_v4()});
        context
            .observations
            .publish(Observation {
                sequence: 0,
                machine: context.machine,
                topic: "camera".into(),
                captured_at,
                received_at: now(),
                frame: Some(artifact.id),
                calibration: None,
                value: value.clone(),
                critical: false,
            })
            .await?;
        Ok(value)
    }
}

#[async_trait]
impl Connector for Simulator {
    fn kind(&self) -> &str {
        "simulator"
    }

    async fn discover(&self) -> Result<Report> {
        let mut motion = capability(
            "move",
            "Move the simulated stage inside the circular workspace of radius 100 mm.",
            Effect::Actuate,
            json!({"x":{"type":"number","minimum":-100,"maximum":100},"y":{"type":"number","minimum":-100,"maximum":100},"duration_ms":{"type":"integer","minimum":0,"maximum":10000,"default":0}}),
            &["x", "y"],
        );
        motion.cancellation = true;
        motion.units = BTreeMap::from([("x".into(), "mm".into()), ("y".into(), "mm".into())]);
        motion.coordinates.insert("position".into(), "stage".into());
        let mut stop = capability(
            "stop",
            "Stop simulated motion and return the measured position.",
            Effect::Actuate,
            json!({}),
            &[],
        );
        stop.stop = Some(StopKind::Stop);
        Ok(Report {
            identity: BTreeMap::from([(
                "model".into(),
                "deterministic laboratory simulator".into(),
            )]),
            compatibility: "simulator-v1-r100-image160x120".into(),
            capabilities: vec![
                capability(
                    "state",
                    "Read simulated stage, gripper, focus and experiment settings.",
                    Effect::Observe,
                    json!({}),
                    &[],
                ),
                motion,
                stop,
                capability(
                    "grip",
                    "Set the simulated gripper.",
                    Effect::Actuate,
                    json!({"closed":{"type":"boolean"}}),
                    &["closed"],
                ),
                capability(
                    "focus",
                    "Set simulated focus in the range 0 to 10.",
                    Effect::Actuate,
                    json!({"level":{"type":"number","minimum":0,"maximum":10}}),
                    &["level"],
                ),
                capability(
                    "rate",
                    "Set simulated transfer rate. Repeated measurements have minimum bubbles at rate 4.",
                    Effect::Configure,
                    json!({"rate":{"type":"number","minimum":0,"maximum":10}}),
                    &["rate"],
                ),
                capability(
                    "measure",
                    "Measure deterministic simulated bubble count and image sharpness.",
                    Effect::Observe,
                    json!({}),
                    &[],
                ),
                capability(
                    "snapshot",
                    "Capture a PNG from the simulated camera. Red pixels identify the moving target.",
                    Effect::Observe,
                    json!({}),
                    &[],
                ),
                capability(
                    "target",
                    "Configure the simulated camera scene and failure conditions.",
                    Effect::Configure,
                    json!({"x":{"type":"number","minimum":-100,"maximum":100},"y":{"type":"number","minimum":-100,"maximum":100},"visible":{"type":"boolean"},"stale_ms":{"type":"integer","minimum":0,"maximum":600000}}),
                    &["x", "y", "visible", "stale_ms"],
                ),
                capability(
                    "unclassified",
                    "A simulated operation whose effects need operator classification.",
                    Effect::Unknown,
                    json!({}),
                    &[],
                ),
            ],
        })
    }

    async fn validate(&self, key: &str, input: &Value) -> Result<()> {
        if self.reject.load(Ordering::SeqCst) {
            return Err(Error::Unavailable(
                "simulated failure before dispatch".into(),
            ));
        }
        if key == "move" && number(input, "x")?.powi(2) + number(input, "y")?.powi(2) > 10000. {
            return Err(Error::Invalid(
                "motion exceeds the circular workspace".into(),
            ));
        }
        Ok(())
    }

    async fn execute(&self, key: &str, input: Value, context: Context) -> Result<Outcome> {
        self.dispatches.fetch_add(1, Ordering::SeqCst);
        let value = match key {
            "state" => serde_json::to_value(self.state.lock().await.clone())?,
            "snapshot" => self.image(&context).await?,
            "move" => {
                let target = [number(&input, "x")?, number(&input, "y")?];
                let duration = input["duration_ms"].as_u64().unwrap_or(0);
                let start = self.state.lock().await.clone();
                self.active
                    .lock()
                    .await
                    .insert(context.operation, context.cancellation.clone());
                let steps = (duration / 20).max(1);
                for step in 1..=steps {
                    if duration > 0 {
                        tokio::select! {
                            _ = context.cancellation.cancelled() => {
                                self.active.lock().await.remove(&context.operation);
                                let value = serde_json::to_value(self.state.lock().await.clone())?;
                                context.observe("pose", value.clone(), true).await?;
                                return Ok(Outcome { state: State::Cancelled, ..Outcome::completed(value) });
                            }
                            _ = tokio::time::sleep(Duration::from_millis(duration/steps)) => {}
                        }
                    }
                    let fraction = step as f64 / steps as f64;
                    let mut state = self.state.lock().await;
                    state.x = start.x + (target[0] - start.x) * fraction;
                    state.y = start.y + (target[1] - start.y) * fraction;
                    let value = serde_json::to_value(&*state)?;
                    drop(state);
                    context.observe("pose", value, step == steps).await?;
                }
                self.active.lock().await.remove(&context.operation);
                serde_json::to_value(self.state.lock().await.clone())?
            }
            "stop" => {
                for cancellation in self.active.lock().await.values() {
                    cancellation.cancel();
                }
                serde_json::to_value(self.state.lock().await.clone())?
            }
            "grip" => {
                let closed = input["closed"]
                    .as_bool()
                    .ok_or_else(|| Error::Invalid("closed must be boolean".into()))?;
                self.state.lock().await.gripped = closed;
                json!({"closed":closed})
            }
            "focus" => {
                let value = number(&input, "level")?;
                self.state.lock().await.focus = value;
                json!({"focus":value})
            }
            "rate" => {
                let value = number(&input, "rate")?;
                self.state.lock().await.rate = value;
                json!({"rate":value})
            }
            "measure" => {
                let state = self.state.lock().await.clone();
                let value = json!({"bubbles":(state.rate-4.).powi(2),"sharpness":1./(1.+(state.focus-6.).powi(2))});
                context.observe("measurement", value.clone(), true).await?;
                value
            }
            "target" => {
                let mut state = self.state.lock().await;
                state.target = [number(&input, "x")?, number(&input, "y")?];
                state.visible = input["visible"]
                    .as_bool()
                    .ok_or_else(|| Error::Invalid("visible must be boolean".into()))?;
                state.stale_ms = input["stale_ms"]
                    .as_u64()
                    .ok_or_else(|| Error::Invalid("stale_ms must be integer".into()))?;
                serde_json::to_value(&*state)?
            }
            "unclassified" => json!({"called":true}),
            _ => return Err(Error::Unsupported(key.into())),
        };
        if self.disconnect_after.swap(false, Ordering::SeqCst) {
            return Err(Error::Unavailable(
                "simulated disconnect after the action".into(),
            ));
        }
        if self.acknowledge.load(Ordering::SeqCst) {
            Ok(Outcome::acknowledged(value))
        } else {
            Ok(Outcome::completed(value))
        }
    }

    async fn cancel(&self, operation: Id) -> Result<()> {
        if let Some(cancel) = self.active.lock().await.get(&operation) {
            cancel.cancel();
        }
        Ok(())
    }
}
