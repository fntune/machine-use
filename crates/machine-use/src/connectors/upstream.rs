use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use mu_core::{
    error::{Error, Result},
    interface::*,
    model::*,
    observation::Observations,
};
use rmcp::{
    ServiceExt,
    model::{CallToolRequestParams, CallToolResponse},
    service::{RoleClient, RunningService},
    transport::{
        StreamableHttpClientTransport, TokioChildProcess,
        streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResourceFeed {
    pub uri: String,
    pub topic: String,
    pub interval_ms: u64,
    #[serde(default)]
    pub critical: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UpstreamConfig {
    pub url: Option<String>,
    pub program: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    pub token_env: Option<String>,
    pub compatibility: String,
    #[serde(default)]
    pub effects: BTreeMap<String, Effect>,
    #[serde(default)]
    pub limits: BTreeMap<String, Value>,
    #[serde(default)]
    pub stops: BTreeMap<String, StopKind>,
    #[serde(default)]
    pub verified_tools: Vec<String>,
    #[serde(default)]
    pub observations: Vec<ResourceFeed>,
}

pub struct Upstream {
    service: Mutex<Option<Arc<RunningService<RoleClient, ()>>>>,
    config: UpstreamConfig,
}

impl Upstream {
    pub async fn connect(config: UpstreamConfig) -> Result<Self> {
        if config.compatibility.is_empty()
            || config.observations.iter().any(|feed| feed.interval_ms < 20)
        {
            return Err(Error::Invalid(
                "upstream needs compatibility and observation intervals of at least 20 ms".into(),
            ));
        }
        match (&config.url, &config.program) {
            (Some(url), None) => {
                let url =
                    reqwest::Url::parse(url).map_err(|error| Error::Invalid(error.to_string()))?;
                if !matches!(url.scheme(), "http" | "https")
                    || !url.username().is_empty()
                    || url.password().is_some()
                {
                    return Err(Error::Invalid(
                        "upstream requires an HTTP(S) URL without embedded credentials".into(),
                    ));
                }
            }
            (None, Some(program)) if !program.is_empty() => {}
            _ => {
                return Err(Error::Invalid(
                    "upstream requires exactly one of url or program".into(),
                ));
            }
        }
        Ok(Self {
            service: Mutex::new(None),
            config,
        })
    }

    async fn service(&self) -> Result<Arc<RunningService<RoleClient, ()>>> {
        let mut cached = self.service.lock().await;
        if let Some(service) = cached.as_ref().filter(|service| !service.is_closed()) {
            return Ok(service.clone());
        }
        let connecting = async {
            match (&self.config.url, &self.config.program) {
                (Some(url), None) => {
                    let mut transport_config =
                        StreamableHttpClientTransportConfig::with_uri(url.clone())
                            .max_concurrent_requests(32)
                            .reinit_on_expired_session(false);
                    if let Some(variable) = &self.config.token_env {
                        transport_config = transport_config.auth_header(
                            std::env::var(variable).map_err(|_| {
                                Error::Invalid(format!("missing environment variable {variable}"))
                            })?,
                        );
                    }
                    ().serve(StreamableHttpClientTransport::with_client(
                        reqwest::Client::builder()
                            .connect_timeout(Duration::from_secs(5))
                            .build()
                            .map_err(|error| Error::Backend(error.to_string()))?,
                        transport_config,
                    ))
                    .await
                    .map_err(|e| Error::Unavailable(e.to_string()))
                }
                (None, Some(program)) => {
                    let mut command = Command::new(program);
                    command.args(&self.config.args).kill_on_drop(true);
                    if let Some(cwd) = &self.config.cwd {
                        command.current_dir(cwd);
                    }
                    ().serve(TokioChildProcess::new(command)?)
                        .await
                        .map_err(|e| Error::Unavailable(e.to_string()))
                }
                _ => Err(Error::Invalid(
                    "upstream requires exactly one of url or program".into(),
                )),
            }
        };
        let service = Arc::new(
            tokio::time::timeout(Duration::from_secs(10), connecting)
                .await
                .map_err(|_| Error::Unavailable("upstream initialization timed out".into()))??,
        );
        *cached = Some(service.clone());
        Ok(service)
    }

    async fn invalidate(&self, failed: &Arc<RunningService<RoleClient, ()>>) {
        let mut cached = self.service.lock().await;
        if cached
            .as_ref()
            .is_some_and(|service| Arc::ptr_eq(service, failed))
            && let Some(service) = cached.take()
        {
            service.cancellation_token().cancel();
        }
    }
}

#[async_trait]
impl Connector for Upstream {
    fn kind(&self) -> &str {
        "mcp"
    }
    async fn discover(&self) -> Result<Report> {
        let service = self.service().await?;
        let tools =
            match tokio::time::timeout(Duration::from_secs(10), service.list_all_tools()).await {
                Ok(Ok(tools)) => tools,
                result => {
                    self.invalidate(&service).await;
                    return Err(Error::Unavailable(format!(
                        "upstream discovery failed: {result:?}"
                    )));
                }
            };
        let capabilities = tools.into_iter().map(|tool| {
            let name = tool.name.to_string();
            let mut input = Value::Object((*tool.input_schema).clone());
            if let Some(limits) = self.config.limits.get(&name) { input = json!({"allOf":[input,limits]}); }
            let effect = self.config.effects.get(&name).cloned().unwrap_or(Effect::Unknown);
            Capability { key:name.clone(), description:"Operation reported by the upstream MCP connector. Inspect evidence for its untrusted device description.".into(),
                kind: if effect == Effect::Observe { CapabilityKind::PropertyRead } else { CapabilityKind::Action },
                input_schema:input,output_schema:tool.output_schema.map_or(json!({}), |schema| Value::Object((*schema).clone())),
                effect,origin:Origin::Device,evidence:vec![Evidence { source:"upstream MCP tools/list".into(),artifact:None,note:tool.description.map_or(String::new(),|value| value.to_string()) }],
                units:BTreeMap::new(),coordinates:BTreeMap::new(),calibrations:vec![],stop:self.config.stops.get(&name).cloned(),cancellation:false }
        }).collect();
        Ok(Report {
            identity: BTreeMap::from([("protocol".into(), "MCP".into())]),
            compatibility: self.config.compatibility.clone(),
            capabilities,
        })
    }
    async fn validate(&self, _key: &str, _input: &Value) -> Result<()> {
        Ok(())
    }
    async fn execute(&self, key: &str, input: Value, context: Context) -> Result<Outcome> {
        let arguments = input
            .as_object()
            .cloned()
            .ok_or_else(|| Error::Invalid("upstream tool input must be an object".into()))?;
        let started = std::time::Instant::now();
        let service = self.service().await?;
        let response = service
            .call_tool_once(CallToolRequestParams::new(key.to_owned()).with_arguments(arguments))
            .await;
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                self.invalidate(&service).await;
                return Err(Error::Unavailable(error.to_string()));
            }
        };
        let round_trip_ms = started.elapsed().as_millis() as u64;
        let CallToolResponse::Complete(result) = response else {
            return Ok(Outcome {
                state: State::Paused,
                ..Outcome::acknowledged(
                    json!({"reason":"upstream requires a continuation; no action is replayed"}),
                )
            });
        };
        let mut content = serde_json::to_value(&result.content)?;
        let mut media = Vec::new();
        if let Some(blocks) = content.as_array_mut() {
            for block in blocks {
                let kind = block
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                if matches!(kind.as_str(), "image" | "audio") {
                    let data = block.get("data").and_then(Value::as_str).ok_or_else(|| {
                        Error::Backend("upstream media is missing base64 data".into())
                    })?;
                    if data.len() > 24 * 1024 * 1024 {
                        return Err(Error::Backend(
                            "upstream media exceeds 24 MiB encoded".into(),
                        ));
                    }
                    let bytes = STANDARD
                        .decode(data)
                        .map_err(|error| Error::Backend(error.to_string()))?;
                    let mime = block
                        .get("mimeType")
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            Error::Backend("upstream media is missing mimeType".into())
                        })?;
                    let artifact = context
                        .store
                        .artifact(
                            &bytes,
                            mime.into(),
                            Some(context.operation),
                            vec![],
                            json!({"source":"upstream_mcp","kind":kind}),
                        )
                        .await?;
                    media.push(artifact.id);
                    *block = json!({"type":kind,"artifact":artifact.id,"mimeType":mime});
                }
            }
        }
        let artifact = context
            .store
            .artifact(
                &serde_json::to_vec(&content)?,
                "application/json".into(),
                Some(context.operation),
                vec![],
                json!({"source":"upstream_mcp"}),
            )
            .await?;
        let value = match result.structured_content {
            Some(value) => value,
            None => {
                let text = content
                    .as_array()
                    .and_then(|blocks| blocks.first())
                    .and_then(|block| block.get("text"))
                    .and_then(Value::as_str);
                match text.and_then(|text| serde_json::from_str::<Value>(text).ok()) {
                    Some(value) => value,
                    None => json!({"content_artifact":artifact.id,"media_artifacts":media}),
                }
            }
        };
        let mut outcome = if result.is_error == Some(true) {
            Outcome {
                state: if self.config.effects.get(key) == Some(&Effect::Observe) {
                    State::Failed
                } else {
                    State::Unknown
                },
                ..Outcome::acknowledged(value)
            }
        } else if self.config.effects.get(key) == Some(&Effect::Observe)
            || self.config.verified_tools.iter().any(|tool| tool == key)
        {
            Outcome::completed(value)
        } else {
            Outcome::acknowledged(value)
        };
        outcome.evidence.push(Evidence {
            source: "upstream MCP result".into(),
            artifact: Some(artifact.id),
            note: "content blocks with image and audio bytes stored as artifacts".into(),
        });
        outcome.round_trip_ms = Some(round_trip_ms);
        Ok(outcome)
    }
    async fn watch(
        &self,
        machine: Id,
        observations: Observations,
        cancel: CancellationToken,
    ) -> Result<()> {
        let feeds = self.config.observations.iter().map(|feed| {
            let observations = observations.clone(); let cancel = cancel.clone();
            async move {
                let mut interval = tokio::time::interval(Duration::from_millis(feed.interval_ms));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut previous = None;
                loop {
                    tokio::select! { _ = cancel.cancelled() => return Ok::<_,Error>(()), _ = interval.tick() => {} }
                    let service = self.service().await?;
                    let response = tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        response = tokio::time::timeout(Duration::from_secs(10),service.read_resource(serde_json::from_value(json!({"uri":feed.uri}))?)) => response,
                    };
                    let response = match response { Ok(Ok(response)) => response, result => {self.invalidate(&service).await; return Err(Error::Unavailable(format!("upstream resource read failed: {result:?}")));} };
                    let response = serde_json::to_value(response)?;
                    let text = response["contents"].as_array().and_then(|items| items.first()).and_then(|item| item["text"].as_str()).ok_or_else(|| Error::Invalid("observable MCP resource must contain JSON text".into()))?;
                    let value: Value = serde_json::from_str(text)?;
                    let critical = feed.critical && previous.as_ref() != Some(&value);
                    previous = Some(value.clone());
                    let frame=value.get("frame").filter(|value|!value.is_null()).map(|value|serde_json::from_value(value.clone())).transpose()?;
                    let calibration=value.get("calibration").filter(|value|!value.is_null()).map(|value|serde_json::from_value(value.clone())).transpose()?;
                    observations.publish(Observation { sequence:0,machine,topic:feed.topic.clone(),captured_at:value.get("captured_at").and_then(Value::as_u64).unwrap_or_else(now),received_at:now(),frame,calibration,value,critical }).await?;
                }
            }
        });
        futures::future::try_join_all(feeds).await?;
        cancel.cancelled().await;
        Ok(())
    }
}
