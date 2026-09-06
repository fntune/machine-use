use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use mu_core::{
    error::{Error, Result},
    interface::*,
    model::*,
    observation::Observations,
};
use reqwest::{Client, Method, Url};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{capability, string};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PikvmConfig {
    pub url: String,
    pub username_env: String,
    pub password_env: String,
    pub ca_file: Option<PathBuf>,
    pub compatibility: String,
}

pub struct Pikvm {
    client: Client,
    base: Url,
    username: String,
    password: String,
    compatibility: String,
}

impl Pikvm {
    pub async fn new(config: PikvmConfig) -> Result<Self> {
        let username = std::env::var(&config.username_env).map_err(|_| {
            Error::Invalid(format!(
                "missing environment variable {}",
                config.username_env
            ))
        })?;
        let password = std::env::var(&config.password_env).map_err(|_| {
            Error::Invalid(format!(
                "missing environment variable {}",
                config.password_env
            ))
        })?;
        Self::with_credentials(config, username, password).await
    }

    /// Construct a connector using credentials supplied by an embedding host.
    pub async fn with_credentials(
        config: PikvmConfig,
        username: String,
        password: String,
    ) -> Result<Self> {
        let mut builder = Client::builder().connect_timeout(std::time::Duration::from_secs(5));
        if let Some(path) = config.ca_file {
            let certificate = reqwest::Certificate::from_pem(&tokio::fs::read(path).await?)
                .map_err(|e| Error::Invalid(e.to_string()))?;
            builder = builder.add_root_certificate(certificate);
        }
        let base = Url::parse(&config.url).map_err(|e| Error::Invalid(e.to_string()))?;
        if !matches!(base.scheme(), "http" | "https")
            || config.compatibility.is_empty()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
        {
            return Err(Error::Invalid(
                "PiKVM requires an HTTP(S) URL and compatibility identifier".into(),
            ));
        }
        Ok(Self {
            client: builder.build().map_err(|e| Error::Backend(e.to_string()))?,
            base,
            username,
            password,
            compatibility: config.compatibility,
        })
    }

    fn request(&self, method: Method, route: &str) -> Result<reqwest::RequestBuilder> {
        let url = self
            .base
            .join(route)
            .map_err(|e| Error::Invalid(e.to_string()))?;
        Ok(self
            .client
            .request(method, url)
            .basic_auth(&self.username, Some(&self.password)))
    }

    async fn json(&self, request: reqwest::RequestBuilder) -> Result<Value> {
        let response = request
            .send()
            .await
            .map_err(|e| Error::Unavailable(e.without_url().to_string()))?
            .error_for_status()
            .map_err(|e| Error::Unavailable(e.without_url().to_string()))?;
        let value: Value = serde_json::from_slice(&bounded_body(response, 1024 * 1024).await?)?;
        if value["ok"] != true {
            return Err(Error::Backend(format!(
                "PiKVM rejected the request: {}",
                value["result"]
            )));
        }
        Ok(value["result"].clone())
    }

    async fn transfer(&self, request: reqwest::RequestBuilder, context: &Context) -> Result<Value> {
        let mut response = request
            .send()
            .await
            .map_err(|error| Error::Unavailable(error.without_url().to_string()))?
            .error_for_status()
            .map_err(|error| Error::Unavailable(error.without_url().to_string()))?;
        let mut pending = Vec::new();
        let mut last = None;
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| Error::Unavailable(error.without_url().to_string()))?
        {
            for byte in chunk {
                if byte == b'\n' {
                    if !pending.is_empty() {
                        last = Some(transfer_line(&pending, context).await?);
                        pending.clear();
                    }
                } else {
                    if pending.len() == 1024 * 1024 {
                        return Err(Error::Backend(
                            "PiKVM transfer progress exceeds 1 MiB".into(),
                        ));
                    }
                    pending.push(byte);
                }
            }
        }
        if !pending.is_empty() {
            last = Some(transfer_line(&pending, context).await?);
        }
        let value = last.ok_or_else(|| {
            Error::Backend("PiKVM transfer returned no completion evidence".into())
        })?;
        let image = &value["image"];
        if image["size"]
            .as_u64()
            .zip(image["written"].as_u64())
            .is_none_or(|(size, written)| size != written)
        {
            return Err(Error::Backend(
                "PiKVM transfer ended before all bytes were written".into(),
            ));
        }
        Ok(value)
    }
}

async fn transfer_line(line: &[u8], context: &Context) -> Result<Value> {
    let value: Value = serde_json::from_slice(line)?;
    context.progress(json!({"transfer":value})).await?;
    if value["ok"] != true {
        return Err(Error::Backend(format!(
            "PiKVM transfer failed: {}",
            value["result"]
        )));
    }
    Ok(value["result"].clone())
}

async fn bounded_body(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| Error::Unavailable(error.without_url().to_string()))?
    {
        if bytes.len().saturating_add(chunk.len()) > limit {
            return Err(Error::Backend(format!(
                "PiKVM response exceeds {limit} bytes"
            )));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[async_trait]
impl Connector for Pikvm {
    fn kind(&self) -> &str {
        "pikvm"
    }
    async fn discover(&self) -> Result<Report> {
        let atx = self
            .json(
                self.request(Method::GET, "/api/atx")?
                    .timeout(std::time::Duration::from_secs(10)),
            )
            .await?;
        let mut capabilities = vec![
            capability(
                "screen",
                "Capture the PC screen as a JPEG artifact with frame and capture identifiers.",
                Effect::Observe,
                json!({}),
                &[],
            ),
            capability(
                "power_state",
                "Observe PiKVM ATX indicators. A power LED does not establish OS readiness.",
                Effect::Observe,
                json!({}),
                &[],
            ),
            capability(
                "key",
                "Send a keyboard event. Use finish=true to release the key after pressing it.",
                Effect::Actuate,
                json!({"key":{"type":"string","minLength":1},"state":{"type":"boolean"},"finish":{"type":"boolean"}}),
                &["key", "state", "finish"],
            ),
            capability(
                "text",
                "Type text using PiKVM's configured keyboard layout.",
                Effect::Actuate,
                json!({"text":{"type":"string","maxLength":100000}}),
                &["text"],
            ),
            capability(
                "mouse",
                "Move the absolute pointer in the PiKVM coordinate space. Zero is the screen center.",
                Effect::Actuate,
                json!({"to_x":{"type":"integer","minimum":-32768,"maximum":32767},"to_y":{"type":"integer","minimum":-32768,"maximum":32767}}),
                &["to_x", "to_y"],
            ),
            capability(
                "mouse_button",
                "Press or release a mouse button.",
                Effect::Actuate,
                json!({"button":{"enum":["left","middle","right","up","down"]},"state":{"type":"boolean"}}),
                &["button", "state"],
            ),
            capability(
                "scroll",
                "Send mouse wheel events.",
                Effect::Actuate,
                json!({"delta_x":{"type":"integer","minimum":-127,"maximum":127},"delta_y":{"type":"integer","minimum":-127,"maximum":127}}),
                &["delta_x", "delta_y"],
            ),
            capability(
                "media_state",
                "Read virtual installation media state.",
                Effect::Observe,
                json!({}),
                &[],
            ),
            capability(
                "media_select",
                "Select an existing PiKVM image and its presentation mode.",
                Effect::Configure,
                json!({"image":{"type":"string","minLength":1},"cdrom":{"type":"boolean"},"rw":{"type":"boolean"}}),
                &["image", "cdrom", "rw"],
            ),
            capability(
                "media_connect",
                "Connect or disconnect the selected virtual installation media.",
                Effect::Actuate,
                json!({"connected":{"type":"boolean"}}),
                &["connected"],
            ),
            capability(
                "media_fetch",
                "Transfer installation media from an operator-supplied HTTP(S) URL to PiKVM. Keep this operation running until transfer completion.",
                Effect::Configure,
                json!({"url":{"type":"string","format":"uri"},"image":{"type":"string","minLength":1}}),
                &["url", "image"],
            ),
        ];
        if atx["enabled"] == true {
            capabilities.push(capability("power_button", "Press a physical PC button through PiKVM. Acknowledgement does not establish that an OS boot or shutdown completed.", Effect::Destructive,json!({"button":{"enum":["power","power_long","reset"]}}),&["button"]));
        }
        Ok(Report {
            identity: BTreeMap::from([(
                "endpoint".into(),
                self.base.origin().ascii_serialization(),
            )]),
            compatibility: self.compatibility.clone(),
            capabilities,
        })
    }
    async fn validate(&self, key: &str, input: &Value) -> Result<()> {
        if matches!(key, "media_select" | "media_fetch") {
            let image = string(input, "image")?;
            if image.contains("://") || image.chars().any(char::is_control) {
                return Err(Error::Invalid(
                    "installation image must be a PiKVM image name".into(),
                ));
            }
        }
        if key == "media_fetch" {
            let url =
                Url::parse(string(input, "url")?).map_err(|e| Error::Invalid(e.to_string()))?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(Error::Invalid(
                    "installation URLs require HTTP(S) without embedded credentials".into(),
                ));
            }
        }
        Ok(())
    }
    async fn execute(&self, key: &str, input: Value, context: Context) -> Result<Outcome> {
        let started = Instant::now();
        if key == "screen" {
            let response = self
                .request(Method::GET, "/api/streamer/snapshot")?
                .send()
                .await
                .map_err(|e| Error::Unavailable(e.without_url().to_string()))?
                .error_for_status()
                .map_err(|e| Error::Unavailable(e.without_url().to_string()))?;
            let bytes = bounded_body(response, 16 * 1024 * 1024).await?;
            let round_trip_ms = started.elapsed().as_millis() as u64;
            let captured_at = now();
            let artifact = context.store.artifact(&bytes,"image/jpeg".into(),Some(context.operation),vec![],json!({"capture_requested_at":captured_at.saturating_sub(started.elapsed().as_millis() as u64),"received_at":captured_at,"capture_clock":"controller_receive_time"})).await?;
            let frame = Id::new_v4();
            let value = json!({"artifact":artifact.id,"frame":frame,"received_at":captured_at,"capture_time_exact":false,"coordinates":"pikvm_absolute"});
            context
                .observations
                .publish(Observation {
                    sequence: 0,
                    machine: context.machine,
                    topic: "screen".into(),
                    captured_at,
                    received_at: captured_at,
                    frame: Some(frame),
                    calibration: None,
                    value: value.clone(),
                    critical: false,
                })
                .await?;
            let mut outcome = Outcome::completed(value);
            outcome.round_trip_ms = Some(round_trip_ms);
            return Ok(outcome);
        }
        let (route, read) = match key {
            "power_state" => ("/api/atx", true),
            "media_state" => ("/api/msd", true),
            "key" => ("/api/hid/events/send_key", false),
            "text" => ("/api/hid/print", false),
            "mouse" => ("/api/hid/events/send_mouse_move", false),
            "mouse_button" => ("/api/hid/events/send_mouse_button", false),
            "scroll" => ("/api/hid/events/send_mouse_wheel", false),
            "power_button" => ("/api/atx/click", false),
            "media_select" => ("/api/msd/set_params", false),
            "media_connect" => ("/api/msd/set_connected", false),
            "media_fetch" => ("/api/msd/write_remote", false),
            _ => return Err(Error::Unsupported(key.into())),
        };
        let mut request = self.request(if read { Method::GET } else { Method::POST }, route)?;
        if key == "text" {
            request = request.body(string(&input, "text")?.to_owned());
        } else {
            let arguments = input
                .as_object()
                .ok_or_else(|| Error::Invalid("operation arguments must be an object".into()))?;
            let mut query: Vec<(String, String)> = arguments
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_str().map_or_else(|| v.to_string(), String::from),
                    )
                })
                .collect();
            if key == "power_button" {
                query.push(("wait".into(), "true".into()));
            }
            request = request.query(&query);
        }
        let value = if key == "media_fetch" {
            self.transfer(request, &context).await?
        } else {
            self.json(request).await?
        };
        let round_trip_ms = started.elapsed().as_millis() as u64;
        if read {
            context.observe(key, value.clone(), true).await?;
        }
        let mut outcome = if read || key == "media_fetch" {
            Outcome::completed(value)
        } else {
            Outcome::acknowledged(value)
        };
        outcome.round_trip_ms = Some(round_trip_ms);
        Ok(outcome)
    }

    async fn watch(
        &self,
        machine: Id,
        observations: Observations,
        cancel: CancellationToken,
    ) -> Result<()> {
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut previous = None;
        loop {
            tokio::select! { _ = cancel.cancelled() => return Ok(()), _ = interval.tick() => {} }
            let value = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                result = self.json(self.request(Method::GET,"/api/atx")?.timeout(Duration::from_secs(5))) => result?,
            };
            let critical = previous.as_ref() != Some(&value);
            previous = Some(value.clone());
            observations
                .publish(Observation {
                    sequence: 0,
                    machine,
                    topic: "power_state".into(),
                    captured_at: now(),
                    received_at: now(),
                    frame: None,
                    calibration: None,
                    value,
                    critical,
                })
                .await?;
        }
    }
}
