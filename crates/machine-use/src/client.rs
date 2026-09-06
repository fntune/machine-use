use std::{sync::Arc, time::Duration};

use mu_core::{
    api::Request,
    error::{Error, Result},
    model::*,
};
use rmcp::{
    ClientHandler, ServiceExt,
    model::{CallToolRequestParams, CallToolResponse},
    service::{NotificationContext, RoleClient, RunningService},
    transport::{
        StreamableHttpClientTransport, streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use serde::de::DeserializeOwned;
use serde_json::Value;

#[derive(Clone)]
pub struct Client {
    pub service: Arc<RunningService<RoleClient, Events>>,
}

#[derive(Clone)]
pub struct Events {
    changed: tokio::sync::watch::Sender<u64>,
}

impl ClientHandler for Events {
    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.changed.send_modify(|revision| *revision += 1);
    }
}

impl Client {
    pub async fn connect(url: &str, token: String) -> Result<Self> {
        let config = StreamableHttpClientTransportConfig::with_uri(url.to_owned())
            .auth_header(token)
            .reinit_on_expired_session(false)
            .max_concurrent_requests(32);
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .build()
            .map_err(|error| Error::Unavailable(error.to_string()))?;
        let transport = StreamableHttpClientTransport::with_client(http, config);
        let events = Events {
            changed: tokio::sync::watch::channel(0).0,
        };
        let service = tokio::time::timeout(Duration::from_secs(10), events.serve(transport))
            .await
            .map_err(|_| Error::Timeout("MCP initialization exceeded 10 seconds".into()))?
            .map_err(|e| Error::Unavailable(e.to_string()))?;
        Ok(Self {
            service: Arc::new(service),
        })
    }

    pub fn catalog_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.service.service().changed.subscribe()
    }

    pub async fn request<T: DeserializeOwned>(&self, request: Request) -> Result<T> {
        let arguments = serde_json::to_value(&request)?
            .as_object()
            .cloned()
            .ok_or_else(|| Error::Invalid("request must be an object".into()))?;
        let response = self
            .service
            .call_tool_once(
                CallToolRequestParams::new("machine_use_call").with_arguments(arguments),
            )
            .await
            .map_err(|e| {
                Error::Unavailable(format!(
                    "MCP request failed; do not repeat an uncertain write: {e}"
                ))
            })?;
        let CallToolResponse::Complete(result) = response else {
            return Err(Error::Backend(
                "controller returned an unexpected MCP continuation".into(),
            ));
        };
        let value = result
            .structured_content
            .ok_or_else(|| Error::Backend("controller omitted structured output".into()))?;
        if result.is_error == Some(true) {
            let message = value["error"]
                .as_str()
                .unwrap_or("invalid error response")
                .to_owned();
            return Err(match value["code"].as_str() {
                Some("invalid_input") => Error::Invalid(message),
                Some("unsupported") => Error::Unsupported(message),
                Some("unavailable") => Error::Unavailable(message),
                Some("denied") => Error::Denied(message),
                Some("conflict") => Error::Conflict(message),
                Some("not_found") => Error::NotFound(message),
                Some("timeout") => Error::Timeout(message),
                Some("cancelled") => Error::Cancelled,
                _ => Error::Backend(message),
            });
        }
        serde_json::from_value(
            value
                .get("value")
                .cloned()
                .ok_or_else(|| Error::Backend("controller omitted the result value".into()))?,
        )
        .map_err(Into::into)
    }

    pub async fn machines(&self) -> Result<Vec<Machine>> {
        self.request(Request::Machines {}).await
    }
    pub async fn definitions(&self, machine: Option<Id>) -> Result<Vec<Definition>> {
        self.request(Request::Definitions { machine }).await
    }
    pub async fn invoke(
        &self,
        definition: Version,
        input: Value,
        timeout_ms: u64,
    ) -> Result<Operation> {
        self.request(Request::Invoke {
            definition,
            input,
            timeout_ms,
            completion: vec![],
        })
        .await
    }
    pub async fn wait(&self, id: Id, timeout_ms: u64) -> Result<Operation> {
        self.request(Request::Wait { id, timeout_ms }).await
    }
}
