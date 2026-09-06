use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use machine_use::{
    auth::{Access, Auth},
    client::Client,
    connectors::{capability, simulator::Simulator},
    server::App,
};
use mu_core::{
    api::Request,
    controller::Controller,
    error::Error,
    interface::{Connector, Context, Outcome, Report},
    model::{CapabilityKind, Connection, Effect, Id, Operation, Principal, State},
};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Tool, ToolAnnotations,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

struct Device {
    available: AtomicBool,
    revision: AtomicUsize,
    identity: AtomicUsize,
    dispatches: AtomicUsize,
}
impl Default for Device {
    fn default() -> Self {
        Self {
            available: AtomicBool::new(true),
            revision: AtomicUsize::new(1),
            identity: AtomicUsize::new(1),
            dispatches: AtomicUsize::new(0),
        }
    }
}
#[async_trait]
impl Connector for Device {
    fn kind(&self) -> &str {
        "interface-fixture"
    }
    async fn discover(&self) -> mu_core::error::Result<Report> {
        if !self.available.load(Ordering::SeqCst) {
            return Err(Error::Unavailable("fixture disconnected".into()));
        }
        Ok(Report {
            identity: BTreeMap::from([(
                "metadata_revision".into(),
                self.identity.load(Ordering::SeqCst).to_string(),
            )]),
            compatibility: "fixture-v1".into(),
            capabilities: vec![capability(
                "measure",
                &format!(
                    "Measure fixture revision {}",
                    self.revision.load(Ordering::SeqCst)
                ),
                Effect::Observe,
                json!({"value":{"type":"number","minimum":0,"maximum":10}}),
                &["value"],
            )],
        })
    }
    async fn validate(&self, _key: &str, _input: &Value) -> mu_core::error::Result<()> {
        Ok(())
    }
    async fn execute(
        &self,
        _key: &str,
        input: Value,
        _context: Context,
    ) -> mu_core::error::Result<Outcome> {
        self.dispatches.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(Outcome::completed(json!({"value":input["value"]})))
    }
}
struct Writable;
#[async_trait]
impl Connector for Writable {
    fn kind(&self) -> &str {
        "writable-fixture"
    }
    async fn discover(&self) -> mu_core::error::Result<Report> {
        let mut setting = capability(
            "setpoint",
            "Set the fixture setpoint.",
            Effect::Configure,
            json!({"value":{"type":"number","minimum":0,"maximum":10}}),
            &["value"],
        );
        setting.kind = CapabilityKind::PropertyWrite;
        let erase = capability(
            "erase",
            "Erase the fixture store.",
            Effect::Destructive,
            json!({}),
            &[],
        );
        Ok(Report {
            identity: BTreeMap::new(),
            compatibility: "writable-v1".into(),
            capabilities: vec![setting, erase],
        })
    }
    async fn validate(&self, _key: &str, _input: &Value) -> mu_core::error::Result<()> {
        Ok(())
    }
    async fn execute(
        &self,
        _key: &str,
        input: Value,
        _context: Context,
    ) -> mu_core::error::Result<Outcome> {
        Ok(Outcome::completed(json!({"value":input["value"]})))
    }
}

struct Fixture {
    controller: Controller,
    device: Arc<Device>,
    connection: Connection,
    url: String,
    token: String,
    shutdown: CancellationToken,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}
impl Fixture {
    async fn new(dynamic: bool) -> anyhow::Result<Self> {
        let directory = tempfile::tempdir()?;
        let controller = Controller::open(directory.path(), None, vec![], 32, 16).await?;
        let machine = controller.machine("interface fixture".into(), None).await?;
        let device = Arc::new(Device::default());
        let connection = controller
            .attach(machine.id, Id::new_v4(), device.clone())
            .await?;
        let auth = Auth::default();
        let token = auth
            .issue(Access {
                principal: Principal {
                    actor: "fixture".into(),
                    operator: false,
                    session: None,
                    execution: None,
                },
                view: None,
                expires_at: None,
            })
            .await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let shutdown = CancellationToken::new();
        let router =
            App::new(controller.clone(), auth, url.clone()).router(dynamic, shutdown.clone());
        let cancel = shutdown.clone();
        let server = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, router)
                .with_graceful_shutdown(cancel.cancelled_owned())
                .await
            {
                tracing::error!(%error,"fixture server failed");
            }
        });
        Ok(Self {
            controller,
            device,
            connection,
            url,
            token,
            shutdown,
            server,
            _directory: directory,
        })
    }
    async fn client(&self) -> anyhow::Result<Client> {
        Ok(Client::connect(&format!("{}/mcp", self.url), self.token.clone()).await?)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.controller.cancellation().cancel();
        self.server.abort();
    }
}
async fn tool(client: &Client, name: &str, arguments: Value) -> anyhow::Result<CallToolResult> {
    let response = client
        .service
        .call_tool_once(
            CallToolRequestParams::new(name.to_owned())
                .with_arguments(serde_json::from_value(arguments)?),
        )
        .await?;
    match response {
        CallToolResponse::Complete(result) => Ok(result),
        _ => anyhow::bail!("unexpected continuation"),
    }
}
fn named<'a>(tools: &'a [Tool], name: &str) -> anyhow::Result<&'a Tool> {
    tools
        .iter()
        .find(|tool| tool.name.as_ref() == name)
        .ok_or_else(|| anyhow::anyhow!("no tool named {name}"))
}
/// The four hints in declaration order: read-only, destructive, idempotent, open world.
/// A hint the server leaves unset reads as `None`, and rmcp then applies its own default.
fn hints(tool: &Tool) -> (Option<bool>, Option<bool>, Option<bool>, Option<bool>) {
    let annotations = tool.annotations.as_ref();
    let hint = |select: fn(&ToolAnnotations) -> Option<bool>| annotations.and_then(select);
    (
        hint(|a| a.read_only_hint),
        hint(|a| a.destructive_hint),
        hint(|a| a.idempotent_hint),
        hint(|a| a.open_world_hint),
    )
}
async fn changed(receiver: &mut tokio::sync::watch::Receiver<u64>) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(2), receiver.changed()).await??;
    Ok(())
}
async fn unchanged(receiver: &mut tokio::sync::watch::Receiver<u64>) -> bool {
    tokio::time::timeout(Duration::from_millis(150), receiver.changed())
        .await
        .is_err()
}

#[tokio::test]
async fn authenticated_mcp_preserves_domain_errors_before_dispatch() -> anyhow::Result<()> {
    let fixture = Fixture::new(false).await?;
    let unauthenticated = reqwest::Client::new()
        .post(format!("{}/mcp", fixture.url))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}))
        .send()
        .await?;
    assert_eq!(unauthenticated.status(), reqwest::StatusCode::FORBIDDEN);
    let client = fixture.client().await?;
    assert!(matches!(
        client
            .invoke(
                fixture.connection.capabilities["measure"].clone(),
                json!({"value":20}),
                5000
            )
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        client
            .request::<Value>(Request::Describe {
                method: Some("not_a_method".into())
            })
            .await,
        Err(Error::Unsupported(_))
    ));
    let unsupported = tool(&client, "not_a_tool", json!({})).await?;
    assert_eq!(unsupported.is_error, Some(true));
    assert_eq!(
        unsupported
            .structured_content
            .as_ref()
            .map(|value| &value["code"]),
        Some(&json!("unsupported"))
    );
    fixture.device.available.store(false, Ordering::SeqCst);
    assert!(
        fixture
            .controller
            .refresh(fixture.connection.id)
            .await
            .is_err()
    );
    assert!(matches!(
        client
            .invoke(
                fixture.connection.capabilities["measure"].clone(),
                json!({"value":2}),
                5000
            )
            .await,
        Err(Error::Unavailable(_))
    ));
    assert_eq!(fixture.device.dispatches.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn default_tools_have_stable_schemas_order_and_no_dynamic_notifications() -> anyhow::Result<()>
{
    let fixture = Fixture::new(false).await?;
    let client = fixture.client().await?;
    let before = client.service.list_all_tools().await?;
    assert_eq!(
        before
            .iter()
            .map(|tool| tool.name.as_ref())
            .collect::<Vec<_>>(),
        [
            "machine_use_call",
            "machine_use_describe",
            "machine_use_image",
            "machine_use_search"
        ]
    );
    // machine_use_call submits writes, so it keeps the client's defaults for the read-only
    // and destructive hints. The other three only read controller state.
    assert_eq!(hints(&before[0]), (None, None, None, Some(false)));
    for reader in &before[1..] {
        assert_eq!(
            hints(reader),
            (Some(true), None, Some(true), Some(false)),
            "{} is a read-only tool",
            reader.name
        );
    }
    assert_eq!(
        before[0].input_schema.get("required"),
        Some(&json!(["method", "params"]))
    );
    assert_eq!(
        before[0].input_schema.get("additionalProperties"),
        Some(&json!(false))
    );
    let describe = tool(&client, "machine_use_describe", json!({"method":"invoke"})).await?;
    assert_eq!(
        describe
            .structured_content
            .as_ref()
            .map(|value| &value["value"]["properties"]["method"]["const"]),
        Some(&json!("invoke"))
    );
    let mut changes = client.catalog_changes();
    fixture.device.revision.store(2, Ordering::SeqCst);
    fixture.controller.refresh(fixture.connection.id).await?;
    assert!(unchanged(&mut changes).await);
    assert_eq!(
        serde_json::to_value(before)?,
        serde_json::to_value(client.service.list_all_tools().await?)?
    );
    Ok(())
}

#[tokio::test]
async fn mcp_validates_every_default_tool_input() -> anyhow::Result<()> {
    let fixture = Fixture::new(false).await?;
    let client = fixture.client().await?;
    for (name, input) in [
        (
            "machine_use_call",
            json!({"method":"machines","params":{},"unknown":true}),
        ),
        ("machine_use_describe", json!({"method":2})),
        ("machine_use_search", json!({"query":false})),
        ("machine_use_image", json!({"id":"not-a-uuid"})),
    ] {
        let result = tool(&client, name, input).await?;
        assert_eq!(result.is_error, Some(true), "{name} accepts invalid input");
        assert_eq!(
            result
                .structured_content
                .as_ref()
                .map(|value| &value["code"]),
            Some(&json!("invalid_input")),
            "{name}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn dynamic_catalog_changes_only_for_definitions_or_availability() -> anyhow::Result<()> {
    let fixture = Fixture::new(true).await?;
    let client = fixture.client().await?;
    client.service.list_all_tools().await?;
    let mut changes = client.catalog_changes();
    fixture.controller.refresh(fixture.connection.id).await?;
    assert!(
        unchanged(&mut changes).await,
        "unchanged discovery publishes a notification"
    );
    fixture.device.identity.store(2, Ordering::SeqCst);
    fixture.controller.refresh(fixture.connection.id).await?;
    assert!(
        unchanged(&mut changes).await,
        "identity metadata does not change tools"
    );
    fixture.device.revision.store(2, Ordering::SeqCst);
    fixture.controller.refresh(fixture.connection.id).await?;
    changed(&mut changes).await?;
    fixture.device.available.store(false, Ordering::SeqCst);
    assert!(
        fixture
            .controller
            .refresh(fixture.connection.id)
            .await
            .is_err()
    );
    changed(&mut changes).await?;
    assert!(
        fixture
            .controller
            .refresh(fixture.connection.id)
            .await
            .is_err()
    );
    assert!(
        unchanged(&mut changes).await,
        "repeated unavailability publishes a notification"
    );
    fixture.device.available.store(true, Ordering::SeqCst);
    fixture.controller.refresh(fixture.connection.id).await?;
    changed(&mut changes).await?;
    Ok(())
}

#[tokio::test]
async fn capability_tools_hint_their_effect_and_name_the_connector_key() -> anyhow::Result<()> {
    let fixture = Fixture::new(true).await?;
    let laboratory = fixture
        .controller
        .machine("simulated laboratory".into(), None)
        .await?;
    let simulator = fixture
        .controller
        .attach(laboratory.id, Id::new_v4(), Arc::new(Simulator::new()))
        .await?;
    let settings = fixture
        .controller
        .machine("writable fixture".into(), None)
        .await?;
    let writable = fixture
        .controller
        .attach(settings.id, Id::new_v4(), Arc::new(Writable))
        .await?;
    let client = fixture.client().await?;
    let tools = client.service.list_all_tools().await?;
    let tool_for = |connection: &Connection, key: &str| -> anyhow::Result<String> {
        let reference = connection
            .capabilities
            .get(key)
            .ok_or_else(|| anyhow::anyhow!("the connector reported no capability {key}"))?;
        Ok(format!(
            "cap_{}_{}",
            reference.id.simple(),
            reference.version
        ))
    };
    // Read-only, destructive, idempotent, open world. Only a property write is idempotent,
    // and an unknown effect is destructive until an operator classifies it.
    for (key, expected) in [
        ("state", (Some(true), Some(false), Some(false), Some(false))),
        ("rate", (Some(false), Some(false), Some(false), Some(false))),
        ("move", (Some(false), Some(true), Some(false), Some(false))),
        (
            "unclassified",
            (Some(false), Some(true), Some(false), Some(false)),
        ),
    ] {
        let tool = named(&tools, &tool_for(&simulator, key)?)?;
        assert_eq!(hints(tool), expected, "hints for the {key} capability");
    }
    let setpoint = named(&tools, &tool_for(&writable, "setpoint")?)?;
    assert_eq!(
        hints(setpoint),
        (Some(false), Some(false), Some(true), Some(false)),
        "a property write is idempotent"
    );
    let erase = named(&tools, &tool_for(&writable, "erase")?)?;
    assert_eq!(
        hints(erase),
        (Some(false), Some(true), Some(false), Some(false)),
        "a destructive effect is destructive"
    );
    // The description carries the effect and the connector's own key, which is untrusted
    // text. The definition reference stays the identifier agents pass back.
    for (tool, effect, key) in [
        (
            named(&tools, &tool_for(&simulator, "move")?)?,
            "actuate",
            "move",
        ),
        (
            named(&tools, &tool_for(&simulator, "state")?)?,
            "observe",
            "state",
        ),
        (
            named(&tools, &tool_for(&simulator, "rate")?)?,
            "configure",
            "rate",
        ),
        (
            named(&tools, &tool_for(&simulator, "unclassified")?)?,
            "unknown",
            "unclassified",
        ),
        (erase, "destructive", "erase"),
    ] {
        let description = tool
            .description
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("the capability tool has no description"))?;
        assert!(
            description.contains(&format!("Effect: {effect}.")),
            "description names the serialized effect: {description}"
        );
        assert!(
            description.contains(&format!("Capability key (connector data): {key}.")),
            "description names the connector key: {description}"
        );
    }
    let motion = named(&tools, &tool_for(&simulator, "move")?)?;
    let description = motion
        .description
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("the capability tool has no description"))?;
    assert!(
        description.contains(&simulator.capabilities["move"].key()),
        "description names the definition reference: {description}"
    );
    Ok(())
}

#[tokio::test]
async fn image_artifacts_are_returned_as_mcp_images() -> anyhow::Result<()> {
    let fixture = Fixture::new(false).await?;
    let client = fixture.client().await?;
    let artifact = fixture
        .controller
        .store()
        .artifact(&[1, 2, 3], "image/png".into(), None, vec![], json!({}))
        .await?;
    let image = tool(&client, "machine_use_image", json!({"id":artifact.id})).await?;
    assert_ne!(image.is_error, Some(true));
    assert!(image.content.iter().any(|content| matches!(content,ContentBlock::Image(content) if content.data=="AQID" && content.mime_type=="image/png")));
    assert!(!image.content.iter().any(
        |content| matches!(content,ContentBlock::Text(content) if content.text.contains("AQID"))
    ));
    let text = fixture
        .controller
        .store()
        .artifact(b"hello", "text/plain".into(), None, vec![], json!({}))
        .await?;
    let refused = tool(&client, "machine_use_image", json!({"id":text.id})).await?;
    assert_eq!(refused.is_error, Some(true));
    Ok(())
}

#[tokio::test]
async fn mcp_client_disconnect_preserves_operation_and_history() -> anyhow::Result<()> {
    let fixture = Fixture::new(false).await?;
    let client = fixture.client().await?;
    let operation = client
        .invoke(
            fixture.connection.capabilities["measure"].clone(),
            json!({"value":3}),
            5000,
        )
        .await?;
    client.service.cancellation_token().cancel();
    drop(client);
    let reconnected = fixture.client().await?;
    let result: Operation = reconnected.wait(operation.id, 5000).await?;
    assert_eq!(result.state, State::Completed);
    assert_eq!(result.result, Some(json!({"value":3})));
    let history: Value = reconnected
        .request(Request::Events {
            operation: Some(operation.id),
            since: 0,
            limit: 100,
        })
        .await?;
    assert!(!history.as_array().is_none_or(Vec::is_empty));
    assert_eq!(fixture.device.dispatches.load(Ordering::SeqCst), 1);
    Ok(())
}
