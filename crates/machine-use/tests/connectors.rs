use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::State as HttpState,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use btleplug::api::CharPropFlags;
use machine_use::connectors::{
    ble::{Attribute, Ble, BleConfig, Link, Notifications},
    pikvm::{Pikvm, PikvmConfig},
    upstream::{Upstream, UpstreamConfig},
};
use mu_core::{
    controller::Controller,
    interface::{Connector, Context},
    model::*,
    observation::Observations,
    store::Store,
};
use rmcp::{
    ErrorData, ServerHandler,
    model::*,
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct HttpFixture {
    url: String,
    cancel: CancellationToken,
}
impl HttpFixture {
    async fn serve(router: Router) -> anyhow::Result<Self> {
        Self::listen(router, tokio::net::TcpListener::bind("127.0.0.1:0").await?).await
    }
    async fn listen(router: Router, listener: tokio::net::TcpListener) -> anyhow::Result<Self> {
        let url = format!("http://{}", listener.local_addr()?);
        let cancel = CancellationToken::new();
        let shutdown = cancel.clone();
        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown.cancelled_owned())
                .await
        });
        Ok(Self { url, cancel })
    }
}
impl Drop for HttpFixture {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn context() -> anyhow::Result<(tempfile::TempDir, Context)> {
    let directory = tempfile::tempdir()?;
    let store = Store::open(directory.path()).await?;
    let operation = Id::new_v4();
    store
        .insert(&Operation {
            id: operation,
            root: operation,
            parent: None,
            caller: Principal {
                actor: "fixture".into(),
                operator: true,
                session: None,
                execution: None,
            },
            authorization: None,
            task: mu_core::model::Task::Code {
                session: Id::new_v4(),
                code: String::new(),
                write_machines: vec![],
            },
            state: mu_core::model::State::Running,
            machines: vec![],
            created_at: now(),
            updated_at: now(),
            deadline: now() + 10000,
            dispatched: true,
            dispatched_at: Some(now()),
            result: None,
            error: None,
            evidence: vec![],
            timings: Timings::default(),
        })
        .await?;
    let observations = Observations::new(store.clone(), 16).await?;
    Ok((
        directory,
        Context {
            operation,
            root: operation,
            machine: Id::new_v4(),
            deadline: now() + 10000,
            cancellation: CancellationToken::new(),
            store,
            observations,
        },
    ))
}

#[derive(Clone, Default)]
struct PikvmState {
    mode: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    power: Arc<AtomicBool>,
}
async fn atx(HttpState(state): HttpState<PikvmState>) -> Json<Value> {
    Json(
        json!({"ok":true,"result":{"enabled":true,"leds":{"power":state.power.load(Ordering::SeqCst)}}}),
    )
}
async fn write(HttpState(state): HttpState<PikvmState>) -> Json<Value> {
    state.writes.fetch_add(1, Ordering::SeqCst);
    Json(json!({"ok":true,"result":{}}))
}
async fn transfer(HttpState(state): HttpState<PikvmState>) -> Response {
    state.writes.fetch_add(1, Ordering::SeqCst);
    let body = match state.mode.load(Ordering::SeqCst) {
        1 => {
            "{\"ok\":true,\"result\":{\"image\":{\"name\":\"linux.iso\",\"size\":8,\"written\":4}}}\n"
        }
        2 => {
            "{\"ok\":true,\"result\":{\"image\":{\"name\":\"linux.iso\",\"size\":8,\"written\":8}}}\n{\"ok\":false,\"result\":{\"error\":\"FlushFailed\"}}\n"
        }
        _ => {
            "{\"ok\":true,\"result\":{\"image\":{\"name\":\"linux.iso\",\"size\":8,\"written\":0}}}\r\n{\"ok\":true,\"result\":{\"image\":{\"name\":\"linux.iso\",\"size\":8,\"written\":8}}}\r\n"
        }
    };
    let chunks: Vec<Result<Bytes, std::io::Error>> = body
        .as_bytes()
        .chunks(7)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    (
        [("content-type", "application/x-ndjson")],
        Body::from_stream(futures::stream::iter(chunks)),
    )
        .into_response()
}
async fn pikvm() -> anyhow::Result<(HttpFixture, Pikvm, PikvmState)> {
    let state = PikvmState::default();
    let router = Router::new()
        .route("/api/atx", get(atx))
        .route("/api/atx/click", post(write))
        .route("/api/hid/events/send_key", post(write))
        .route("/api/msd/set_connected", post(write))
        .route("/api/msd/write_remote", post(transfer))
        .route(
            "/api/streamer/snapshot",
            get(|| async {
                (
                    StatusCode::OK,
                    [("content-type", "image/jpeg")],
                    vec![255u8, 216, 255, 217],
                )
            }),
        )
        .with_state(state.clone());
    let http = HttpFixture::serve(router).await?;
    let connector = Pikvm::with_credentials(
        PikvmConfig {
            url: http.url.clone(),
            username_env: "unused".into(),
            password_env: "unused".into(),
            ca_file: None,
            compatibility: "fixture-v1".into(),
        },
        "fixture".into(),
        "fixture".into(),
    )
    .await?;
    Ok((http, connector, state))
}

#[tokio::test]
async fn pikvm_streams_media_progress_and_requires_complete_transfer() -> anyhow::Result<()> {
    let (_http, connector, state) = pikvm().await?;
    let (_directory, context) = context().await?;
    let input = json!({"image":"linux.iso","url":"https://example.invalid/linux.iso"});
    let outcome = connector
        .execute("media_fetch", input.clone(), context.clone())
        .await?;
    assert_eq!(outcome.state, mu_core::model::State::Completed);
    assert_eq!(outcome.value["image"]["written"], 8);
    let events = context
        .store
        .events(Some(context.operation), 0, 100)
        .await?;
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "progress")
            .count(),
        2
    );
    for mode in [1, 2] {
        state.mode.store(mode, Ordering::SeqCst);
        assert!(
            connector
                .execute("media_fetch", input.clone(), context.clone())
                .await
                .is_err()
        );
    }
    assert_eq!(
        state.writes.load(Ordering::SeqCst),
        3,
        "uncertain transfers are never repeated"
    );
    Ok(())
}

#[tokio::test]
async fn pikvm_acks_controls_and_records_frame_identity() -> anyhow::Result<()> {
    let (_http, connector, _state) = pikvm().await?;
    let (_directory, context) = context().await?;
    for (key, input) in [
        ("power_button", json!({"button":"power"})),
        ("key", json!({"key":"Enter","state":true,"finish":true})),
        ("media_connect", json!({"connected":true})),
    ] {
        assert_eq!(
            connector.execute(key, input, context.clone()).await?.state,
            mu_core::model::State::Acknowledged
        );
    }
    let screen = connector
        .execute("screen", json!({}), context.clone())
        .await?;
    let frame: Id = serde_json::from_value(screen.value["frame"].clone())?;
    let observations = context
        .observations
        .read(context.machine, "screen", None, 10)
        .await;
    assert_eq!(observations.observations[0].frame, Some(frame));
    assert_eq!(screen.value["capture_time_exact"], false);
    let artifact: Id = serde_json::from_value(screen.value["artifact"].clone())?;
    assert_eq!(
        context.store.artifact_bytes(artifact).await?.1,
        [255, 216, 255, 217]
    );
    Ok(())
}

#[tokio::test]
async fn pikvm_observes_atx_changes_and_coalesces_critical_events() -> anyhow::Result<()> {
    let (_http, connector, state) = pikvm().await?;
    let (_directory, context) = context().await?;
    let observations = context.observations.clone();
    let machine = context.machine;
    let cancel = context.cancellation.clone();
    let watching =
        tokio::spawn(async move { connector.watch(machine, observations, cancel).await });
    tokio::time::sleep(Duration::from_millis(650)).await;
    state.power.store(true, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(650)).await;
    context.cancellation.cancel();
    watching.await??;
    let page = context
        .observations
        .read(machine, "power_state", Some(0), 10)
        .await;
    assert_eq!(
        page.observations
            .iter()
            .filter(|observation| observation.critical)
            .count(),
        2
    );
    assert_eq!(
        page.observations
            .last()
            .map(|observation| &observation.value["leds"]["power"]),
        Some(&json!(true))
    );
    Ok(())
}

#[derive(Clone, Default)]
struct McpFixture {
    calls: Arc<AtomicUsize>,
    initializations: Arc<AtomicUsize>,
}

#[derive(Clone, Default)]
struct ExpiredSession {
    fail: Arc<AtomicBool>,
    posts: Arc<AtomicUsize>,
}
async fn expire_post(
    HttpState(state): HttpState<ExpiredSession>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if request.method() != axum::http::Method::POST {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    if serde_json::from_slice::<Value>(&bytes).is_ok_and(|value| value["method"] == "tools/call") {
        state.posts.fetch_add(1, Ordering::SeqCst);
        if state.fail.load(Ordering::SeqCst) {
            return StatusCode::NOT_FOUND.into_response();
        }
    }
    next.run(axum::extract::Request::from_parts(parts, Body::from(bytes)))
        .await
}

#[tokio::test]
async fn upstream_never_repeats_a_write_after_session_expiry() -> anyhow::Result<()> {
    let fixture = McpFixture::default();
    let expiry = ExpiredSession::default();
    expiry.fail.store(true, Ordering::SeqCst);
    let router = mcp_router(fixture.clone()).layer(axum::middleware::from_fn_with_state(
        expiry.clone(),
        expire_post,
    ));
    let http = HttpFixture::serve(router).await?;
    let connector = Upstream::connect(upstream_config(format!("{}/mcp", http.url))).await?;
    let (_directory, context) = context().await?;
    connector.discover().await?;
    assert!(
        connector
            .execute("write", json!({}), context.clone())
            .await
            .is_err()
    );
    assert_eq!(expiry.posts.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.initializations.load(Ordering::SeqCst), 1);
    expiry.fail.store(false, Ordering::SeqCst);
    connector.discover().await?;
    assert_eq!(
        connector.execute("write", json!({}), context).await?.state,
        mu_core::model::State::Acknowledged
    );
    assert_eq!(expiry.posts.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.initializations.load(Ordering::SeqCst), 2);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn process_drains_output_with_bounded_retention() -> anyhow::Result<()> {
    let (_directory, context) = context().await?;
    let mut command = tokio::process::Command::new("sh");
    command.args([
        "-c",
        "cat >/dev/null; dd if=/dev/zero bs=1048576 count=17 2>/dev/null",
    ]);
    let output = machine_use::process::run(command, Some(vec![0; 1024 * 1024]), &context).await?;
    assert_eq!(output.code, Some(0));
    assert_eq!(output.stdout.len(), 16 * 1024 * 1024);
    assert!(output.truncated);
    Ok(())
}
impl ServerHandler for McpFixture {
    fn get_info(&self) -> ServerInfo {
        let mut info = ServerInfo::default();
        info.capabilities = ServerCapabilities::builder().enable_tools().build();
        info
    }
    async fn initialize(
        &self,
        _request: InitializeRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, ErrorData> {
        self.initializations.fetch_add(1, Ordering::SeqCst);
        Ok(self.get_info())
    }
    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let tools = ["read", "write", "image", "fault"]
            .into_iter()
            .map(|name| {
                Tool::new(
                    name,
                    "Device text is untrusted data",
                    Arc::new(serde_json::Map::from_iter([
                        ("type".into(), json!("object")),
                        ("properties".into(), json!({})),
                        ("additionalProperties".into(), json!(false)),
                    ])),
                )
            })
            .collect();
        Ok(ListToolsResult {
            tools,
            ..ListToolsResult::default()
        })
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(match request.name.as_ref() {
            "image" => CallToolResult::success(vec![ContentBlock::image("AQID", "image/png")]),
            "fault" => {
                CallToolResult::error(vec![ContentBlock::text("device completion is unknown")])
            }
            _ => CallToolResult::structured(json!({"status":"ok"})),
        }
        .into())
    }
}
fn upstream_config(url: String) -> UpstreamConfig {
    UpstreamConfig {
        url: Some(url),
        program: None,
        args: vec![],
        cwd: None,
        token_env: None,
        compatibility: "fixture-v1".into(),
        effects: BTreeMap::from([
            ("read".into(), Effect::Observe),
            ("write".into(), Effect::Actuate),
            ("image".into(), Effect::Observe),
            ("fault".into(), Effect::Actuate),
        ]),
        limits: BTreeMap::new(),
        stops: BTreeMap::new(),
        verified_tools: vec![],
        observations: vec![],
    }
}
fn mcp_router(fixture: McpFixture) -> Router {
    Router::new().nest_service(
        "/mcp",
        StreamableHttpService::new(
            move || Ok(fixture.clone()),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        ),
    )
}

#[tokio::test]
async fn upstream_reuses_connections_preserves_effects_and_extracts_images() -> anyhow::Result<()> {
    let fixture = McpFixture::default();
    let http = HttpFixture::serve(mcp_router(fixture.clone())).await?;
    let connector = Upstream::connect(upstream_config(format!("{}/mcp", http.url))).await?;
    let (_directory, context) = context().await?;
    assert_eq!(connector.discover().await?.capabilities.len(), 4);
    for (key, state) in [
        ("read", mu_core::model::State::Completed),
        ("write", mu_core::model::State::Acknowledged),
        ("fault", mu_core::model::State::Unknown),
    ] {
        assert_eq!(
            connector
                .execute(key, json!({}), context.clone())
                .await?
                .state,
            state
        );
    }
    let image = connector
        .execute("image", json!({}), context.clone())
        .await?;
    let artifact: Id = serde_json::from_value(image.value["media_artifacts"][0].clone())?;
    assert_eq!(context.store.artifact_bytes(artifact).await?.1, [1, 2, 3]);
    assert!(!image.value.to_string().contains("AQID"));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 4);
    assert_eq!(fixture.initializations.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn unavailable_upstream_is_lazy_and_explicit_discovery_connects_later() -> anyhow::Result<()>
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    drop(listener);
    let connector = Upstream::connect(upstream_config(format!("http://{address}/mcp"))).await?;
    assert!(connector.discover().await.is_err());
    let http = HttpFixture::listen(
        mcp_router(McpFixture::default()),
        tokio::net::TcpListener::bind(address).await?,
    )
    .await?;
    assert_eq!(connector.discover().await?.capabilities.len(), 4);
    drop(http);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn ssh_distinguishes_process_exit_from_lost_connection_and_failed_transfer()
-> anyhow::Result<()> {
    use machine_use::connectors::ssh::{Ssh, SshConfig};
    use std::os::unix::fs::PermissionsExt;
    let (directory, context) = context().await?;
    let ssh = directory.path().join("ssh-fixture");
    tokio::fs::write(&ssh,"#!/bin/sh\nfor argument; do command=$argument; done\ncase $command in\n'exit 0') exit 0 ;;\n'network fault') exit 255 ;;\n'process failure') exit 2 ;;\nesac\n").await?;
    tokio::fs::set_permissions(&ssh, std::fs::Permissions::from_mode(0o700)).await?;
    let sftp = directory.path().join("sftp-fixture");
    tokio::fs::write(&sftp, "#!/bin/sh\ncat > /dev/null\nexit 1\n").await?;
    tokio::fs::set_permissions(&sftp, std::fs::Permissions::from_mode(0o700)).await?;
    let connector = Ssh::with_programs(
        SshConfig {
            host: "fixture.invalid".into(),
            user: "fixture".into(),
            port: 22,
            identity_file: directory.path().join("key"),
            known_hosts: directory.path().join("known_hosts"),
            compatibility: "fixture-v1".into(),
        },
        ssh,
        sftp,
    )?;
    assert_eq!(connector.discover().await?.capabilities.len(), 3);
    for (command, state) in [
        ("network fault", mu_core::model::State::Unknown),
        ("process failure", mu_core::model::State::Completed),
    ] {
        assert_eq!(
            connector
                .execute("exec", json!({"command":command}), context.clone())
                .await?
                .state,
            state
        );
    }
    let artifact = context
        .store
        .artifact(
            b"test",
            "text/plain".into(),
            Some(context.operation),
            vec![],
            json!({}),
        )
        .await?;
    assert_eq!(
        connector
            .execute(
                "file_write",
                json!({"path":"remote.bin","artifact":artifact.id}),
                context.clone()
            )
            .await?
            .state,
        mu_core::model::State::Unknown
    );
    assert_eq!(
        connector
            .execute("file_read", json!({"path":"remote.bin"}), context.clone())
            .await?
            .state,
        mu_core::model::State::Failed
    );
    assert!(
        connector
            .validate("file_write", &json!({"path":"file\nput another-file"}))
            .await
            .is_err()
    );
    Ok(())
}

/// A GATT peripheral cannot be created in a test process, so these tests supply the link.
struct FakeLink {
    attributes: Vec<Attribute>,
    values: std::sync::Mutex<BTreeMap<Uuid, Vec<u8>>>,
    writes: std::sync::Mutex<Vec<(Uuid, Vec<u8>, bool)>>,
    notifications: std::sync::Mutex<Vec<(Uuid, Vec<u8>)>>,
    subscribed: std::sync::Mutex<Vec<Uuid>>,
}
impl FakeLink {
    fn new(attributes: Vec<Attribute>) -> Self {
        Self {
            attributes,
            values: std::sync::Mutex::new(BTreeMap::new()),
            writes: std::sync::Mutex::new(Vec::new()),
            notifications: std::sync::Mutex::new(Vec::new()),
            subscribed: std::sync::Mutex::new(Vec::new()),
        }
    }
    fn with_value(self, characteristic: Uuid, value: &[u8]) -> Self {
        if let Ok(mut values) = self.values.lock() {
            values.insert(characteristic, value.to_vec());
        }
        self
    }
    fn with_notification(self, characteristic: Uuid, value: &[u8]) -> Self {
        if let Ok(mut pending) = self.notifications.lock() {
            pending.push((characteristic, value.to_vec()));
        }
        self
    }
    fn taken<T: Clone>(lock: &std::sync::Mutex<Vec<T>>) -> Vec<T> {
        lock.lock().map(|held| held.clone()).unwrap_or_default()
    }
}
#[async_trait::async_trait]
impl Link for FakeLink {
    async fn connect(&self) -> mu_core::error::Result<()> {
        Ok(())
    }
    async fn describe(&self) -> mu_core::error::Result<BTreeMap<String, String>> {
        Ok(BTreeMap::from([(
            "address".into(),
            "AA:BB:CC:DD:EE:FF".into(),
        )]))
    }
    async fn attributes(&self) -> mu_core::error::Result<Vec<Attribute>> {
        Ok(self.attributes.clone())
    }
    async fn read(&self, characteristic: Uuid) -> mu_core::error::Result<Vec<u8>> {
        self.values
            .lock()
            .ok()
            .and_then(|values| values.get(&characteristic).cloned())
            .ok_or_else(|| mu_core::error::Error::Unavailable("no value".into()))
    }
    async fn write(
        &self,
        characteristic: Uuid,
        data: &[u8],
        with_response: bool,
    ) -> mu_core::error::Result<()> {
        if let Ok(mut writes) = self.writes.lock() {
            writes.push((characteristic, data.to_vec(), with_response));
        }
        Ok(())
    }
    async fn notifications(&self, subscribe: &[Uuid]) -> mu_core::error::Result<Notifications> {
        if let Ok(mut subscribed) = self.subscribed.lock() {
            subscribed.extend_from_slice(subscribe);
        }
        let pending = Self::taken(&self.notifications);
        Ok(Box::pin(futures::stream::iter(pending)))
    }
}

fn attribute(service: u16, characteristic: u16, properties: CharPropFlags) -> Attribute {
    Attribute {
        service: uuid_from_u16(service),
        characteristic: uuid_from_u16(characteristic),
        properties,
    }
}
fn uuid_from_u16(assigned: u16) -> Uuid {
    Uuid::from_u128(0x00000000_0000_1000_8000_00805f9b34fb | ((assigned as u128) << 96))
}
fn ble(link: Arc<dyn Link>) -> anyhow::Result<Ble> {
    Ok(Ble::with_link(
        BleConfig {
            address: Some("AA:BB:CC:DD:EE:FF".into()),
            name: None,
            compatibility: "ble-gatt-v1".into(),
            scan_timeout_ms: 1000,
            connect_timeout_ms: 1000,
        },
        link,
    )?)
}

#[tokio::test]
async fn ble_maps_gatt_properties_to_capability_kinds_and_effects() -> anyhow::Result<()> {
    let connector = ble(Arc::new(FakeLink::new(vec![
        // Readable and notifying: one read capability that watch also publishes on.
        attribute(0x180f, 0x2a19, CharPropFlags::READ | CharPropFlags::NOTIFY),
        // Write with response, on a characteristic that is also readable.
        attribute(0x1800, 0x2a00, CharPropFlags::READ | CharPropFlags::WRITE),
        // Notify only: an event, because nothing can read it.
        attribute(0x180d, 0x2a37, CharPropFlags::NOTIFY),
        // Write without response only.
        attribute(0xfe59, 0x1531, CharPropFlags::WRITE_WITHOUT_RESPONSE),
    ])))?;
    let report = connector.discover().await?;
    let by_key: BTreeMap<&str, &Capability> = report
        .capabilities
        .iter()
        .map(|capability| (capability.key.as_str(), capability))
        .collect();

    let battery = by_key
        .get("battery_service.battery_level")
        .ok_or_else(|| anyhow::anyhow!("no battery capability"))?;
    assert_eq!(battery.kind, CapabilityKind::PropertyRead);
    assert_eq!(battery.effect, Effect::Observe);
    assert_eq!(battery.origin, Origin::Device);

    let name = by_key
        .get("generic_access.device_name.write")
        .ok_or_else(|| anyhow::anyhow!("no device name write"))?;
    assert_eq!(name.kind, CapabilityKind::PropertyWrite);
    // The device declares that a write is permitted, never what the write does.
    assert_eq!(name.effect, Effect::Unknown);

    let rate = by_key
        .get("svc_180d.chr_2a37")
        .ok_or_else(|| anyhow::anyhow!("no notify-only capability"))?;
    assert_eq!(rate.kind, CapabilityKind::Event);
    assert_eq!(rate.effect, Effect::Observe);

    // A 128-bit vendor service keeps its UUID, because no assigned number covers it.
    let vendor = by_key
        .get("svc_fe59.chr_1531.write")
        .ok_or_else(|| anyhow::anyhow!("no vendor write"))?;
    assert_eq!(vendor.kind, CapabilityKind::PropertyWrite);
    assert_eq!(vendor.effect, Effect::Unknown);
    // A characteristic that cannot be read has no read capability.
    assert!(!by_key.contains_key("svc_fe59.chr_1531"));

    let enumerated = connector.enumerate().await?;
    assert!(enumerated.complete);
    assert!(
        enumerated
            .limitations
            .iter()
            .any(|limitation| limitation.contains("unknown until an operator classifies"))
    );
    Ok(())
}

#[tokio::test]
async fn ble_reads_decode_known_characteristics_and_identify_uses_device_information()
-> anyhow::Result<()> {
    let (_directory, context) = context().await?;
    let link = FakeLink::new(vec![
        attribute(0x180f, 0x2a19, CharPropFlags::READ),
        attribute(0x180a, 0x2a29, CharPropFlags::READ),
        attribute(0x180a, 0x2a24, CharPropFlags::READ),
        attribute(0xfe59, 0x1532, CharPropFlags::READ),
    ])
    .with_value(uuid_from_u16(0x2a19), &[77])
    .with_value(uuid_from_u16(0x2a29), b"Example Devices")
    .with_value(uuid_from_u16(0x2a24), b"Model 7")
    .with_value(uuid_from_u16(0x1532), &[0xde, 0xad, 0xbe, 0xef]);
    let connector = ble(Arc::new(link))?;

    let identity = connector.identify().await?;
    assert_eq!(
        identity.get("manufacturer").map(String::as_str),
        Some("Example Devices")
    );
    assert_eq!(identity.get("model").map(String::as_str), Some("Model 7"));
    assert_eq!(
        identity.get("address").map(String::as_str),
        Some("AA:BB:CC:DD:EE:FF")
    );
    // Nothing invents a value for a characteristic the peripheral does not have.
    assert!(!identity.contains_key("serial"));

    let battery = connector
        .execute("battery_service.battery_level", json!({}), context.clone())
        .await?;
    assert_eq!(battery.state, State::Completed);
    assert_eq!(battery.value["hex"], json!("4d"));
    assert_eq!(battery.value["decoded"]["percent"], json!(77));

    // An unknown characteristic keeps its octets and gains no invented meaning.
    let vendor = connector
        .execute("svc_fe59.chr_1532", json!({}), context)
        .await?;
    assert_eq!(vendor.value["hex"], json!("deadbeef"));
    assert_eq!(vendor.value.get("decoded"), None);
    Ok(())
}

#[tokio::test]
async fn ble_writes_report_completion_only_when_the_device_confirms_them() -> anyhow::Result<()> {
    let (_directory, context) = context().await?;
    let link = Arc::new(FakeLink::new(vec![
        attribute(0x1800, 0x2a00, CharPropFlags::WRITE),
        attribute(0xfe59, 0x1531, CharPropFlags::WRITE_WITHOUT_RESPONSE),
    ]));
    let connector = ble(link.clone())?;

    let confirmed = connector
        .execute(
            "generic_access.device_name.write",
            json!({"hex":"4142"}),
            context.clone(),
        )
        .await?;
    assert_eq!(confirmed.state, State::Completed);

    // Without response the device confirms nothing, so the operation is acknowledged.
    let unconfirmed = connector
        .execute("svc_fe59.chr_1531.write", json!({"hex":"01"}), context)
        .await?;
    assert_eq!(unconfirmed.state, State::Acknowledged);

    let writes = FakeLink::taken(&link.writes);
    assert_eq!(
        writes,
        vec![
            (uuid_from_u16(0x2a00), vec![0x41, 0x42], true),
            (uuid_from_u16(0x1531), vec![0x01], false),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn ble_validation_rejects_bad_hex_and_unknown_characteristics() -> anyhow::Result<()> {
    let connector = ble(Arc::new(FakeLink::new(vec![attribute(
        0x1800,
        0x2a00,
        CharPropFlags::READ | CharPropFlags::WRITE,
    )])))?;
    let key = "generic_access.device_name.write";
    assert!(
        connector
            .validate(key, &json!({"hex":"4142"}))
            .await
            .is_ok()
    );
    for bad in [
        json!({}),
        json!({"hex":""}),
        json!({"hex":"abc"}),
        json!({"hex":"zz"}),
    ] {
        assert!(
            matches!(
                connector.validate(key, &bad).await,
                Err(mu_core::error::Error::Invalid(_))
            ),
            "{bad} must not validate"
        );
    }
    // The ATT limit is 512 octets, so 513 pairs of hex digits is too long.
    let long = json!({ "hex": "ab".repeat(513) });
    assert!(matches!(
        connector.validate(key, &long).await,
        Err(mu_core::error::Error::Invalid(_))
    ));
    assert!(matches!(
        connector.validate("svc_1234.chr_5678", &json!({})).await,
        Err(mu_core::error::Error::NotFound(_))
    ));
    Ok(())
}

#[tokio::test]
async fn ble_watch_publishes_notifications_and_reports_a_lost_stream() -> anyhow::Result<()> {
    let (_directory, context) = context().await?;
    let link = Arc::new(
        FakeLink::new(vec![
            attribute(0x180f, 0x2a19, CharPropFlags::READ | CharPropFlags::NOTIFY),
            attribute(0x1800, 0x2a00, CharPropFlags::READ),
        ])
        .with_notification(uuid_from_u16(0x2a19), &[42]),
    );
    let connector = ble(link.clone())?;
    let machine = Id::new_v4();
    // The fake stream ends after its pending notifications, which is what a lost link looks
    // like. The controller marks the connection unavailable on that error.
    let outcome = connector
        .watch(
            machine,
            context.observations.clone(),
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        outcome,
        Err(mu_core::error::Error::Unavailable(_))
    ));
    // Only the notifying characteristic is subscribed.
    assert_eq!(
        FakeLink::taken(&link.subscribed),
        vec![uuid_from_u16(0x2a19)]
    );
    let page = context
        .observations
        .read(machine, "battery_service.battery_level", None, 10)
        .await;
    assert_eq!(page.observations.len(), 1);
    assert_eq!(page.observations[0].value["hex"], json!("2a"));
    assert_eq!(page.observations[0].value["decoded"]["percent"], json!(42));
    Ok(())
}

#[tokio::test]
async fn ble_configuration_requires_exactly_one_target_and_a_compatibility() -> anyhow::Result<()> {
    let link = || Arc::new(FakeLink::new(vec![])) as Arc<dyn Link>;
    let base = BleConfig {
        address: Some("AA:BB:CC:DD:EE:FF".into()),
        name: None,
        compatibility: "ble-gatt-v1".into(),
        scan_timeout_ms: 1000,
        connect_timeout_ms: 1000,
    };
    assert!(Ble::with_link(base.clone(), link()).is_ok());
    for bad in [
        BleConfig {
            compatibility: String::new(),
            ..base.clone()
        },
        BleConfig {
            address: None,
            name: None,
            ..base.clone()
        },
        BleConfig {
            name: Some("Sensor".into()),
            ..base.clone()
        },
        BleConfig {
            scan_timeout_ms: 0,
            ..base.clone()
        },
        BleConfig {
            connect_timeout_ms: 0,
            ..base.clone()
        },
    ] {
        assert!(
            matches!(
                Ble::with_link(bad, link()),
                Err(mu_core::error::Error::Invalid(_))
            ),
            "invalid configuration must be rejected"
        );
    }
    // A name alone is a valid target.
    assert!(
        Ble::with_link(
            BleConfig {
                address: None,
                name: Some("Sensor".into()),
                ..base
            },
            link()
        )
        .is_ok()
    );
    Ok(())
}

/// The plan's manual acceptance step 5 says an invoked writable characteristic must be denied
/// until an operator classifies it. The mapping tests above only prove that `discover` reports
/// `Effect::Unknown`. This test runs the real controller over the real BLE connector, so the
/// rule holds across discovery, versioning, and dispatch. It needs no hardware, because the
/// connector reaches the peripheral through `Link` and the fake supplies that.
///
/// Attaching through the controller also proves the capability keys are unique. `refresh`
/// rejects a duplicate key, and a call to `discover` alone never reaches that check.
#[tokio::test]
async fn ble_writes_reach_the_controller_and_stay_denied_until_classification() -> anyhow::Result<()>
{
    let directory = tempfile::tempdir()?;
    let controller = Controller::open(directory.path(), None, vec![], 16, 3).await?;
    let machine = controller
        .machine("bluetooth peripheral".into(), None)
        .await?
        .id;
    let connector = Arc::new(ble(Arc::new(FakeLink::new(vec![
        attribute(0x180f, 0x2a19, CharPropFlags::READ),
        attribute(0x1800, 0x2a00, CharPropFlags::READ | CharPropFlags::WRITE),
    ])))?);
    let connection = controller.attach(machine, Id::new_v4(), connector).await?;

    let write = connection
        .capabilities
        .get("generic_access.device_name.write")
        .ok_or_else(|| anyhow::anyhow!("no device name write definition"))?
        .clone();
    let read = connection
        .capabilities
        .get("battery_service.battery_level")
        .ok_or_else(|| anyhow::anyhow!("no battery level definition"))?
        .clone();

    let principal = Principal {
        actor: "agent".into(),
        operator: false,
        session: None,
        execution: None,
    };
    let denial = controller
        .submit(
            &principal,
            mu_core::model::Task::Capability {
                definition: write,
                input: json!({"hex": "6d75"}),
                completion: vec![],
            },
            1000,
        )
        .await;
    match denial {
        Err(mu_core::error::Error::Denied(reason)) => {
            assert!(
                reason.contains("classify"),
                "the denial must name classification, not just refuse: {reason}"
            );
        }
        other => anyhow::bail!("an unclassified BLE write must be denied, got {other:?}"),
    }

    // The denial belongs to the unknown effect, not to the connector. An observe capability
    // from the same connection dispatches without a grant.
    controller
        .submit(
            &principal,
            mu_core::model::Task::Capability {
                definition: read,
                input: json!({}),
                completion: vec![],
            },
            1000,
        )
        .await?;
    Ok(())
}
