//! Bluetooth Low Energy GATT connector.
//!
//! This connector enumerates a machine's capabilities from the protocol itself. It reads the
//! GATT attribute table and maps every characteristic to one capability, using the declared
//! property flags. It is the reference for protocol enumeration, and the other connectors
//! declare their capabilities in Rust instead.
//!
//! A characteristic declares what it permits, not what it does. A write therefore has an
//! unknown effect, and the controller denies it until an operator classifies it.

use std::{collections::BTreeMap, pin::Pin, sync::Arc, time::Duration};

use async_trait::async_trait;
use btleplug::{
    api::{
        Central, CharPropFlags, Characteristic, Manager as _, Peripheral as _, ScanFilter,
        WriteType,
    },
    platform::{Manager, Peripheral},
};
use futures::{Stream, StreamExt};
use mu_core::{
    error::{Error, Result},
    interface::*,
    model::*,
    observation::Observations,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// The Bluetooth base UUID. A 16-bit assigned number expands into it.
const BASE: u128 = 0x00000000_0000_1000_8000_00805f9b34fb;
/// The maximum ATT attribute length, so the largest write is 512 octets.
const MAX_OCTETS: usize = 512;
const HEX_PATTERN: &str = "^([0-9a-fA-F]{2}){1,512}$";

/// Short names for the attributes this connector decodes.
///
/// The Bluetooth SIG assigned number tables state that they are proprietary to Bluetooth SIG
/// and grant no license, so this file does not copy them. Every attribute outside this list
/// keeps its UUID in the capability key, which stays stable and unambiguous.
const SERVICE_NAMES: &[(u16, &str)] = &[
    (0x1800, "generic_access"),
    (0x1801, "generic_attribute"),
    (0x180a, "device_information"),
    (0x180f, "battery_service"),
];
const CHARACTERISTIC_NAMES: &[(u16, &str)] = &[
    (0x2a00, "device_name"),
    (0x2a19, "battery_level"),
    (0x2a24, "model_number"),
    (0x2a25, "serial_number"),
    (0x2a26, "firmware_revision"),
    (0x2a29, "manufacturer_name"),
];
/// Device Information Service characteristics, and the identity key each one supplies.
const IDENTITY: &[(u16, &str)] = &[
    (0x2a29, "manufacturer"),
    (0x2a24, "model"),
    (0x2a26, "firmware"),
    (0x2a25, "serial"),
];

fn scan_timeout_default() -> u64 {
    10000
}
fn connect_timeout_default() -> u64 {
    10000
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BleConfig {
    /// The peripheral address. Linux and Windows report a MAC address. macOS reports a
    /// CoreBluetooth identifier that differs on every host.
    #[serde(default)]
    pub address: Option<String>,
    /// The advertised local name, for a host where the address is not portable.
    #[serde(default)]
    pub name: Option<String>,
    pub compatibility: String,
    #[serde(default = "scan_timeout_default")]
    pub scan_timeout_ms: u64,
    #[serde(default = "connect_timeout_default")]
    pub connect_timeout_ms: u64,
}

/// One GATT characteristic, without the transport type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attribute {
    pub service: Uuid,
    pub characteristic: Uuid,
    pub properties: CharPropFlags,
}

pub type Notifications = Pin<Box<dyn Stream<Item = (Uuid, Vec<u8>)> + Send>>;

/// The peripheral operations this connector needs. `BtleplugLink` is the real one; a test
/// supplies its own, because a GATT peripheral cannot be created in a test process.
#[async_trait]
pub trait Link: Send + Sync {
    async fn connect(&self) -> Result<()>;
    /// The address and local name the transport reports, for the identity record.
    async fn describe(&self) -> Result<BTreeMap<String, String>>;
    async fn attributes(&self) -> Result<Vec<Attribute>>;
    async fn read(&self, characteristic: Uuid) -> Result<Vec<u8>>;
    async fn write(&self, characteristic: Uuid, data: &[u8], with_response: bool) -> Result<()>;
    /// Subscribe to the given characteristics and return their notifications.
    async fn notifications(&self, subscribe: &[Uuid]) -> Result<Notifications>;
}

pub struct Ble {
    config: BleConfig,
    link: Arc<dyn Link>,
}

impl Ble {
    pub fn new(config: BleConfig) -> Result<Self> {
        let link = Arc::new(BtleplugLink::new(config.clone()));
        Self::with_link(config, link)
    }

    /// Build the connector over a supplied link. Tests use this.
    pub fn with_link(config: BleConfig, link: Arc<dyn Link>) -> Result<Self> {
        if config.compatibility.is_empty() {
            return Err(Error::Invalid(
                "BLE requires a compatibility identifier".into(),
            ));
        }
        let address = config.address.as_ref().is_some_and(|a| !a.is_empty());
        let name = config.name.as_ref().is_some_and(|n| !n.is_empty());
        if address == name {
            return Err(Error::Invalid(
                "BLE requires exactly one of address or name".into(),
            ));
        }
        if config.scan_timeout_ms == 0 || config.connect_timeout_ms == 0 {
            return Err(Error::Invalid("BLE timeouts must be positive".into()));
        }
        Ok(Self { config, link })
    }

    async fn attribute(&self, key: &str) -> Result<Attribute> {
        self.link()
            .await?
            .into_iter()
            .find(|attribute| self.key(attribute) == key)
            .ok_or_else(|| Error::NotFound(format!("characteristic {key}")))
    }

    async fn link(&self) -> Result<Vec<Attribute>> {
        self.link.attributes().await
    }

    /// `{service}.{characteristic}`, by short name where this connector knows one.
    fn key(&self, attribute: &Attribute) -> String {
        format!(
            "{}.{}",
            label(attribute.service, SERVICE_NAMES, "svc"),
            label(attribute.characteristic, CHARACTERISTIC_NAMES, "chr")
        )
    }
}

/// The short name for a UUID, else its number with the given prefix.
fn label(uuid: Uuid, names: &[(u16, &str)], prefix: &str) -> String {
    match short(uuid) {
        Some(number) => match names.iter().find(|(assigned, _)| *assigned == number) {
            Some((_, name)) => (*name).to_owned(),
            None => format!("{prefix}_{number:04x}"),
        },
        None => format!("{prefix}_{}", uuid.simple()),
    }
}

/// The 16-bit assigned number, when the UUID expands the Bluetooth base UUID.
fn short(uuid: Uuid) -> Option<u16> {
    let bits = uuid.as_u128();
    let number = (bits >> 96) as u16;
    (bits == BASE | ((number as u128) << 96)).then_some(number)
}

fn expand(assigned: u16) -> Uuid {
    Uuid::from_u128(BASE | ((assigned as u128) << 96))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unhex(text: &str) -> Result<Vec<u8>> {
    if text.is_empty() || !text.len().is_multiple_of(2) || text.len() / 2 > MAX_OCTETS {
        return Err(Error::Invalid(format!(
            "hex must be 1 to {MAX_OCTETS} octets as pairs of hex digits"
        )));
    }
    (0..text.len())
        .step_by(2)
        .map(|at| {
            u8::from_str_radix(&text[at..at + 2], 16)
                .map_err(|_| Error::Invalid("hex must contain only hex digits".into()))
        })
        .collect()
}

/// The decoded value for the attributes this connector understands. Everything else stays
/// raw hex, because the octets of an unknown characteristic have no defined meaning.
fn decode(characteristic: Uuid, bytes: &[u8]) -> Option<Value> {
    let assigned = short(characteristic)?;
    match assigned {
        0x2a19 => bytes.first().map(|percent| json!({"percent": percent})),
        0x2a00 | 0x2a24 | 0x2a25 | 0x2a26 | 0x2a29 => String::from_utf8(bytes.to_vec())
            .ok()
            .map(|text| json!({ "text": text })),
        _ => None,
    }
}

#[async_trait]
impl Connector for Ble {
    fn kind(&self) -> &str {
        "ble"
    }

    async fn attach(&self) -> Result<()> {
        self.link.connect().await
    }

    async fn identify(&self) -> Result<BTreeMap<String, String>> {
        let mut identity = self.link.describe().await?;
        let attributes = self.link().await?;
        for (assigned, field) in IDENTITY {
            let uuid = expand(*assigned);
            if !attributes.iter().any(|attribute| {
                attribute.characteristic == uuid
                    && attribute.properties.contains(CharPropFlags::READ)
            }) {
                continue;
            }
            if let Ok(bytes) = self.link.read(uuid).await
                && let Ok(text) = String::from_utf8(bytes)
                && !text.is_empty()
            {
                identity.insert((*field).to_owned(), text);
            }
        }
        Ok(identity)
    }

    async fn discover(&self) -> Result<Report> {
        let mut capabilities = Vec::new();
        for attribute in self.link().await? {
            let key = self.key(&attribute);
            let flags = attribute.properties;
            let readable = flags.contains(CharPropFlags::READ);
            let writable =
                flags.intersects(CharPropFlags::WRITE | CharPropFlags::WRITE_WITHOUT_RESPONSE);
            let notifies = flags.intersects(CharPropFlags::NOTIFY | CharPropFlags::INDICATE);
            let evidence = vec![Evidence {
                source: "ble-gatt".into(),
                artifact: None,
                note: format!(
                    "service {} characteristic {} properties {:#04x}",
                    attribute.service,
                    attribute.characteristic,
                    flags.bits()
                ),
            }];
            if readable {
                capabilities.push(Capability {
                    key: key.clone(),
                    description: format!("Read GATT characteristic {}.", attribute.characteristic),
                    kind: CapabilityKind::PropertyRead,
                    input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
                    output_schema: json!({"type":"object"}),
                    effect: Effect::Observe,
                    origin: Origin::Device,
                    evidence: evidence.clone(),
                    units: BTreeMap::new(),
                    coordinates: BTreeMap::new(),
                    calibrations: vec![],
                    stop: None,
                    cancellation: false,
                });
            } else if notifies {
                // A characteristic that only notifies has no read, so its capability is the
                // event itself. `watch` publishes on the same key.
                capabilities.push(Capability {
                    key: key.clone(),
                    description: format!(
                        "Notifications from GATT characteristic {}.",
                        attribute.characteristic
                    ),
                    kind: CapabilityKind::Event,
                    input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
                    output_schema: json!({"type":"object"}),
                    effect: Effect::Observe,
                    origin: Origin::Device,
                    evidence: evidence.clone(),
                    units: BTreeMap::new(),
                    coordinates: BTreeMap::new(),
                    calibrations: vec![],
                    stop: None,
                    cancellation: false,
                });
            }
            if writable {
                capabilities.push(Capability {
                    key: format!("{key}.write"),
                    description: format!(
                        "Write GATT characteristic {}. The device declares that this characteristic accepts a write; it does not declare what the write does.",
                        attribute.characteristic
                    ),
                    kind: CapabilityKind::PropertyWrite,
                    input_schema: json!({
                        "type":"object",
                        "properties":{"hex":{"type":"string","pattern":HEX_PATTERN}},
                        "required":["hex"],
                        "additionalProperties":false
                    }),
                    output_schema: json!({"type":"object"}),
                    effect: Effect::Unknown,
                    origin: Origin::Device,
                    evidence,
                    units: BTreeMap::new(),
                    coordinates: BTreeMap::new(),
                    calibrations: vec![],
                    stop: None,
                    cancellation: false,
                });
            }
        }
        Ok(Report {
            identity: BTreeMap::new(),
            compatibility: self.config.compatibility.clone(),
            capabilities,
        })
    }

    async fn enumerate(&self) -> Result<DiscoveryReport> {
        Ok(DiscoveryReport {
            report: self.discover().await?,
            complete: true,
            limitations: vec![
                "characteristic effects are unknown until an operator classifies them".into(),
                "descriptors are not read".into(),
                "writes without response report acknowledgement only".into(),
            ],
        })
    }

    async fn validate(&self, key: &str, input: &Value) -> Result<()> {
        match key.strip_suffix(".write") {
            Some(read_key) => {
                let text = input
                    .get("hex")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Invalid("hex is required".into()))?;
                unhex(text)?;
                self.attribute(read_key).await.map(|_| ())
            }
            None => self.attribute(key).await.map(|_| ()),
        }
    }

    async fn execute(&self, key: &str, input: Value, _context: Context) -> Result<Outcome> {
        let started = std::time::Instant::now();
        match key.strip_suffix(".write") {
            Some(read_key) => {
                let attribute = self.attribute(read_key).await?;
                let text = input
                    .get("hex")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::Invalid("hex is required".into()))?;
                let bytes = unhex(text)?;
                // With response the device confirms the write. Without response nothing
                // confirms it, so the operation is acknowledged, not completed.
                let with_response = attribute.properties.contains(CharPropFlags::WRITE);
                self.link
                    .write(attribute.characteristic, &bytes, with_response)
                    .await?;
                let value = json!({"hex": text, "with_response": with_response});
                let mut outcome = if with_response {
                    Outcome::completed(value)
                } else {
                    Outcome::acknowledged(value)
                };
                outcome.round_trip_ms = Some(started.elapsed().as_millis() as u64);
                Ok(outcome)
            }
            None => {
                let attribute = self.attribute(key).await?;
                if !attribute.properties.contains(CharPropFlags::READ) {
                    return Err(Error::Unsupported(format!(
                        "characteristic {key} does not permit a read; observe its notifications"
                    )));
                }
                let bytes = self.link.read(attribute.characteristic).await?;
                let mut value = json!({"hex": hex(&bytes)});
                if let Some(decoded) = decode(attribute.characteristic, &bytes) {
                    value["decoded"] = decoded;
                }
                let mut outcome = Outcome::completed(value);
                outcome.round_trip_ms = Some(started.elapsed().as_millis() as u64);
                Ok(outcome)
            }
        }
    }

    async fn watch(
        &self,
        machine: Id,
        observations: Observations,
        cancel: CancellationToken,
    ) -> Result<()> {
        let attributes = self.link().await?;
        let subscribe: Vec<Uuid> = attributes
            .iter()
            .filter(|attribute| {
                attribute
                    .properties
                    .intersects(CharPropFlags::NOTIFY | CharPropFlags::INDICATE)
            })
            .map(|attribute| attribute.characteristic)
            .collect();
        if subscribe.is_empty() {
            cancel.cancelled().await;
            return Ok(());
        }
        let topics: BTreeMap<Uuid, String> = attributes
            .iter()
            .map(|attribute| (attribute.characteristic, self.key(attribute)))
            .collect();
        let mut stream = self.link.notifications(&subscribe).await?;
        loop {
            let (characteristic, bytes) = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                next = stream.next() => match next {
                    Some(notification) => notification,
                    // The peripheral stopped sending. The controller marks the connection
                    // unavailable, and a later discovery reconnects it.
                    None => return Err(Error::Unavailable("notification stream ended".into())),
                },
            };
            let mut value = json!({"hex": hex(&bytes)});
            if let Some(decoded) = decode(characteristic, &bytes) {
                value["decoded"] = decoded;
            }
            let topic = topics
                .get(&characteristic)
                .cloned()
                .unwrap_or_else(|| format!("chr_{}", characteristic.simple()));
            observations
                .publish(Observation {
                    sequence: 0,
                    machine,
                    topic,
                    captured_at: now(),
                    received_at: now(),
                    frame: None,
                    calibration: None,
                    value,
                    critical: false,
                })
                .await?;
        }
    }
}

/// The btleplug implementation of `Link`.
pub struct BtleplugLink {
    config: BleConfig,
    peripheral: Mutex<Option<Peripheral>>,
}

impl BtleplugLink {
    pub fn new(config: BleConfig) -> Self {
        Self {
            config,
            peripheral: Mutex::new(None),
        }
    }

    async fn peripheral(&self) -> Result<Peripheral> {
        self.peripheral
            .lock()
            .await
            .clone()
            .ok_or_else(|| Error::Unavailable("the BLE peripheral is not connected".into()))
    }

    async fn characteristic(&self, characteristic: Uuid) -> Result<Characteristic> {
        self.peripheral()
            .await?
            .characteristics()
            .into_iter()
            .find(|found| found.uuid == characteristic)
            .ok_or_else(|| Error::NotFound(format!("characteristic {characteristic}")))
    }

    /// Whether a discovered peripheral is the configured one.
    async fn matches(&self, peripheral: &Peripheral) -> bool {
        if let Some(address) = &self.config.address {
            // macOS reports a zero address, so compare the peripheral identifier too.
            let identifier = peripheral.id().to_string();
            return peripheral
                .address()
                .to_string()
                .eq_ignore_ascii_case(address)
                || identifier.eq_ignore_ascii_case(address);
        }
        let Some(name) = &self.config.name else {
            return false;
        };
        matches!(
            peripheral.properties().await,
            Ok(Some(properties))
                if properties.local_name.as_deref() == Some(name.as_str())
        )
    }
}

fn transport(error: btleplug::Error) -> Error {
    match error {
        btleplug::Error::PermissionDenied => {
            Error::Denied("the operating system refused Bluetooth access to this process".into())
        }
        btleplug::Error::NotSupported(what) => Error::Unsupported(what),
        btleplug::Error::TimedOut(after) => {
            Error::Timeout(format!("BLE transport after {} ms", after.as_millis()))
        }
        other => Error::Unavailable(format!("BLE transport: {other}")),
    }
}

#[async_trait]
impl Link for BtleplugLink {
    async fn connect(&self) -> Result<()> {
        if let Some(peripheral) = self.peripheral.lock().await.clone()
            && peripheral.is_connected().await.unwrap_or(false)
        {
            return Ok(());
        }
        let manager = Manager::new().await.map_err(transport)?;
        let adapter = manager
            .adapters()
            .await
            .map_err(transport)?
            .into_iter()
            .next()
            .ok_or_else(|| Error::Unavailable("no Bluetooth adapter".into()))?;
        adapter
            .start_scan(ScanFilter::default())
            .await
            .map_err(transport)?;
        let deadline =
            std::time::Instant::now() + Duration::from_millis(self.config.scan_timeout_ms);
        let found = loop {
            let mut matched = None;
            for peripheral in adapter.peripherals().await.map_err(transport)? {
                if self.matches(&peripheral).await {
                    matched = Some(peripheral);
                    break;
                }
            }
            if let Some(peripheral) = matched {
                break Some(peripheral);
            }
            if std::time::Instant::now() >= deadline {
                break None;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        let _ = adapter.stop_scan().await;
        let peripheral = found.ok_or_else(|| {
            Error::Unavailable(format!(
                "no BLE peripheral matched within {} ms",
                self.config.scan_timeout_ms
            ))
        })?;
        peripheral
            .connect_with_timeout(Duration::from_millis(self.config.connect_timeout_ms))
            .await
            .map_err(transport)?;
        peripheral
            .discover_services_with_timeout(Duration::from_millis(self.config.connect_timeout_ms))
            .await
            .map_err(transport)?;
        *self.peripheral.lock().await = Some(peripheral);
        Ok(())
    }

    async fn describe(&self) -> Result<BTreeMap<String, String>> {
        let peripheral = self.peripheral().await?;
        let mut identity = BTreeMap::from([
            ("address".to_owned(), peripheral.address().to_string()),
            ("peripheral_id".to_owned(), peripheral.id().to_string()),
        ]);
        if let Ok(Some(properties)) = peripheral.properties().await
            && let Some(name) = properties.local_name
        {
            identity.insert("local_name".to_owned(), name);
        }
        Ok(identity)
    }

    async fn attributes(&self) -> Result<Vec<Attribute>> {
        Ok(self
            .peripheral()
            .await?
            .characteristics()
            .into_iter()
            .map(|found| Attribute {
                service: found.service_uuid,
                characteristic: found.uuid,
                properties: found.properties,
            })
            .collect())
    }

    async fn read(&self, characteristic: Uuid) -> Result<Vec<u8>> {
        let found = self.characteristic(characteristic).await?;
        self.peripheral()
            .await?
            .read(&found)
            .await
            .map_err(transport)
    }

    async fn write(&self, characteristic: Uuid, data: &[u8], with_response: bool) -> Result<()> {
        let found = self.characteristic(characteristic).await?;
        let write_type = if with_response {
            WriteType::WithResponse
        } else {
            WriteType::WithoutResponse
        };
        self.peripheral()
            .await?
            .write(&found, data, write_type)
            .await
            .map_err(transport)
    }

    async fn notifications(&self, subscribe: &[Uuid]) -> Result<Notifications> {
        let peripheral = self.peripheral().await?;
        // Take the stream before subscribing. On macOS the stream is a broadcast receiver
        // created at this call, so a value sent before it exists is lost.
        let stream = peripheral.notifications().await.map_err(transport)?;
        for characteristic in subscribe {
            let found = self.characteristic(*characteristic).await?;
            peripheral.subscribe(&found).await.map_err(transport)?;
        }
        Ok(Box::pin(stream.map(|notification| {
            (notification.uuid, notification.value)
        })))
    }
}
