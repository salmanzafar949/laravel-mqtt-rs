//! Connection settings, read from `MQTT_*` environment variables.

use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use laravel::config::Env;
use laravel::{Error, Result};
use rumqttc::Transport;
use rumqttc::v5::mqttbytes::v5::LastWill as WireLastWill;
use serde::{Deserialize, Serialize};

use crate::topic::validate_topic;

/// The largest packet MQTT can carry (a 4-byte remaining length plus the fixed header).
const MAX_PACKET_SIZE: u32 = 268_435_460;

/// Keep-alive intervals below this make rumqttc panic.
const MIN_KEEP_ALIVE: Duration = Duration::from_secs(5);
/// Unacknowledged QoS 1 and 2 messages a broker may send a subscriber at once.
pub(crate) const RECEIVE_MAXIMUM: u16 = 64;
/// The most publishes a connection keeps awaiting acknowledgement at once.
pub(crate) const MAX_INFLIGHT: u16 = 100;
/// MQTT carries the keep-alive interval in 16 bits.
const MAX_KEEP_ALIVE: Duration = Duration::from_secs(65_535);

/// Messages a connection may have in flight. Publishes send one; subscribers only acknowledge.
const OUTGOING_INFLIGHT: u16 = 16;

/// MQTT quality of service.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub enum QoS {
    /// QoS 0: fire and forget.
    #[default]
    AtMostOnce,
    /// QoS 1: acknowledged by the broker, may arrive more than once.
    AtLeastOnce,
    /// QoS 2: delivered exactly once.
    ExactlyOnce,
}

impl QoS {
    /// The QoS level as a number: 0, 1 or 2.
    pub fn level(self) -> u8 {
        match self {
            Self::AtMostOnce => 0,
            Self::AtLeastOnce => 1,
            Self::ExactlyOnce => 2,
        }
    }

    pub(crate) fn to_rumqttc(self) -> rumqttc::v5::mqttbytes::QoS {
        match self {
            Self::AtMostOnce => rumqttc::v5::mqttbytes::QoS::AtMostOnce,
            Self::AtLeastOnce => rumqttc::v5::mqttbytes::QoS::AtLeastOnce,
            Self::ExactlyOnce => rumqttc::v5::mqttbytes::QoS::ExactlyOnce,
        }
    }

    pub(crate) fn from_rumqttc(qos: rumqttc::v5::mqttbytes::QoS) -> Self {
        match qos {
            rumqttc::v5::mqttbytes::QoS::AtMostOnce => Self::AtMostOnce,
            rumqttc::v5::mqttbytes::QoS::AtLeastOnce => Self::AtLeastOnce,
            rumqttc::v5::mqttbytes::QoS::ExactlyOnce => Self::ExactlyOnce,
        }
    }

    pub(crate) fn to_v311(self) -> rumqttc::QoS {
        match self {
            Self::AtMostOnce => rumqttc::QoS::AtMostOnce,
            Self::AtLeastOnce => rumqttc::QoS::AtLeastOnce,
            Self::ExactlyOnce => rumqttc::QoS::ExactlyOnce,
        }
    }

    pub(crate) fn from_v311(qos: rumqttc::QoS) -> Self {
        match qos {
            rumqttc::QoS::AtMostOnce => Self::AtMostOnce,
            rumqttc::QoS::AtLeastOnce => Self::AtLeastOnce,
            rumqttc::QoS::ExactlyOnce => Self::ExactlyOnce,
        }
    }
}

/// The MQTT protocol version a connection speaks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Protocol {
    /// MQTT 5: reason codes, message properties, session expiry and flow control.
    #[default]
    V5,
    /// MQTT 3.1.1, for brokers and devices that don't speak MQTT 5. Message properties aren't
    /// available, and a broker can't say why it refuses a publish.
    V311,
}

/// Parses `5` or `3.1.1` (also `5.0`, `v5`, `311` and `v3.1.1`), so `MQTT_PROTOCOL=4` stops the
/// application from starting.
impl FromStr for Protocol {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, String> {
        let lower = value.trim().to_ascii_lowercase();

        match lower.strip_prefix('v').unwrap_or(&lower) {
            "5" | "5.0" => Ok(Self::V5),
            "3.1.1" | "311" => Ok(Self::V311),
            _ => Err(format!("expected 5 or 3.1.1, got `{}`", value.trim())),
        }
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::V5 => "MQTT 5",
            Self::V311 => "MQTT 3.1.1",
        })
    }
}

impl TryFrom<u8> for QoS {
    type Error = Error;

    fn try_from(level: u8) -> Result<Self> {
        match level {
            0 => Ok(Self::AtMostOnce),
            1 => Ok(Self::AtLeastOnce),
            2 => Ok(Self::ExactlyOnce),
            _ => Err(Error::msg(format!(
                "MQTT QoS must be 0, 1 or 2, not {level}"
            ))),
        }
    }
}

/// Parses `0`, `1` or `2`, so `MQTT_QOS=3` stops the application from starting.
impl FromStr for QoS {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, String> {
        match value.trim() {
            "0" => Ok(Self::AtMostOnce),
            "1" => Ok(Self::AtLeastOnce),
            "2" => Ok(Self::ExactlyOnce),
            other => Err(format!("expected 0, 1 or 2, got `{other}`")),
        }
    }
}

impl fmt::Display for QoS {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.level())
    }
}

/// Every broker connection, keyed by name.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct MqttConfig {
    /// The connection used when none is named (`MQTT_CONNECTION`, default `default`).
    pub default: String,
    /// The connections. `default` is read from the `MQTT_*` variables; add more in code.
    pub connections: BTreeMap<String, ConnectionConfig>,
}

impl MqttConfig {
    /// A configuration with one connection, `default`.
    pub fn new(default: ConnectionConfig) -> Self {
        Self {
            default: "default".to_owned(),
            connections: BTreeMap::from([("default".to_owned(), default)]),
        }
    }

    /// Add (or replace) a named connection.
    pub fn with_connection(
        mut self,
        name: impl Into<String>,
        connection: ConnectionConfig,
    ) -> Self {
        self.connections.insert(name.into(), connection);
        self
    }

    /// Read the `default` connection from the environment.
    pub fn from_env(env: &Env) -> Self {
        Self {
            default: env
                .get("MQTT_CONNECTION")
                .unwrap_or_else(|| "default".to_owned()),
            connections: BTreeMap::from([("default".to_owned(), ConnectionConfig::from_env(env))]),
        }
    }

    /// The connection called `name` (or the default one) and its name.
    pub fn connection<'a>(
        &'a self,
        name: Option<&'a str>,
    ) -> Result<(&'a str, &'a ConnectionConfig)> {
        let name = name.unwrap_or(&self.default);

        self.connections
            .get(name)
            .map(|connection| (name, connection))
            .ok_or_else(|| {
                let hint = if name == self.default {
                    " (check MQTT_CONNECTION)"
                } else {
                    ""
                };

                Error::msg(format!(
                    "the MQTT connection `{name}` isn't configured{hint}"
                ))
            })
    }

    /// Check every connection; run at boot so a misconfiguration stops the application.
    pub(crate) fn validate(&self) -> Result<()> {
        self.connection(None)?;

        for (name, connection) in &self.connections {
            connection
                .validate()
                .map_err(|error| Error::msg(format!("MQTT connection `{name}`: {error}")))?;
        }

        Ok(())
    }
}

/// The Last Will the broker publishes when a subscriber's connection drops uncleanly.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LastWill {
    /// The topic to publish the will to.
    pub topic: String,
    /// The will's payload.
    pub message: String,
    /// The will's quality of service.
    pub qos: QoS,
    /// Whether the broker retains the will.
    pub retain: bool,
}

impl LastWill {
    /// A will on `topic` with `message`, at QoS 0 and not retained.
    pub fn new(topic: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            message: message.into(),
            qos: QoS::AtMostOnce,
            retain: false,
        }
    }
}

/// How to reach one broker.
#[derive(Clone)]
#[non_exhaustive]
pub struct ConnectionConfig {
    /// Host name or IP address (`MQTT_HOST`).
    pub host: String,
    /// The protocol version (`MQTT_PROTOCOL`: `5`, the default, or `3.1.1`).
    pub protocol: Protocol,
    /// Over MQTT 3.1.1, how many QoS 1 and 2 publishes may await their acknowledgement at once
    /// (`MQTT_MAX_INFLIGHT`, 1 to 100, default 20). Keep it at or below the broker's limit (Mosquitto's
    /// `max_inflight_messages`, 20 by default): an MQTT 3.1.1 broker can't announce it, and
    /// drops what's over it while still acknowledging it. MQTT 5 brokers announce their limit,
    /// so it isn't used there.
    pub max_inflight: u16,
    /// Port (`MQTT_PORT`, default 1883, or 8883 with TLS).
    pub port: u16,
    /// Client id for subscribers (`MQTT_CLIENT_ID`). Publishes always use a random one.
    pub client_id: Option<String>,
    /// `MQTT_USERNAME`.
    pub username: Option<String>,
    /// `MQTT_PASSWORD`. Never printed by `Debug`.
    pub password: Option<String>,
    /// How long to wait for the broker: connecting and acknowledgements (`MQTT_TIMEOUT`, seconds).
    pub timeout: Duration,
    /// Keep-alive interval (`MQTT_KEEPALIVE`, seconds).
    pub keep_alive: Duration,
    /// Default QoS (`MQTT_QOS`).
    pub qos: QoS,
    /// Default retain flag for publishes (`MQTT_RETAIN`).
    pub retain: bool,
    /// Start subscribers with a clean session (`MQTT_CLEAN_SESSION`, default true).
    pub clean_session: bool,
    /// How long the broker keeps a persistent session after a disconnect (`MQTT_SESSION_EXPIRY`, seconds).
    pub session_expiry: u32,
    /// Use TLS (`MQTT_TLS`). Also on when a CA file is set.
    pub tls: bool,
    /// PEM certificate authorities to trust instead of the system's (`MQTT_CERT_FILE`).
    pub ca_file: Option<PathBuf>,
    /// PEM client certificate for mutual TLS (`MQTT_LOCAL_CERT`).
    pub client_cert: Option<PathBuf>,
    /// PEM client private key for mutual TLS (`MQTT_LOCAL_PK`).
    pub client_key: Option<PathBuf>,
    /// Last Will for subscribers (`MQTT_LAST_WILL_*`).
    pub last_will: Option<LastWill>,
}

impl ConnectionConfig {
    /// A plain connection to `host` on port 1883 with the defaults.
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            protocol: Protocol::V5,
            max_inflight: 20,
            port: 1883,
            client_id: None,
            username: None,
            password: None,
            timeout: Duration::from_secs(10),
            keep_alive: Duration::from_secs(60),
            qos: QoS::AtMostOnce,
            retain: false,
            clean_session: true,
            session_expiry: 3600,
            tls: false,
            ca_file: None,
            client_cert: None,
            client_key: None,
            last_will: None,
        }
    }

    /// Read a connection from the `MQTT_*` environment variables.
    pub fn from_env(env: &Env) -> Self {
        let defaults = Self::new(
            env.get::<String>("MQTT_HOST")
                .unwrap_or_else(|| "127.0.0.1".to_owned()),
        );
        let ca_file: Option<PathBuf> = env.get("MQTT_CERT_FILE");
        let tls = env.get("MQTT_TLS").unwrap_or(false) || ca_file.is_some();
        // Zero or negative becomes ZERO, which `validate` reports at boot.
        let seconds = |key: &str, default: Duration| {
            env.get::<f64>(key).map_or(default, |seconds| {
                if seconds.is_finite() && seconds > 0.0 {
                    Duration::from_secs_f64(seconds)
                } else {
                    Duration::ZERO
                }
            })
        };

        let last_will = env
            .get::<String>("MQTT_LAST_WILL_TOPIC")
            .map(|topic| LastWill {
                topic,
                message: env.get("MQTT_LAST_WILL_MESSAGE").unwrap_or_default(),
                qos: env.get("MQTT_LAST_WILL_QOS").unwrap_or_default(),
                retain: env.get("MQTT_LAST_WILL_RETAIN").unwrap_or(false),
            });

        Self {
            protocol: env.get("MQTT_PROTOCOL").unwrap_or_default(),
            max_inflight: env
                .get("MQTT_MAX_INFLIGHT")
                .unwrap_or(defaults.max_inflight),
            port: env
                .get("MQTT_PORT")
                .unwrap_or(if tls { 8883 } else { 1883 }),
            client_id: env.get("MQTT_CLIENT_ID"),
            username: env.get("MQTT_USERNAME"),
            password: env.get("MQTT_PASSWORD"),
            timeout: seconds("MQTT_TIMEOUT", defaults.timeout),
            keep_alive: seconds("MQTT_KEEPALIVE", defaults.keep_alive),
            qos: env.get("MQTT_QOS").unwrap_or_default(),
            retain: env.get("MQTT_RETAIN").unwrap_or(false),
            clean_session: env.get("MQTT_CLEAN_SESSION").unwrap_or(true),
            session_expiry: env
                .get("MQTT_SESSION_EXPIRY")
                .unwrap_or(defaults.session_expiry),
            tls,
            ca_file,
            client_cert: env.get("MQTT_LOCAL_CERT"),
            client_key: env.get("MQTT_LOCAL_PK"),
            last_will,
            ..defaults
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.host.trim().is_empty() {
            return Err(Error::msg("the host (`host`, MQTT_HOST) is empty"));
        }

        if self.port == 0 {
            return Err(Error::msg("the port (`port`, MQTT_PORT) can't be 0"));
        }

        if !(1..=MAX_INFLIGHT).contains(&self.max_inflight) {
            return Err(Error::msg(format!(
                "the in-flight limit (`max_inflight`, MQTT_MAX_INFLIGHT) must be from 1 to {MAX_INFLIGHT}"
            )));
        }

        if self.timeout.is_zero() {
            return Err(Error::msg(
                "the timeout (`timeout`, MQTT_TIMEOUT) must be more than 0 seconds",
            ));
        }

        if self.keep_alive < MIN_KEEP_ALIVE {
            return Err(Error::msg(format!(
                "the keep-alive interval (`keep_alive`, MQTT_KEEPALIVE) must be at least {} seconds",
                MIN_KEEP_ALIVE.as_secs()
            )));
        }

        if self.keep_alive > MAX_KEEP_ALIVE {
            return Err(Error::msg(format!(
                "the keep-alive interval (`keep_alive`, MQTT_KEEPALIVE) can be at most {} seconds, MQTT's limit",
                MAX_KEEP_ALIVE.as_secs()
            )));
        }

        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err(Error::msg(
                "mutual TLS needs both a client certificate (`client_cert`, MQTT_LOCAL_CERT) and its private key (`client_key`, MQTT_LOCAL_PK)",
            ));
        }

        if self.client_cert.is_some() && self.ca_file.is_none() {
            return Err(Error::msg(
                "mutual TLS needs the broker's CA file as well (`ca_file`, MQTT_CERT_FILE)",
            ));
        }

        if let Some(will) = &self.last_will {
            validate_topic(&will.topic)
                .map_err(|error| Error::msg(format!("the Last Will topic: {error}")))?;
        }

        if !self.clean_session && self.client_id.is_none() {
            return Err(Error::msg(
                "a persistent session (`clean_session = false`, MQTT_CLEAN_SESSION=false) needs a fixed client id (`client_id`, MQTT_CLIENT_ID)",
            ));
        }

        Ok(())
    }

    /// rumqttc options for one connection.
    ///
    /// Publishes are short-lived: a clean session, no Last Will. Subscribers get the Last Will,
    /// and a persistent session only with a fixed client id.
    /// Network settings both protocol versions share.
    fn network_options(&self) -> rumqttc::NetworkOptions {
        let mut network = rumqttc::NetworkOptions::new();
        // Without TCP_NODELAY, Nagle's algorithm holds small packets back while earlier ones
        // await a TCP ack, which stalls a mix of QoS 0 and QoS 1/2 publishes.
        network.set_tcp_nodelay(true);
        // Whole seconds only; round up so our own (exact) timeout fires first.
        network.set_connection_timeout(self.connect_timeout_secs());
        network
    }

    fn connect_timeout_secs(&self) -> u64 {
        self.timeout.as_secs_f64().ceil().max(1.0) as u64
    }

    fn is_persistent(&self, subscriber: bool) -> bool {
        subscriber && !self.clean_session && self.client_id.is_some()
    }

    /// rumqttc options for an MQTT 3.1.1 connection, and its network settings (which rumqttc
    /// keeps on the event loop).
    pub(crate) fn options_v311(
        &self,
        client_id: &str,
        subscriber: bool,
    ) -> Result<(rumqttc::MqttOptions, rumqttc::NetworkOptions)> {
        let mut options = rumqttc::MqttOptions::new(client_id, &self.host, self.port);

        options.set_keep_alive(self.keep_alive.max(MIN_KEEP_ALIVE));
        options.set_max_packet_size(MAX_PACKET_SIZE as usize, MAX_PACKET_SIZE as usize);
        options.set_inflight(OUTGOING_INFLIGHT);
        options.set_manual_acks(subscriber);
        // The session lasts until the broker expires it; MQTT 3.1.1 can't say how long.
        options.set_clean_session(!self.is_persistent(subscriber));

        if let Some(username) = &self.username {
            options.set_credentials(username, self.password.clone().unwrap_or_default());
        }

        if subscriber && let Some(will) = &self.last_will {
            options.set_last_will(rumqttc::LastWill::new(
                &will.topic,
                will.message.clone(),
                will.qos.to_v311(),
                will.retain,
            ));
        }

        if self.tls {
            options.set_transport(self.transport()?);
        }

        Ok((options, self.network_options()))
    }

    /// rumqttc options for an MQTT 5 connection.
    pub(crate) fn options_v5(
        &self,
        client_id: &str,
        subscriber: bool,
    ) -> Result<rumqttc::v5::MqttOptions> {
        let mut options = rumqttc::v5::MqttOptions::new(client_id, &self.host, self.port);

        // Validated at boot; clamp anyway so a connection built in code can't panic in rumqttc.
        options.set_keep_alive(self.keep_alive.max(MIN_KEEP_ALIVE));
        // rumqttc accepts only 10 KB packets by default; allow anything MQTT can carry.
        options.set_max_packet_size(Some(MAX_PACKET_SIZE));
        // Whole seconds only; round up so our own (exact) timeout fires first.
        options.set_connection_timeout(self.connect_timeout_secs());
        options.set_network_options(self.network_options());
        // rumqttc sizes its in-flight table for 65,535 messages (~13 MB) unless told otherwise.
        options.set_outgoing_inflight_upper_limit(OUTGOING_INFLIGHT);
        // Subscribers acknowledge a message once the application is done with it.
        options.set_manual_acks(subscriber);

        if subscriber {
            // Bounds the unacknowledged messages the broker sends ahead of the application.
            options.set_receive_maximum(Some(RECEIVE_MAXIMUM));
        }

        if let Some(username) = &self.username {
            options.set_credentials(username, self.password.clone().unwrap_or_default());
        }

        let persistent = self.is_persistent(subscriber);
        options.set_clean_start(!persistent);
        options.set_session_expiry_interval(persistent.then_some(self.session_expiry));

        if subscriber && let Some(will) = &self.last_will {
            options.set_last_will(WireLastWill::new(
                &will.topic,
                will.message.clone(),
                will.qos.to_rumqttc(),
                will.retain,
                None,
            ));
        }

        if self.tls {
            options.set_transport(self.transport()?);
        }

        Ok(options)
    }

    fn transport(&self) -> Result<Transport> {
        let read = |path: &PathBuf, what: &str| {
            std::fs::read(path).map_err(|error| {
                Error::msg(format!(
                    "can't read the MQTT {what} `{}`: {error}",
                    path.display()
                ))
            })
        };

        let Some(ca_file) = &self.ca_file else {
            return Ok(Transport::tls_with_default_config());
        };

        let client_auth = match (&self.client_cert, &self.client_key) {
            (Some(cert), Some(key)) => {
                Some((read(cert, "client certificate")?, read(key, "client key")?))
            }
            _ => None,
        };

        Ok(Transport::tls(read(ca_file, "CA file")?, client_auth, None))
    }
}

impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("protocol", &self.protocol)
            .field("client_id", &self.client_id)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "******"))
            .field("timeout", &self.timeout)
            .field("qos", &self.qos)
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}
