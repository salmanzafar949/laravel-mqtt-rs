//! The `mqtt` notification channel: send framework notifications as MQTT messages.

use std::time::Duration;

use laravel::container::resolve;
use laravel::notification;
use laravel::{Error, Result};
use serde::{Deserialize, Serialize};

use crate::topic::validate_topic;
use crate::{Mqtt, QoS};

/// The MQTT notification channel.
///
/// Add a `#[via(MqttChannel)]` method returning an [`MqttNotification`] to a notification, and
/// implement `Receives<MqttChannel>` on the notifiable to give the topic it receives on:
///
/// ```ignore
/// use laravel::notification::{self, Receives};
/// use laravel_mqtt::{MqttChannel, MqttNotification};
///
/// #[notification]
/// impl DeviceAlert {
///     #[via(MqttChannel)]
///     fn mqtt(&self, _device: &Device) -> MqttNotification {
///         MqttNotification::new(self.text.clone())
///     }
/// }
///
/// impl Receives<MqttChannel> for Device {
///     fn route(&self) -> Option<String> {
///         Some(format!("devices/{}/alerts", self.id))
///     }
/// }
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct MqttChannel;

/// The MQTT message a notification sends: a payload, plus optionally its own topic, QoS,
/// retain flag, connection and MQTT 5 properties. Unset options use the connection's defaults.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MqttNotification {
    /// The payload.
    pub payload: Vec<u8>,
    /// A topic to use instead of the notifiable's route.
    pub topic: Option<String>,
    /// QoS level: 0, 1 or 2.
    pub qos: Option<u8>,
    /// Whether the broker retains the message.
    pub retain: Option<bool>,
    /// A named connection to publish on.
    pub connection: Option<String>,
    /// MQTT 5 content type.
    pub content_type: Option<String>,
    /// MQTT 5 user properties.
    pub user_properties: Vec<(String, String)>,
    /// MQTT 5 message expiry, in seconds.
    pub expiry_seconds: Option<u32>,
}

impl MqttNotification {
    /// A message with `payload`, sent to the notifiable's topic.
    pub fn new(payload: impl Into<Vec<u8>>) -> Self {
        Self {
            payload: payload.into(),
            ..Self::default()
        }
    }

    /// A message whose payload is `value` encoded as JSON, with content type
    /// `application/json` (left out on an MQTT 3.1.1 connection, which can't carry it).
    pub fn json<T: Serialize + ?Sized>(value: &T) -> Result<Self> {
        let payload = serde_json::to_vec(value)
            .map_err(|error| Error::msg(format!("couldn't encode the MQTT payload: {error}")))?;

        Ok(Self::new(payload).content_type(JSON))
    }

    /// Publish to `topic` instead of the notifiable's route.
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    /// The quality of service.
    pub fn qos(mut self, qos: QoS) -> Self {
        self.qos = Some(qos.level());
        self
    }

    /// Whether the broker retains the message.
    pub fn retain(mut self, retain: bool) -> Self {
        self.retain = Some(retain);
        self
    }

    /// Publish on a named connection.
    pub fn on(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    /// MQTT 5 content type.
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.content_type = Some(content_type.into());
        self
    }

    /// MQTT 5 user property.
    pub fn user_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.user_properties.push((key.into(), value.into()));
        self
    }

    /// MQTT 5: the broker drops the message if it isn't delivered within `ttl`.
    pub fn expires_in(mut self, ttl: Duration) -> Self {
        self.expiry_seconds = Some(u32::try_from(ttl.as_secs()).unwrap_or(u32::MAX).max(1));
        self
    }

    /// The payload as UTF-8 text, if it is. Handy in tests.
    pub fn text(&self) -> Option<&str> {
        std::str::from_utf8(&self.payload).ok()
    }
}

/// The content type `MqttNotification::json` sets.
const JSON: &str = "application/json";

/// Whether the named connection (or the default one) speaks MQTT 3.1.1.
fn is_mqtt311(connection: Option<&str>) -> bool {
    crate::mqtt::app_config().is_some_and(|config| {
        config
            .connection(connection)
            .is_ok_and(|(_, connection)| connection.protocol == crate::Protocol::V311)
    })
}

#[notification::channel(name = "mqtt")]
impl MqttChannel {
    async fn send(topic: String, message: MqttNotification) -> Result<()> {
        let mqtt = resolve::<Mqtt>().await?;
        let mqtt311 = is_mqtt311(message.connection.as_deref());
        let topic = message.topic.clone().unwrap_or(topic);
        let mut publish = mqtt.publish(topic, message.payload);

        if let Some(level) = message.qos {
            publish = publish.qos(QoS::try_from(level)?);
        }

        if let Some(retain) = message.retain {
            publish = publish.retain(retain);
        }

        if let Some(connection) = message.connection {
            publish = publish.on(connection);
        }

        if let Some(content_type) = message.content_type
            && !(mqtt311 && content_type == JSON)
        {
            publish = publish.content_type(content_type);
        }

        for (key, value) in message.user_properties {
            publish = publish.user_property(key, value);
        }

        if let Some(seconds) = message.expiry_seconds {
            publish = publish.expires_in(Duration::from_secs(u64::from(seconds)));
        }

        publish.await
    }

    /// Runs as the notification is built, so a bad message fails where it's sent (and in
    /// tests), not later on a queue worker.
    fn check(message: &MqttNotification) -> Result<()> {
        if let Some(topic) = &message.topic {
            validate_topic(topic)?;
        }

        if let Some(level) = message.qos {
            QoS::try_from(level)?;
        }

        if let Some(config) = crate::mqtt::app_config() {
            let (name, connection) = config.connection(message.connection.as_deref())?;

            if connection.protocol == crate::Protocol::V311 {
                let used = [
                    (!message.user_properties.is_empty(), "user properties"),
                    // `json` sets it on its own; MQTT 3.1.1 just goes without.
                    (
                        message
                            .content_type
                            .as_deref()
                            .is_some_and(|content_type| content_type != JSON),
                        "a content type",
                    ),
                    (message.expiry_seconds.is_some(), "a message expiry"),
                ];

                if let Some(problem) = crate::message::mqtt5_only(&used, name) {
                    return Err(laravel::Error::msg(format!(
                        "the MQTT notification has {problem}"
                    )));
                }
            }
        }

        Ok(())
    }
}
