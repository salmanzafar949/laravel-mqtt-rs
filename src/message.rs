//! A message received from, or recorded for, the broker.

use bytes::Bytes;
use laravel::{Error, Result};
use serde::de::DeserializeOwned;

use crate::{Protocol, QoS};

/// For an MQTT 3.1.1 connection: what's wrong with the MQTT 5 properties that are `used`
/// (`(used, name)` pairs), worded to follow "has", or `None` when none is used.
pub(crate) fn mqtt5_only(used: &[(bool, &str)], connection: &str) -> Option<String> {
    let names: Vec<&str> = used
        .iter()
        .filter_map(|&(used, name)| used.then_some(name))
        .collect();

    let (listed, verb) = match names.as_slice() {
        [] => return None,
        // Only "user properties" is plural on its own.
        [one] if one.ends_with("properties") => ((*one).to_owned(), "need"),
        [one] => ((*one).to_owned(), "needs"),
        [rest @ .., last] => (format!("{} and {last}", rest.join(", ")), "need"),
    };

    Some(format!(
        "{listed}, which {verb} MQTT 5, but the `{connection}` connection uses MQTT 3.1.1 (`protocol`, MQTT_PROTOCOL)"
    ))
}

/// An MQTT message: topic, payload and its MQTT 5 properties.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Message {
    /// The topic the message was published to.
    pub topic: String,
    /// The raw payload.
    pub payload: Bytes,
    /// The quality of service it was delivered (or published) with.
    pub qos: QoS,
    /// Whether the broker had retained it.
    pub retain: bool,
    /// MQTT 5 user properties, in order.
    pub user_properties: Vec<(String, String)>,
    /// MQTT 5 content type, e.g. `application/json`.
    pub content_type: Option<String>,
    /// MQTT 5 response topic, for request/response.
    pub response_topic: Option<String>,
    /// MQTT 5 correlation data, for request/response.
    pub correlation_data: Option<Bytes>,
    /// MQTT 5 message expiry interval in seconds, if set.
    pub expiry_seconds: Option<u32>,
}

impl Message {
    /// A message on `topic` with `payload`, at QoS 0 and without properties. Handy in tests.
    pub fn new(topic: impl Into<String>, payload: impl Into<Bytes>) -> Self {
        Self {
            topic: topic.into(),
            payload: payload.into(),
            qos: QoS::AtMostOnce,
            retain: false,
            user_properties: Vec::new(),
            content_type: None,
            response_topic: None,
            correlation_data: None,
            expiry_seconds: None,
        }
    }

    /// The payload as UTF-8 text.
    pub fn text(&self) -> Result<&str> {
        std::str::from_utf8(&self.payload).map_err(|_| {
            Error::msg(format!(
                "the MQTT message on `{}` isn't valid UTF-8",
                self.topic
            ))
        })
    }

    /// The payload decoded from JSON.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.payload).map_err(|error| {
            Error::msg(format!(
                "the MQTT message on `{}` isn't the expected JSON: {error}",
                self.topic
            ))
        })
    }

    /// The first user property called `name`.
    pub fn user_property(&self, name: &str) -> Option<&str> {
        self.user_properties
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    pub(crate) fn from_publish(publish: &rumqttc::v5::mqttbytes::v5::Publish) -> Self {
        let properties = publish.properties.clone().unwrap_or_default();

        Self {
            topic: String::from_utf8_lossy(&publish.topic).into_owned(),
            payload: publish.payload.clone(),
            qos: QoS::from_rumqttc(publish.qos),
            retain: publish.retain,
            user_properties: properties.user_properties,
            content_type: properties.content_type,
            response_topic: properties.response_topic,
            correlation_data: properties.correlation_data,
            expiry_seconds: properties.message_expiry_interval,
        }
    }

    /// MQTT 3.1.1 can't carry MQTT 5 properties: refuse to drop them silently.
    pub(crate) fn check_protocol(&self, protocol: Protocol, connection: &str) -> Result<()> {
        if protocol != Protocol::V311 {
            return Ok(());
        }

        let used = [
            (!self.user_properties.is_empty(), "user properties"),
            (self.content_type.is_some(), "a content type"),
            (self.response_topic.is_some(), "a response topic"),
            (self.correlation_data.is_some(), "correlation data"),
            (self.expiry_seconds.is_some(), "a message expiry"),
        ];

        match mqtt5_only(&used, connection) {
            Some(problem) => Err(Error::msg(format!(
                "the MQTT message on `{}` has {problem}",
                crate::topic::shorten(&self.topic)
            ))),
            None => Ok(()),
        }
    }

    /// A message received over MQTT 3.1.1, which carries no properties.
    pub(crate) fn from_v311(publish: &rumqttc::Publish) -> Self {
        Self {
            topic: publish.topic.clone(),
            payload: publish.payload.clone(),
            qos: QoS::from_v311(publish.qos),
            retain: publish.retain,
            user_properties: Vec::new(),
            content_type: None,
            response_topic: None,
            correlation_data: None,
            expiry_seconds: None,
        }
    }
}
