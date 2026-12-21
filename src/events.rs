//! Framework events for received messages.

use laravel::event::Event;
use laravel::queue::Queueable;

use crate::Message;

/// Dispatched by `mqtt:subscribe` for every message it receives, so you can handle MQTT
/// messages with ordinary (and queued) `#[listener]`s.
#[derive(Clone, Debug, Event, Queueable)]
pub struct MqttMessageReceived {
    /// The connection it arrived on.
    pub connection: String,
    /// The topic it was published to.
    pub topic: String,
    /// The raw payload.
    pub payload: Vec<u8>,
    /// The QoS it was delivered with: 0, 1 or 2.
    pub qos: u8,
    /// Whether it was a retained message.
    pub retain: bool,
    /// MQTT 5 user properties.
    pub user_properties: Vec<(String, String)>,
    /// MQTT 5 content type.
    pub content_type: Option<String>,
    /// MQTT 5 response topic.
    pub response_topic: Option<String>,
    /// MQTT 5 correlation data.
    pub correlation_data: Option<Vec<u8>>,
}

impl MqttMessageReceived {
    /// Build the event for `message`, received on `connection`.
    pub fn new(connection: impl Into<String>, message: &Message) -> Self {
        Self {
            connection: connection.into(),
            topic: message.topic.clone(),
            payload: message.payload.to_vec(),
            qos: message.qos.level(),
            retain: message.retain,
            user_properties: message.user_properties.clone(),
            content_type: message.content_type.clone(),
            response_topic: message.response_topic.clone(),
            correlation_data: message.correlation_data.as_ref().map(|data| data.to_vec()),
        }
    }

    /// The payload as UTF-8 text, if it is.
    pub fn text(&self) -> Option<&str> {
        std::str::from_utf8(&self.payload).ok()
    }
}
