//! The queued publish behind `PendingPublish::queue`.

use laravel::Result;
use laravel::container::Inject;
use laravel::queue::{Attempt, Queueable, job};

use crate::connection::Refused;
use crate::{Message, Mqtt, QoS};

/// Publishes a message from a queue worker. Dispatched by `mqtt.publish(..).queue()`.
///
/// A failed publish is retried up to 5 times in all, waiting 5 s, 30 s, 2 min and 2 min between
/// attempts, then recorded as failed. A message the broker rejects, or that's larger than it
/// accepts, fails at once: sending it again wouldn't help.
#[derive(Queueable)]
pub struct PublishMqttMessage {
    /// The named connection, or `None` for the default.
    pub connection: Option<String>,
    /// The topic to publish to.
    pub topic: String,
    /// The message payload.
    pub payload: Vec<u8>,
    /// The quality of service: 0, 1 or 2.
    pub qos: u8,
    /// Whether the broker retains the message.
    pub retain: bool,
    /// MQTT 5 user properties, in order.
    pub user_properties: Vec<(String, String)>,
    /// MQTT 5 content type.
    pub content_type: Option<String>,
    /// MQTT 5 response topic.
    pub response_topic: Option<String>,
    /// MQTT 5 correlation data.
    pub correlation_data: Option<Vec<u8>>,
    /// MQTT 5 message expiry, in seconds, counted from `queued_at`.
    pub expiry_seconds: Option<u32>,
    /// When the message was queued, in seconds since the Unix epoch. A message with an expiry
    /// is published with what's left of it, or not at all once it has run out.
    pub queued_at: Option<u64>,
}

impl PublishMqttMessage {
    pub(crate) fn from_message(connection: Option<String>, message: &Message) -> Self {
        Self {
            connection,
            topic: message.topic.clone(),
            payload: message.payload.to_vec(),
            qos: message.qos.level(),
            retain: message.retain,
            user_properties: message.user_properties.clone(),
            content_type: message.content_type.clone(),
            response_topic: message.response_topic.clone(),
            correlation_data: message.correlation_data.as_ref().map(|data| data.to_vec()),
            expiry_seconds: message.expiry_seconds,
            queued_at: Some(unix_seconds()),
        }
    }
}

#[job(tries = 5, backoff = [5.seconds(), 30.seconds(), 2.minutes()])]
impl PublishMqttMessage {
    async fn handle(self, mqtt: Inject<Mqtt>, attempt: &Attempt) -> Result<()> {
        // The expiry counts from when the message was queued.
        let expires_in = match self.expiry_seconds {
            Some(seconds) => {
                let waited = self
                    .queued_at
                    .map_or(0, |queued_at| unix_seconds().saturating_sub(queued_at));
                let left = u64::from(seconds).saturating_sub(waited);

                if left == 0 {
                    tracing::info!(topic = %self.topic, "the queued MQTT message expired before it could be published");
                    return Ok(());
                }

                Some(std::time::Duration::from_secs(left))
            }
            None => None,
        };

        let mut publish = mqtt
            .publish(self.topic, self.payload)
            .qos(QoS::try_from(self.qos)?)
            .retain(self.retain);

        if let Some(connection) = self.connection {
            publish = publish.on(connection);
        }

        for (key, value) in self.user_properties {
            publish = publish.user_property(key, value);
        }

        if let Some(content_type) = self.content_type {
            publish = publish.content_type(content_type);
        }

        if let Some(topic) = self.response_topic {
            publish = publish.response_topic(topic);
        }

        if let Some(data) = self.correlation_data {
            publish = publish.correlation_data(data);
        }

        if let Some(left) = expires_in {
            publish = publish.expires_in(left);
        }

        match publish.await {
            Err(error) if error.is::<Refused>() => {
                attempt.fail(error);
                Ok(())
            }
            result => result,
        }
    }
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}
