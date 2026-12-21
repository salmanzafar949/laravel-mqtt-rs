//! The wire side: one-shot publishes that wait for the broker's acknowledgement, and a
//! long-lived, reconnecting subscriber.

use std::collections::VecDeque;
use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use laravel::{Error, Result};
use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5::{
    DisconnectReasonCode, Filter, Packet, PubAckReason, PubCompReason, PubRecReason, Publish,
    PublishProperties, SubscribeReasonCode,
};
use rumqttc::v5::{AsyncClient, ConnectionError, Event, EventLoop, StateError};

use crate::{ConnectionConfig, Message, QoS};

/// How many requests may wait in rumqttc's channel.
const CHANNEL_CAPACITY: usize = 64;

/// Longest pause between reconnect attempts.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// A random client id: `lmq_` and 16 hex digits (20 characters).
pub(crate) fn random_client_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_nanos());

    format!("lmq_{:016x}", RandomState::new().hash_one(nanos))
}

/// What to publish.
#[derive(Clone, Debug)]
pub(crate) struct Outbound {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    pub properties: PublishProperties,
}

/// Connect, publish one message, wait for the acknowledgement its QoS calls for and disconnect.
/// The whole exchange is bounded by the connection's `timeout`.
pub(crate) async fn publish_once(config: &ConnectionConfig, message: Outbound) -> Result<()> {
    let options = config.options(&random_client_id(), false)?;
    let (client, mut events) = AsyncClient::new(options, CHANNEL_CAPACITY);
    let qos = message.qos;
    let topic = message.topic.clone();
    let mut connected = false;

    let exchange = async {
        client
            .publish_with_properties(
                message.topic,
                qos.to_rumqttc(),
                message.retain,
                message.payload,
                message.properties,
            )
            .await
            .map_err(|error| Error::msg(format!("couldn't queue the MQTT publish: {error}")))?;

        loop {
            match events.poll().await {
                Ok(Event::Incoming(Packet::ConnAck(_))) => connected = true,
                Ok(Event::Outgoing(Outgoing::Publish(_))) if qos == QoS::AtMostOnce => {
                    return Ok(());
                }
                Ok(Event::Incoming(Packet::PubAck(ack))) => {
                    return match ack.reason {
                        PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                        reason => Err(rejected(
                            &topic,
                            format!("{reason:?}"),
                            ack.properties.and_then(|p| p.reason_string),
                        )),
                    };
                }
                Ok(Event::Incoming(Packet::PubRec(rec))) => match rec.reason {
                    PubRecReason::Success | PubRecReason::NoMatchingSubscribers => {}
                    reason => {
                        return Err(rejected(
                            &topic,
                            format!("{reason:?}"),
                            rec.properties.and_then(|p| p.reason_string),
                        ));
                    }
                },
                Ok(Event::Incoming(Packet::PubComp(comp))) => {
                    return match comp.reason {
                        PubCompReason::Success => Ok(()),
                        reason => Err(rejected(&topic, format!("{reason:?}"), None)),
                    };
                }
                Ok(Event::Incoming(Packet::Disconnect(disconnect))) => {
                    return Err(Error::msg(format!(
                        "the MQTT broker disconnected: {:?}",
                        disconnect.reason_code
                    )));
                }
                Ok(_) => {}
                Err(error) => {
                    return Err(connection_failed(
                        &format!("{}:{}", config.host, config.port),
                        config,
                        &error,
                    ));
                }
            }
        }
    };

    let result = match tokio::time::timeout(config.timeout, exchange).await {
        Ok(result) => result,
        Err(_) if connected => Err(Error::msg(format!(
            "the MQTT broker at {}:{} didn't acknowledge the message on `{topic}` within {:?}",
            config.host, config.port, config.timeout
        ))),
        Err(_) => Err(Error::msg(format!(
            "the MQTT broker at {}:{} didn't respond within {:?}",
            config.host, config.port, config.timeout
        ))),
    };

    // Say goodbye only on success: after a failure the broker isn't listening, and waiting for
    // it would stretch the timeout.
    if result.is_ok() {
        disconnect(&client, &mut events).await;
    }

    result
}

/// A connection error, worded the same way whichever timeout fired first.
fn connection_failed(broker: &str, config: &ConnectionConfig, error: &ConnectionError) -> Error {
    match error {
        ConnectionError::Timeout(_) => Error::msg(format!(
            "the MQTT broker at {broker} didn't respond within {:?}",
            config.timeout
        )),
        ConnectionError::ConnectionRefused(code) => Error::msg(format!(
            "the MQTT broker at {broker} refused the connection: {code:?}"
        )),
        error => Error::msg(format!("MQTT connection to {broker} failed: {error}")),
    }
}

fn rejected(topic: &str, reason: String, detail: Option<String>) -> Error {
    let detail = detail
        .map(|detail| format!(" ({detail})"))
        .unwrap_or_default();

    Error::msg(format!(
        "the MQTT broker rejected the message on `{topic}`: {reason}{detail}"
    ))
}

/// Send DISCONNECT and flush it, giving up quietly after a second: the work is already done.
async fn disconnect(client: &AsyncClient, events: &mut EventLoop) {
    if client.try_disconnect().is_err() {
        return;
    }

    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            match events.poll().await {
                Ok(Event::Outgoing(Outgoing::Disconnect)) | Err(_) => break,
                Ok(_) => {}
            }
        }
    })
    .await;
}

/// A live subscription to one or more topic filters on one connection.
///
/// rumqttc reconnects on the next poll after the connection drops; this resubscribes when the
/// broker didn't keep the session and backs off between failed attempts.
///
/// Messages are acknowledged only once the caller is done with them: when it asks for the next
/// one, or disconnects. A message being handled when the process dies is redelivered (with a
/// persistent session) instead of lost.
pub(crate) struct Live {
    client: AsyncClient,
    events: EventLoop,
    filters: Vec<Filter>,
    buffered: VecDeque<Publish>,
    unacked: Option<Publish>,
    host: String,
    config: ConnectionConfig,
    backoff: Duration,
    /// Whether the broker answered the CONNECT (for the error when it never does).
    connected: bool,
    /// When the connection last came back, to spot a broker that keeps dropping us.
    reconnected_at: Option<Instant>,
}

impl Live {
    pub(crate) async fn connect(
        config: &ConnectionConfig,
        filters: &[String],
        qos: QoS,
    ) -> Result<Self> {
        let client_id = config.client_id.clone().unwrap_or_else(random_client_id);
        let options = config.options(&client_id, true)?;
        let (client, events) = AsyncClient::new(options, CHANNEL_CAPACITY);
        let filters: Vec<Filter> = filters
            .iter()
            .map(|filter| Filter::new(filter.clone(), qos.to_rumqttc()))
            .collect();

        let mut live = Self {
            client,
            events,
            filters,
            buffered: VecDeque::new(),
            unacked: None,
            host: format!("{}:{}", config.host, config.port),
            config: config.clone(),
            backoff: Duration::from_secs(1),
            connected: false,
            reconnected_at: None,
        };

        match tokio::time::timeout(config.timeout, live.subscribe_and_confirm()).await {
            Ok(Ok(())) => Ok(live),
            Ok(Err(error)) => Err(error),
            Err(_) if live.connected => Err(Error::msg(format!(
                "the MQTT broker at {} didn't confirm the subscription within {:?}",
                live.host, config.timeout
            ))),
            Err(_) => Err(Error::msg(format!(
                "the MQTT broker at {} didn't respond within {:?}",
                live.host, config.timeout
            ))),
        }
    }

    /// Subscribe and wait for the SUBACK, keeping any message that arrives meanwhile (e.g. one
    /// queued in a persistent session).
    async fn subscribe_and_confirm(&mut self) -> Result<()> {
        self.client
            .subscribe_many(self.filters.clone())
            .await
            .map_err(|error| Error::msg(format!("couldn't queue the MQTT subscribe: {error}")))?;

        loop {
            match self.events.poll().await {
                Ok(Event::Incoming(Packet::SubAck(ack))) => {
                    for (filter, code) in self.filters.iter().zip(&ack.return_codes) {
                        if !matches!(code, SubscribeReasonCode::Success(_)) {
                            return Err(Error::msg(format!(
                                "the MQTT broker rejected the subscription to `{}`: {code:?}",
                                filter.path
                            )));
                        }
                    }

                    return Ok(());
                }
                Ok(Event::Incoming(Packet::ConnAck(_))) => self.connected = true,
                Ok(Event::Incoming(Packet::Publish(publish))) => self.buffered.push_back(publish),
                Ok(_) => {}
                Err(error) => return Err(connection_failed(&self.host, &self.config, &error)),
            }
        }
    }

    /// The next message, after acknowledging the previous one. Reconnects (with backoff) when
    /// the connection drops.
    pub(crate) async fn recv(&mut self) -> Result<Message> {
        self.ack().await;

        if let Some(publish) = self.buffered.pop_front() {
            return Ok(self.hand_out(publish));
        }

        loop {
            match self.events.poll().await {
                Ok(Event::Incoming(Packet::Publish(publish))) => {
                    self.backoff = Duration::from_secs(1);

                    return Ok(self.hand_out(publish));
                }
                Ok(Event::Incoming(Packet::ConnAck(ack))) => {
                    tracing::warn!(broker = %self.host, "reconnected to the MQTT broker");
                    self.reconnected_at = Some(Instant::now());

                    if !ack.session_present {
                        self.client
                            .subscribe_many(self.filters.clone())
                            .await
                            .map_err(|error| {
                                Error::msg(format!("couldn't resubscribe: {error}"))
                            })?;
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    // Its packet id belongs to the dead connection; the broker redelivers it.
                    self.unacked = None;
                    tracing::warn!(broker = %self.host, %error, retry_in = ?self.backoff, "lost the MQTT connection; reconnecting");
                    self.explain(&error);
                    tokio::time::sleep(self.backoff).await;
                    self.backoff = (self.backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }

    /// Say why the broker keeps dropping us, when we can tell: it took the session over for
    /// another client, or (when the reason gets lost) the connection keeps dropping right after
    /// it comes back while a fixed client id is in use.
    fn explain(&self, error: &ConnectionError) {
        let taken_over = matches!(
            error,
            ConnectionError::MqttState(StateError::ServerDisconnect {
                reason_code: DisconnectReasonCode::SessionTakenOver,
                ..
            })
        );
        let flapping = self.config.client_id.is_some()
            && self
                .reconnected_at
                .is_some_and(|at| at.elapsed() < Duration::from_secs(5));

        if taken_over || flapping {
            tracing::warn!(
                broker = %self.host,
                client_id = self.config.client_id.as_deref().unwrap_or("(random)"),
                "another client seems to be connecting with the same client id; each subscriber process needs its own MQTT_CLIENT_ID"
            );
        }
    }

    /// Remember `publish` to acknowledge later (QoS 0 needs no acknowledgement).
    fn hand_out(&mut self, publish: Publish) -> Message {
        let message = Message::from_publish(&publish);

        if publish.qos != rumqttc::v5::mqttbytes::QoS::AtMostOnce {
            self.unacked = Some(publish);
        }

        message
    }

    /// Leave the message handed out last unacknowledged.
    pub(crate) fn keep_unacknowledged(&mut self) {
        self.unacked = None;
    }

    /// Acknowledge the message handed out last, if any.
    async fn ack(&mut self) {
        if let Some(publish) = self.unacked.take()
            && let Err(error) = self.client.ack(&publish).await
        {
            tracing::warn!(broker = %self.host, %error, "couldn't acknowledge an MQTT message");
        }
    }

    /// Acknowledge the last message and disconnect cleanly (no Last Will).
    pub(crate) async fn disconnect(mut self) {
        self.ack().await;
        disconnect(&self.client, &mut self.events).await;
    }
}
