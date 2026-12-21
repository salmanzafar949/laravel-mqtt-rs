//! The subscriber side: a long-lived, reconnecting subscription, plus helpers shared with the
//! publisher.

use std::collections::VecDeque;
use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use laravel::{Error, Result};
use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5::{
    DisconnectReasonCode, Filter, Packet, Publish, PublishProperties, SubscribeReasonCode,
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

/// A connection error, worded the same way whichever timeout fired first.
pub(crate) fn connection_failed(
    broker: &str,
    config: &ConnectionConfig,
    error: &ConnectionError,
) -> Error {
    match error {
        ConnectionError::Timeout(_) => Error::msg(format!(
            "the MQTT broker at {broker} didn't respond within {:?}",
            config.timeout
        )),
        ConnectionError::ConnectionRefused(code) => Error::msg(format!(
            "the MQTT broker at {broker} refused the connection: {code:?}"
        )),
        ConnectionError::MqttState(StateError::ServerDisconnect {
            reason_code,
            reason_string,
        }) => {
            let detail = reason_string
                .as_ref()
                .map(|detail| format!(" ({detail})"))
                .unwrap_or_default();
            Error::msg(format!(
                "the MQTT broker at {broker} closed the connection: {reason_code:?}{detail}"
            ))
        }
        ConnectionError::Io(error)
        | ConnectionError::MqttState(
            StateError::Io(error)
            | StateError::Deserialization(rumqttc::v5::mqttbytes::Error::Io(error)),
        ) => Error::msg(format!(
            "the connection to the MQTT broker at {broker} failed: {error}"
        )),
        error => Error::msg(format!(
            "the connection to the MQTT broker at {broker} failed: {error}"
        )),
    }
}

pub(crate) fn rejected(topic: &str, reason: String, detail: Option<String>) -> Error {
    let detail = detail
        .map(|detail| format!(" ({detail})"))
        .unwrap_or_default();

    refused(format!(
        "the MQTT broker rejected the message on `{topic}`: {reason}{detail}"
    ))
}

/// A message the broker won't take (it rejected it, or it's too large): sending it again won't
/// help, so the queued publish fails for good instead of retrying.
#[derive(Debug)]
pub(crate) struct Refused(String);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Refused {}

pub(crate) fn refused(message: String) -> Error {
    Error::new(500, Refused(message))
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
                    tracing::info!(broker = %self.host, "reconnected to the MQTT broker");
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rejected_message_is_marked_as_refused() {
        let error = rejected("t", "NotAuthorized".into(), Some("denied".into()));

        assert!(error.is::<Refused>());
        assert_eq!(
            error.to_string(),
            "the MQTT broker rejected the message on `t`: NotAuthorized (denied)"
        );
    }
}
