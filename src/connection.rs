//! The subscriber side: a long-lived, reconnecting subscription, plus helpers shared with the
//! publisher.

use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use laravel::{Error, Result};
use rumqttc::v5::mqttbytes::v5::PublishProperties;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

use crate::wire::{self, Client, Events, Received, Role, WireError, WireEvent};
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

/// A live subscription to one or more topic filters on one connection.
///
/// A background task (the driver) owns the connection: it keeps it alive (keep-alive pings, even
/// while the application takes its time over a message), reconnects with backoff when it drops,
/// subscribes again when the broker didn't keep the session, and hands messages over through a
/// queue. The broker sends at most [`RECEIVE_MAXIMUM`](crate::config::RECEIVE_MAXIMUM) unacknowledged
/// QoS 1 and 2 messages at once, which bounds that queue; QoS 0 messages beyond
/// [`QOS0_BUFFER`] are dropped.
///
/// Messages are acknowledged only once the caller is done with them: when it asks for the next
/// one, or disconnects. A message being handled when the process dies is redelivered (with a
/// persistent session) instead of lost.
pub(crate) struct Live {
    client: Client,
    deliveries: mpsc::UnboundedReceiver<Delivery>,
    shared: Arc<Shared>,
    persistent: bool,
    /// The message handed out last, and the connection it came on.
    unacked: Option<(Received, u64)>,
    driver: JoinHandle<()>,
    host: String,
}

/// QoS 0 messages (and their payload bytes) held for a slow handler before newer ones are
/// dropped.
const QOS0_BUFFER: usize = 10_000;
const QOS0_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// How long a connection must have stayed up for the backoff to start again from the beginning.
const STABLE: Duration = Duration::from_secs(10);

/// How long a clean disconnect waits for the broker to close the connection.
const CLOSE_WAIT: Duration = Duration::from_secs(2);

enum Delivery {
    /// A message, and the connection (generation) it arrived on.
    Message(Box<Received>, u64),
    /// The subscription can't continue.
    Failed(Error),
}

/// State shared by a subscription and its driver.
struct Shared {
    /// Counts the connections: a message's acknowledgement belongs to the one it arrived on.
    generation: AtomicU64,
    /// The broker accepted the connection at least once.
    connected: AtomicBool,
    /// QoS 0 messages waiting in the queue, and their payload bytes.
    queued_qos0: AtomicUsize,
    queued_qos0_bytes: AtomicUsize,
    /// The subscription is disconnecting: don't reconnect.
    stopping: AtomicBool,
    stop: Notify,
}

impl Live {
    pub(crate) async fn connect(
        config: &ConnectionConfig,
        filters: &[String],
        qos: QoS,
    ) -> Result<Self> {
        config.validate()?;

        let client_id = config.client_id.clone().unwrap_or_else(random_client_id);
        let persistent = !config.clean_session && config.client_id.is_some();
        let (client, mut events) =
            wire::open(config, &client_id, Role::Subscriber, CHANNEL_CAPACITY)?;
        let filters = filters.to_vec();

        client.try_subscribe(&filters, qos)?;

        if persistent {
            events.expect_releases();
        }

        let host = format!("{}:{}", config.host, config.port);
        let shared = Arc::new(Shared {
            generation: AtomicU64::new(0),
            connected: AtomicBool::new(false),
            queued_qos0: AtomicUsize::new(0),
            queued_qos0_bytes: AtomicUsize::new(0),
            stopping: AtomicBool::new(false),
            stop: Notify::new(),
        });
        let (deliveries_tx, deliveries) = mpsc::unbounded_channel();
        let (ready_tx, ready) = oneshot::channel();

        let driver = tokio::spawn(
            Driver {
                events,
                client: client.clone(),
                filters,
                qos,
                host: host.clone(),
                config: config.clone(),
                persistent,
                deliveries: deliveries_tx,
                shared: Arc::clone(&shared),
            }
            .run(ready_tx),
        );

        let live = Self {
            client,
            deliveries,
            shared,
            persistent,
            unacked: None,
            driver,
            host,
        };

        match tokio::time::timeout(config.timeout, ready).await {
            Ok(Ok(Ok(()))) => Ok(live),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(Error::msg(format!(
                "the MQTT subscription to {} ended before it was confirmed",
                live.host
            ))),
            Err(_) if live.shared.connected.load(Ordering::SeqCst) => Err(Error::msg(format!(
                "the MQTT broker at {} didn't confirm the subscription within {:?}",
                live.host, config.timeout
            ))),
            Err(_) => Err(Error::msg(format!(
                "the MQTT broker at {} didn't respond within {:?}",
                live.host, config.timeout
            ))),
        }
    }

    /// The next message, after acknowledging the previous one. The connection reconnects on its
    /// own (with backoff) while this waits.
    pub(crate) async fn recv(&mut self) -> Result<Message> {
        self.ack().await;

        loop {
            match self.deliveries.recv().await {
                Some(Delivery::Message(received, generation)) => {
                    let qos0 = received.qos() == QoS::AtMostOnce;

                    if qos0 {
                        self.shared.queued_qos0.fetch_sub(1, Ordering::SeqCst);
                        self.shared
                            .queued_qos0_bytes
                            .fetch_sub(received.payload_len(), Ordering::SeqCst);
                    }

                    // It arrived on a connection that has since dropped, unacknowledged: a
                    // persistent session gets it again on the new one, so skip this copy.
                    if self.persistent && !qos0 && generation != self.generation() {
                        continue;
                    }

                    return Ok(self.hand_out(*received, generation));
                }
                Some(Delivery::Failed(error)) => return Err(error),
                None => {
                    return Err(Error::msg(format!(
                        "the MQTT subscription to {} has ended",
                        self.host
                    )));
                }
            }
        }
    }

    fn generation(&self) -> u64 {
        self.shared.generation.load(Ordering::SeqCst)
    }

    /// Remember `received` to acknowledge later (QoS 0 needs no acknowledgement).
    fn hand_out(&mut self, received: Received, generation: u64) -> Message {
        let message = received.message();

        if received.qos() != QoS::AtMostOnce {
            self.unacked = Some((received, generation));
        }

        message
    }

    /// Leave the message handed out last unacknowledged.
    pub(crate) fn keep_unacknowledged(&mut self) {
        self.unacked = None;
    }

    /// Acknowledge the message handed out last, if any.
    async fn ack(&mut self) {
        let Some((received, generation)) = self.unacked.take() else {
            return;
        };

        // A persistent session redelivers with the same packet id, so the acknowledgement still
        // fits on a new connection. A new clean session has nothing to acknowledge.
        if !self.persistent && generation != self.generation() {
            return;
        }

        if let Err(error) = self.client.ack(&received).await {
            tracing::warn!(broker = %self.host, %error, "couldn't acknowledge an MQTT message");
        }
    }

    /// Acknowledge the last message and disconnect cleanly (no Last Will).
    pub(crate) async fn disconnect(mut self) {
        self.ack().await;
        self.shared.stopping.store(true, Ordering::SeqCst);
        self.shared.stop.notify_one();

        // Queued behind the acknowledgement, so it goes out first.
        let queued = tokio::time::timeout(Duration::from_secs(1), self.client.disconnect()).await;

        if !matches!(queued, Ok(true)) {
            self.driver.abort();
            return;
        }

        if tokio::time::timeout(CLOSE_WAIT + Duration::from_secs(1), &mut self.driver)
            .await
            .is_err()
        {
            self.driver.abort();
        }
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        // Dropped without `disconnect`: close the connection uncleanly, so the broker sends the
        // Last Will.
        self.driver.abort();
    }
}

struct Driver {
    events: Events,
    client: Client,
    filters: Vec<String>,
    qos: QoS,
    host: String,
    config: ConnectionConfig,
    persistent: bool,
    deliveries: mpsc::UnboundedSender<Delivery>,
    shared: Arc<Shared>,
}

/// What the driver does after an event.
enum Next {
    Continue,
    Stop,
}

impl Driver {
    async fn run(mut self, ready: oneshot::Sender<Result<()>>) {
        let mut ready = Some(ready);
        let mut awaiting_suback = true;
        let mut backoff = Duration::from_secs(1);
        let mut connected_at: Option<Instant> = None;
        let mut overflowing = false;

        loop {
            let event = match self.events.poll().await {
                Ok(event) => event,
                Err(error) => {
                    if self.shared.stopping.load(Ordering::SeqCst) {
                        return;
                    }

                    // The first connection fails the subscribe instead of retrying.
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(Err(error.describe(
                            &self.host,
                            &self.config,
                            self.shared.connected.load(Ordering::SeqCst),
                        )));
                        return;
                    }

                    self.forward_leftovers();
                    self.shared.generation.fetch_add(1, Ordering::SeqCst);

                    if connected_at.is_some_and(|at| at.elapsed() >= STABLE) {
                        backoff = Duration::from_secs(1);
                    }

                    tracing::warn!(broker = %self.host, %error, retry_in = ?backoff, "lost the MQTT connection; reconnecting");
                    self.explain(&error, connected_at);
                    connected_at = None;
                    awaiting_suback = false;

                    if self.persistent {
                        self.events.expect_releases();
                    }

                    tokio::select! {
                        () = tokio::time::sleep(backoff) => {}
                        () = self.shared.stop.notified() => return,
                    }

                    if self.shared.stopping.load(Ordering::SeqCst) {
                        return;
                    }

                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }
            };

            let next = match event {
                WireEvent::ConnAck {
                    session_present,
                    max_packet,
                    ..
                } => {
                    self.shared.connected.store(true, Ordering::SeqCst);
                    connected_at = Some(Instant::now());

                    if let Err(error) = self.check_size(max_packet) {
                        self.fail(&mut ready, error)
                    } else if ready.is_none() {
                        tracing::info!(broker = %self.host, "reconnected to the MQTT broker");

                        if !session_present {
                            awaiting_suback = true;

                            if let Err(error) = self.client.try_subscribe(&self.filters, self.qos) {
                                self.fail(&mut ready, error)
                            } else {
                                Next::Continue
                            }
                        } else {
                            Next::Continue
                        }
                    } else {
                        Next::Continue
                    }
                }
                WireEvent::SubAck(codes) if awaiting_suback => {
                    awaiting_suback = false;

                    match self.check_suback(&codes, ready.is_none()) {
                        Ok(()) => {
                            if let Some(ready) = ready.take() {
                                let _ = ready.send(Ok(()));
                            }
                            Next::Continue
                        }
                        Err(error) => self.fail(&mut ready, error),
                    }
                }
                WireEvent::Publish(received) => self.forward(received, &mut overflowing),
                WireEvent::SentDisconnect => {
                    self.close().await;
                    Next::Stop
                }
                _ => Next::Continue,
            };

            if matches!(next, Next::Stop) {
                return;
            }
        }
    }

    /// Hand a message to the subscription. QoS 0 messages beyond the buffer are dropped.
    fn forward(&self, received: Received, overflowing: &mut bool) -> Next {
        if received.qos() == QoS::AtMostOnce {
            let size = received.payload_len();
            let count = self.shared.queued_qos0.load(Ordering::SeqCst);
            let bytes = self.shared.queued_qos0_bytes.load(Ordering::SeqCst);

            if count >= QOS0_BUFFER || bytes + size > QOS0_BUFFER_BYTES {
                if !*overflowing {
                    *overflowing = true;
                    tracing::warn!(broker = %self.host, "QoS 0 MQTT messages are arriving faster than they're handled; dropping them until the backlog halves");
                }
                return Next::Continue;
            }

            // Warn again only after the backlog has come down.
            if count <= QOS0_BUFFER / 2 && bytes <= QOS0_BUFFER_BYTES / 2 {
                *overflowing = false;
            }

            self.shared.queued_qos0.fetch_add(1, Ordering::SeqCst);
            self.shared
                .queued_qos0_bytes
                .fetch_add(size, Ordering::SeqCst);
        }

        let generation = self.shared.generation.load(Ordering::SeqCst);

        match self
            .deliveries
            .send(Delivery::Message(Box::new(received), generation))
        {
            Ok(()) => Next::Continue,
            // The subscription is gone.
            Err(_) => Next::Stop,
        }
    }

    /// Messages rumqttc read before the connection dropped: hand them over as belonging to the
    /// dead connection.
    fn forward_leftovers(&mut self) {
        let mut overflowing = false;

        for event in self.events.take_buffered() {
            if let WireEvent::Publish(received) = event {
                self.forward(received, &mut overflowing);
            }
        }
    }

    /// The subscription can't go on: fail the subscribe, or report it to `recv` and disconnect.
    fn fail(&mut self, ready: &mut Option<oneshot::Sender<Result<()>>>, error: Error) -> Next {
        match ready.take() {
            Some(ready) => {
                let _ = ready.send(Err(error));
                Next::Stop
            }
            None => {
                let _ = self.deliveries.send(Delivery::Failed(error));
                self.shared.stopping.store(true, Ordering::SeqCst);
                self.client.try_disconnect();
                Next::Continue
            }
        }
    }

    /// The SUBSCRIBE must fit the broker's maximum packet size; rumqttc would otherwise fail
    /// to encode it and drop the connection.
    fn check_size(&self, max_packet: Option<u32>) -> Result<()> {
        let Some(max) = max_packet else {
            return Ok(());
        };

        let size = wire::subscribe_size(&self.filters, self.qos);

        if size > max as usize {
            return Err(Error::msg(format!(
                "the subscription is {size} bytes, but the MQTT broker at {} accepts at most {max}",
                self.host
            )));
        }

        Ok(())
    }

    fn check_suback(
        &self,
        codes: &[std::result::Result<(), String>],
        resubscribing: bool,
    ) -> Result<()> {
        let when = if resubscribing {
            " after reconnecting"
        } else {
            ""
        };

        if codes.len() != self.filters.len() {
            return Err(Error::msg(format!(
                "the MQTT broker at {} answered {} of {} subscriptions{when}",
                self.host,
                codes.len(),
                self.filters.len()
            )));
        }

        for (filter, code) in self.filters.iter().zip(codes) {
            if let Err(code) = code {
                return Err(Error::msg(format!(
                    "the MQTT broker rejected the subscription to `{}`{when}: {code}",
                    crate::topic::shorten(filter)
                )));
            }
        }

        Ok(())
    }

    /// After DISCONNECT: read until the broker closes the connection. Closing first, with data
    /// still unread, makes the socket send a reset, and the broker then drops the
    /// acknowledgements and the DISCONNECT (and sends the Last Will).
    async fn close(&mut self) {
        let _ = tokio::time::timeout(CLOSE_WAIT, async {
            while self.events.poll().await.is_ok() {}
        })
        .await;
    }

    /// Say why the broker keeps dropping us, when we can tell: it took the session over for
    /// another client, or the connection was closed right after it came back while a fixed
    /// client id is in use.
    fn explain(&self, error: &WireError, connected_at: Option<Instant>) {
        let taken_over = error.is_taken_over();
        let flapping = error.is_dropped()
            && self.config.client_id.is_some()
            && connected_at.is_some_and(|at| at.elapsed() < Duration::from_secs(5));

        if taken_over || flapping {
            tracing::warn!(
                broker = %self.host,
                client_id = self.config.client_id.as_deref().unwrap_or("(random)"),
                "another client seems to be connecting with the same client id; each subscriber process needs its own MQTT_CLIENT_ID"
            );
        }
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
