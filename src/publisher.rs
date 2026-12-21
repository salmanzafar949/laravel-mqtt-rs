//! One long-lived connection per broker for publishing.
//!
//! Publishes share the connection and are pipelined: many can be in flight at once, and each
//! caller waits only for its own acknowledgement. rumqttc doesn't tell a caller which packet id
//! its publish got, but it reports every publish it sends (`Outgoing::Publish(pkid)`) in the
//! order the publishes were queued. So callers queue in a fixed order, the driver hands out
//! packet ids first in, first out, and then matches each PUBACK / PUBCOMP by packet id. A
//! retransmission after a reconnect reuses its packet id and is recognised as such.
//!
//! rumqttc drops a publish it can't encode (too large for the broker) after reporting it, and
//! then keeps retransmitting it, so publishes are checked against the broker's limit first.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use laravel::{Error, Result};
use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5::{Packet, PubAckReason, PubCompReason, PubRecReason, Publish};
use rumqttc::v5::{AsyncClient, ConnectionError, Event, EventLoop};
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::Instant;

use crate::connection::{Outbound, connection_failed, random_client_id, rejected};
use crate::{ConnectionConfig, QoS};

/// Publishes a connection may have unacknowledged at once (the broker may allow fewer).
const IN_FLIGHT: u16 = 100;

/// Publishes that may wait in rumqttc's queue before callers wait to add more.
const QUEUE_CAPACITY: usize = 256;

/// Longest pause between reconnect attempts while publishes are waiting.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// The state of the connection, as the driver sees it.
#[derive(Clone, Debug)]
enum Link {
    Connecting,
    Up { max_packet: Option<u32> },
    Down { error: String, attempt: u64 },
}

/// A caller waiting for its publish to be acknowledged.
struct Waiter {
    qos: QoS,
    topic: String,
    done: oneshot::Sender<Result<()>>,
}

#[derive(Default)]
struct Tracker {
    /// Queued with rumqttc, not yet given a packet id; in queue order.
    unsent: VecDeque<Waiter>,
    /// A publish rumqttc holds back because its packet id is still in use (acknowledgements
    /// arrived out of order). It's sent with that id once the earlier publish is settled.
    held_back: Option<(u16, Waiter)>,
    /// Sent at QoS 1 or 2, waiting for PUBACK / PUBREC; per packet id, oldest first (a
    /// held-back publish queues behind the one whose id it reuses).
    in_flight: HashMap<u16, VecDeque<Waiter>>,
    /// QoS 2, past PUBREC and waiting for PUBCOMP. rumqttc frees the packet id at PUBREC, so a
    /// new publish may already be using it.
    releasing: HashMap<u16, VecDeque<Waiter>>,
}

impl Tracker {
    /// rumqttc sent a publish with `pkid`.
    fn sent(&mut self, pkid: u16) {
        if pkid != 0 {
            if self.held_back.as_ref().is_some_and(|(id, _)| *id == pkid) {
                // The held-back publish, now going out.
                if let Some((_, waiter)) = self.held_back.take() {
                    self.in_flight.entry(pkid).or_default().push_back(waiter);
                }
                return;
            }

            if self.in_flight.contains_key(&pkid) {
                // A retransmission after a reconnect: still the same waiter.
                return;
            }
        }

        let Some(waiter) = self.unsent.pop_front() else {
            return;
        };

        if waiter.qos == QoS::AtMostOnce || pkid == 0 {
            let _ = waiter.done.send(Ok(()));
        } else {
            self.in_flight.entry(pkid).or_default().push_back(waiter);
        }
    }

    /// rumqttc is holding the next publish back until `pkid` is free.
    fn held_back(&mut self, pkid: u16) {
        if let Some(waiter) = self.unsent.pop_front() {
            self.held_back = Some((pkid, waiter));
        }
    }

    /// PUBACK (QoS 1) or a failed PUBREC (QoS 2): settle the oldest publish sent with `pkid`.
    fn finish(&mut self, pkid: u16, outcome: Outcome) {
        if let Some(waiter) = pop(&mut self.in_flight, pkid) {
            settle(waiter, outcome);
        }
    }

    /// A successful PUBREC (QoS 2): the publish now waits for PUBCOMP, and its id is free.
    fn received(&mut self, pkid: u16) {
        if let Some(waiter) = pop(&mut self.in_flight, pkid) {
            self.releasing.entry(pkid).or_default().push_back(waiter);
        }
    }

    /// PUBCOMP (QoS 2): settle the oldest publish released with `pkid`.
    fn completed(&mut self, pkid: u16, outcome: Outcome) {
        if let Some(waiter) = pop(&mut self.releasing, pkid) {
            settle(waiter, outcome);
        }
    }

    fn is_busy(&self) -> bool {
        !self.unsent.is_empty()
            || self.held_back.is_some()
            || !self.in_flight.is_empty()
            || !self.releasing.is_empty()
    }
}

/// How the broker settled a publish: `Err((reason, detail))` when it rejected it.
type Outcome = std::result::Result<(), (String, Option<String>)>;

/// Take the oldest waiter queued under `pkid`.
fn pop(waiters: &mut HashMap<u16, VecDeque<Waiter>>, pkid: u16) -> Option<Waiter> {
    let queue = waiters.get_mut(&pkid)?;
    let waiter = queue.pop_front();

    if queue.is_empty() {
        waiters.remove(&pkid);
    }

    waiter
}

fn settle(waiter: Waiter, outcome: Outcome) {
    let result = outcome.map_err(|(reason, detail)| rejected(&waiter.topic, reason, detail));
    let _ = waiter.done.send(result);
}

/// The shared publishing connection to one broker.
pub(crate) struct Publisher {
    client: AsyncClient,
    broker: String,
    timeout: Duration,
    tracker: Arc<Mutex<Tracker>>,
    /// Held while queueing, so the order of `tracker.unsent` matches rumqttc's queue.
    order: tokio::sync::Mutex<()>,
    link: watch::Receiver<Link>,
    wake: Arc<Notify>,
}

impl Publisher {
    /// Open the connection in the background.
    pub(crate) fn start(config: &ConnectionConfig) -> Result<Arc<Self>> {
        let mut options = config.options(&random_client_id(), false)?;
        options.set_outgoing_inflight_upper_limit(IN_FLIGHT);

        let (client, events) = AsyncClient::new(options, QUEUE_CAPACITY);
        let tracker = Arc::new(Mutex::new(Tracker::default()));
        let (link_tx, link) = watch::channel(Link::Connecting);
        let wake = Arc::new(Notify::new());
        let broker = format!("{}:{}", config.host, config.port);

        tokio::spawn(drive(
            events,
            Arc::clone(&tracker),
            link_tx,
            Arc::clone(&wake),
            broker.clone(),
            config.clone(),
        ));

        Ok(Arc::new(Self {
            client,
            broker,
            timeout: config.timeout,
            tracker,
            order: tokio::sync::Mutex::new(()),
            link,
            wake,
        }))
    }

    /// Whether the background driver has stopped (e.g. its runtime shut down).
    pub(crate) fn is_stopped(&self) -> bool {
        self.link.has_changed().is_err()
    }

    /// Publish `message` and wait for the acknowledgement its QoS calls for, within the
    /// connection's timeout.
    pub(crate) async fn publish(&self, message: Outbound) -> Result<()> {
        let deadline = Instant::now() + self.timeout;
        let max_packet = self.wait_until_up(deadline).await?;
        let topic = message.topic.clone();

        if let Some(max) = max_packet {
            let size = Publish::new(
                message.topic.clone(),
                message.qos.to_rumqttc(),
                message.payload.clone(),
                Some(message.properties.clone()),
            )
            .size();

            if size > max as usize {
                return Err(Error::msg(format!(
                    "the MQTT message on `{topic}` is {size} bytes, but the broker at {} accepts at most {max}",
                    self.broker
                )));
            }
        }

        let (done, outcome) = oneshot::channel();

        {
            let _order = self.order.lock().await;
            lock(&self.tracker).unsent.push_back(Waiter {
                qos: message.qos,
                topic: topic.clone(),
                done,
            });

            let queued = self
                .client
                .publish_with_properties(
                    message.topic,
                    message.qos.to_rumqttc(),
                    message.retain,
                    message.payload,
                    message.properties,
                )
                .await;

            if let Err(error) = queued {
                // Ours is the last waiter: nobody else could queue meanwhile.
                lock(&self.tracker).unsent.pop_back();

                return Err(Error::msg(format!(
                    "couldn't queue the MQTT publish: {error}"
                )));
            }
        }

        self.wake.notify_one();

        match tokio::time::timeout_at(deadline, outcome).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(Error::msg(format!(
                "the MQTT connection to {} closed before the message on `{topic}` was acknowledged",
                self.broker
            ))),
            Err(_) if matches!(*self.link.borrow(), Link::Up { .. }) => Err(Error::msg(format!(
                "the MQTT broker at {} didn't acknowledge the message on `{topic}` within {:?}",
                self.broker, self.timeout
            ))),
            Err(_) => Err(Error::msg(format!(
                "the MQTT broker at {} didn't respond within {:?}",
                self.broker, self.timeout
            ))),
        }
    }

    /// Wait for the connection, returning the broker's maximum packet size. When it's down,
    /// ask the driver to try again now and fail with the outcome of that attempt, so a broker
    /// that's down fails a publish quickly rather than after the whole timeout.
    async fn wait_until_up(&self, deadline: Instant) -> Result<Option<u32>> {
        let mut link = self.link.clone();
        let mut retried_after: Option<u64> = None;

        loop {
            match link.borrow_and_update().clone() {
                Link::Up { max_packet } => return Ok(max_packet),
                Link::Connecting => {}
                Link::Down { error, attempt } => match retried_after {
                    Some(seen) if attempt > seen => return Err(Error::msg(error)),
                    Some(_) => {}
                    None => {
                        retried_after = Some(attempt);
                        self.wake.notify_one();
                    }
                },
            }

            match tokio::time::timeout_at(deadline, link.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    return Err(Error::msg(format!(
                        "the MQTT connection to {} has stopped",
                        self.broker
                    )));
                }
                Err(_) => {
                    return Err(Error::msg(format!(
                        "the MQTT broker at {} didn't respond within {:?}",
                        self.broker, self.timeout
                    )));
                }
            }
        }
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        // The driver sees the DISCONNECT go out (or the closed queue) and stops.
        let _ = self.client.try_disconnect();
    }
}

/// Drive the connection: hand out packet ids, settle acknowledgements, and reconnect, with
/// backoff while publishes are waiting and only on demand while idle.
async fn drive(
    mut events: EventLoop,
    tracker: Arc<Mutex<Tracker>>,
    link: watch::Sender<Link>,
    wake: Arc<Notify>,
    broker: String,
    config: ConnectionConfig,
) {
    let mut attempt = 0u64;
    let mut backoff = Duration::from_secs(1);
    let mut was_up = false;

    loop {
        match events.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(ack))) => {
                if was_up {
                    tracing::info!(broker = %broker, "reconnected the MQTT publishing connection");
                }

                was_up = true;
                backoff = Duration::from_secs(1);
                let max_packet = ack
                    .properties
                    .and_then(|properties| properties.max_packet_size);
                let _ = link.send(Link::Up { max_packet });
            }
            Ok(Event::Outgoing(Outgoing::Publish(pkid))) => lock(&tracker).sent(pkid),
            Ok(Event::Outgoing(Outgoing::AwaitAck(pkid))) => lock(&tracker).held_back(pkid),
            Ok(Event::Incoming(Packet::PubAck(ack))) => {
                let outcome = match ack.reason {
                    PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                    reason => Err((
                        format!("{reason:?}"),
                        ack.properties
                            .and_then(|properties| properties.reason_string),
                    )),
                };
                lock(&tracker).finish(ack.pkid, outcome);
            }
            Ok(Event::Incoming(Packet::PubRec(rec))) => match rec.reason {
                PubRecReason::Success | PubRecReason::NoMatchingSubscribers => {
                    lock(&tracker).received(rec.pkid);
                }
                reason => lock(&tracker).finish(
                    rec.pkid,
                    Err((
                        format!("{reason:?}"),
                        rec.properties
                            .and_then(|properties| properties.reason_string),
                    )),
                ),
            },
            Ok(Event::Incoming(Packet::PubComp(comp))) => {
                let outcome = match comp.reason {
                    PubCompReason::Success => Ok(()),
                    reason => Err((format!("{reason:?}"), None)),
                };
                lock(&tracker).completed(comp.pkid, outcome);
            }
            Ok(Event::Outgoing(Outgoing::Disconnect)) | Err(ConnectionError::RequestsDone) => break,
            Ok(_) => {}
            Err(error) => {
                attempt += 1;
                let reason = connection_failed(&broker, &config, &error).to_string();

                if was_up {
                    tracing::warn!(broker = %broker, %error, "lost the MQTT publishing connection");
                    was_up = false;
                }

                let _ = link.send(Link::Down {
                    error: reason,
                    attempt,
                });

                // Reconnect soon while publishes are waiting; while idle, only when a publish
                // asks. Stop once the publisher is gone.
                let busy = lock(&tracker).is_busy();
                tokio::select! {
                    () = tokio::time::sleep(backoff), if busy => {
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                    }
                    () = wake.notified() => {}
                    () = link.closed() => break,
                }
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiter(qos: QoS) -> (Waiter, oneshot::Receiver<Result<()>>) {
        let (done, outcome) = oneshot::channel();
        (
            Waiter {
                qos,
                topic: "t".into(),
                done,
            },
            outcome,
        )
    }

    #[test]
    fn packet_ids_are_handed_out_in_queue_order_and_retransmissions_are_ignored() {
        let mut tracker = Tracker::default();
        let (a, mut a_done) = waiter(QoS::AtLeastOnce);
        let (b, mut b_done) = waiter(QoS::AtMostOnce);
        let (c, mut c_done) = waiter(QoS::ExactlyOnce);
        tracker.unsent.extend([a, b, c]);

        tracker.sent(7); // a
        tracker.sent(0); // b, QoS 0: done when sent
        tracker.sent(8); // c
        tracker.sent(7); // a again, after a reconnect: not a new waiter

        assert!(matches!(b_done.try_recv(), Ok(Ok(()))));
        assert!(tracker.unsent.is_empty());

        tracker.finish(8, Err(("NotAuthorized".into(), None))); // c: PUBREC rejected
        tracker.finish(7, Ok(())); // a: PUBACK

        assert!(matches!(a_done.try_recv(), Ok(Ok(()))));
        assert!(matches!(c_done.try_recv(), Ok(Err(_))));
        assert!(!tracker.is_busy());
    }

    #[test]
    fn a_new_publish_can_reuse_the_id_of_a_qos_2_publish_waiting_for_pubcomp() {
        let mut tracker = Tracker::default();
        let (a, mut a_done) = waiter(QoS::ExactlyOnce);
        let (b, mut b_done) = waiter(QoS::AtLeastOnce);
        tracker.unsent.extend([a, b]);

        tracker.sent(3); // a, QoS 2
        tracker.received(3); // PUBREC: id 3 is free again
        tracker.sent(3); // b reuses id 3: a new publish, not a retransmission
        assert!(tracker.unsent.is_empty());

        tracker.finish(3, Ok(())); // b: PUBACK
        assert!(matches!(b_done.try_recv(), Ok(Ok(()))));
        assert!(a_done.try_recv().is_err(), "a still waits for PUBCOMP");

        tracker.completed(3, Ok(())); // a: PUBCOMP
        assert!(matches!(a_done.try_recv(), Ok(Ok(()))));
        assert!(!tracker.is_busy());
    }

    #[test]
    fn a_held_back_publish_is_settled_after_the_one_whose_id_it_reuses() {
        let mut tracker = Tracker::default();
        let (a, mut a_done) = waiter(QoS::ExactlyOnce);
        let (b, mut b_done) = waiter(QoS::AtLeastOnce);
        let (c, mut c_done) = waiter(QoS::AtLeastOnce);
        tracker.unsent.extend([a, b, c]);

        tracker.sent(1); // a, QoS 2: slow to settle
        tracker.held_back(1); // b would get id 1 too: held back
        tracker.sent(2); // c

        // rumqttc reports b going out before the acknowledgement that frees id 1.
        tracker.sent(1);
        tracker.received(1); // a: PUBREC
        tracker.completed(1, Ok(())); // a: PUBCOMP
        assert!(matches!(a_done.try_recv(), Ok(Ok(()))));
        assert!(b_done.try_recv().is_err(), "b isn't settled yet");

        tracker.finish(2, Ok(())); // c
        tracker.finish(1, Ok(())); // b: PUBACK
        assert!(matches!(b_done.try_recv(), Ok(Ok(()))));
        assert!(matches!(c_done.try_recv(), Ok(Ok(()))));
        assert!(!tracker.is_busy());
    }
}
