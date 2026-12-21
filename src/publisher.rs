//! A long-lived connection per broker for publishing.
//!
//! Publishes share the connection and are pipelined: many can be in flight at once, and each
//! caller waits only for its own acknowledgement. rumqttc doesn't tell a caller which packet id
//! its publish got, but it reports every publish it sends (`Outgoing::Publish(pkid)`) in the
//! order the publishes were queued. So callers queue in a fixed order, the driver hands out
//! packet ids first in, first out, and then matches each PUBACK / PUBREC / PUBCOMP by packet id.
//!
//! That matching only holds while rumqttc's view and ours agree, so a connection is never
//! reconnected in place: on reconnect with a clean session rumqttc silently drops everything in
//! flight. Instead, the first error retires the connection (a [`Link`]): every caller waiting on
//! it fails at once with the reason, and the next publish opens a new link. A link also retires
//! itself once rejected QoS 2 publishes have leaked too many of rumqttc's in-flight slots (rumqttc
//! doesn't release the slot of a failed PUBREC).
//!
//! rumqttc drops a publish it can't encode (too large for the broker) after reporting it, so
//! publishes are checked against the broker's limit first.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use laravel::{Error, Result};
use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5::{Packet, PubAckReason, PubCompReason, PubRecReason, Publish};
use rumqttc::v5::{AsyncClient, ConnectionError, Event, EventLoop};
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

use crate::connection::{Outbound, connection_failed, random_client_id, rejected};
use crate::{ConnectionConfig, QoS};

/// Publishes a connection may have unacknowledged at once (the broker may allow fewer).
const IN_FLIGHT: u16 = 100;

/// Publishes that may wait in rumqttc's queue before callers wait to add more.
const QUEUE_CAPACITY: usize = 256;

/// The shared publishing connection to one broker.
pub(crate) struct Publisher {
    config: ConnectionConfig,
    broker: String,
    link: Mutex<Option<Arc<Link>>>,
}

impl Publisher {
    pub(crate) fn new(config: &ConnectionConfig) -> Self {
        Self {
            broker: format!("{}:{}", config.host, config.port),
            config: config.clone(),
            link: Mutex::new(None),
        }
    }

    /// Publish `message` and wait for the acknowledgement its QoS calls for, within the
    /// connection's timeout.
    pub(crate) async fn publish(&self, message: Outbound) -> Result<()> {
        let deadline = Instant::now() + self.config.timeout;
        let (link, fresh) = self.link()?;

        match link.publish(message.clone(), deadline).await {
            Attempt::Done(result) => result,
            // The link closed before we queued anything: try once more on a new one.
            Attempt::Closed(error) if fresh => Err(error),
            Attempt::Closed(_) => match self.new_link()?.publish(message, deadline).await {
                Attempt::Done(result) => result,
                Attempt::Closed(error) => Err(error),
            },
        }
    }

    /// The current link, or a new one when there's none or it has retired. `true` when new.
    fn link(&self) -> Result<(Arc<Link>, bool)> {
        let mut current = lock(&self.link);

        if let Some(link) = current.as_ref()
            && !link.retired.load(Ordering::SeqCst)
        {
            return Ok((Arc::clone(link), false));
        }

        let link = Link::open(&self.config, &self.broker)?;
        *current = Some(Arc::clone(&link));

        Ok((link, true))
    }

    fn new_link(&self) -> Result<Arc<Link>> {
        let link = Link::open(&self.config, &self.broker)?;
        *lock(&self.link) = Some(Arc::clone(&link));

        Ok(link)
    }
}

/// What became of a publish on one link.
enum Attempt {
    Done(Result<()>),
    /// The link had already closed or retired; nothing was queued.
    Closed(Error),
}

/// The state of a link.
#[derive(Clone, Debug)]
enum State {
    Connecting,
    Up { max_packet: Option<u32> },
    Closed(String),
}

/// One connection: a rumqttc client and the driver task that owns its event loop.
struct Link {
    client: AsyncClient,
    broker: String,
    timeout: Duration,
    tracker: Arc<Mutex<Tracker>>,
    /// Held while queueing, so the order of `tracker.unsent` matches rumqttc's queue.
    order: tokio::sync::Mutex<()>,
    state: watch::Receiver<State>,
    /// Set once the link takes no more publishes (closed, or draining before it closes).
    retired: Arc<AtomicBool>,
}

impl Link {
    fn open(config: &ConnectionConfig, broker: &str) -> Result<Arc<Self>> {
        let mut options = config.options(&random_client_id(), false)?;
        options.set_outgoing_inflight_upper_limit(IN_FLIGHT);

        let (client, events) = AsyncClient::new(options, QUEUE_CAPACITY);
        let tracker = Arc::new(Mutex::new(Tracker::default()));
        let (state_tx, state) = watch::channel(State::Connecting);
        let retired = Arc::new(AtomicBool::new(false));

        tokio::spawn(drive(Driver {
            events,
            client: client.clone(),
            tracker: Arc::clone(&tracker),
            state: state_tx,
            retired: Arc::clone(&retired),
            broker: broker.to_owned(),
            config: config.clone(),
        }));

        Ok(Arc::new(Self {
            client,
            broker: broker.to_owned(),
            timeout: config.timeout,
            tracker,
            order: tokio::sync::Mutex::new(()),
            state,
            retired,
        }))
    }

    async fn publish(&self, message: Outbound, deadline: Instant) -> Attempt {
        let topic = message.topic.clone();

        let max_packet = match self.wait_until_up(deadline).await {
            Ok(max_packet) => max_packet,
            Err(attempt) => return attempt,
        };

        if let Some(max) = max_packet {
            let mut packet = Publish::new(
                message.topic.clone(),
                message.qos.to_rumqttc(),
                message.payload.clone(),
                Some(message.properties.clone()),
            );
            // QoS 1 and 2 publishes carry a 2-byte packet id, counted only when it's set.
            packet.pkid = 1;
            let size = packet.size();

            if size > max as usize {
                return Attempt::Done(Err(Error::msg(format!(
                    "the MQTT message on `{topic}` is {size} bytes, but the broker at {} accepts at most {max}",
                    self.broker
                ))));
            }
        }

        let (done, outcome) = oneshot::channel();

        {
            let Ok(_order) = tokio::time::timeout_at(deadline, self.order.lock()).await else {
                return Attempt::Done(Err(self.timed_out(&topic)));
            };

            if self.retired.load(Ordering::SeqCst) {
                return Attempt::Closed(self.closed_error());
            }

            lock(&self.tracker).unsent.push_back(Waiter {
                qos: message.qos,
                topic: topic.clone(),
                done,
            });

            let queued = tokio::time::timeout_at(
                deadline,
                self.client.publish_with_properties(
                    message.topic,
                    message.qos.to_rumqttc(),
                    message.retain,
                    message.payload,
                    message.properties,
                ),
            )
            .await;

            match queued {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    // Ours is the last waiter (nobody else queues while we hold the order),
                    // unless the driver already failed it.
                    lock(&self.tracker).unsent.pop_back();
                    return Attempt::Done(Err(self.closed_error()));
                }
                Err(_) => {
                    lock(&self.tracker).unsent.pop_back();
                    return Attempt::Done(Err(self.timed_out(&topic)));
                }
            }
        }

        match tokio::time::timeout_at(deadline, outcome).await {
            Ok(Ok(result)) => Attempt::Done(result),
            Ok(Err(_)) => Attempt::Done(Err(self.closed_error())),
            Err(_) => Attempt::Done(Err(self.timed_out(&topic))),
        }
    }

    /// Wait until the link is connected, returning the broker's maximum packet size.
    async fn wait_until_up(&self, deadline: Instant) -> std::result::Result<Option<u32>, Attempt> {
        let mut state = self.state.clone();

        loop {
            match state.borrow_and_update().clone() {
                State::Up { max_packet } => return Ok(max_packet),
                State::Closed(reason) => return Err(Attempt::Closed(Error::msg(reason))),
                State::Connecting => {}
            }

            match tokio::time::timeout_at(deadline, state.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err(Attempt::Closed(self.closed_error())),
                Err(_) => {
                    return Err(Attempt::Done(Err(Error::msg(format!(
                        "the MQTT broker at {} didn't respond within {:?}",
                        self.broker, self.timeout
                    )))));
                }
            }
        }
    }

    fn timed_out(&self, topic: &str) -> Error {
        if matches!(*self.state.borrow(), State::Up { .. }) {
            Error::msg(format!(
                "the MQTT broker at {} didn't acknowledge the message on `{topic}` within {:?}",
                self.broker, self.timeout
            ))
        } else {
            Error::msg(format!(
                "the MQTT broker at {} didn't respond within {:?}",
                self.broker, self.timeout
            ))
        }
    }

    fn closed_error(&self) -> Error {
        match &*self.state.borrow() {
            State::Closed(reason) => Error::msg(reason.clone()),
            _ => Error::msg(format!("the MQTT connection to {} closed", self.broker)),
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        // The driver sees the DISCONNECT go out (or the closed queue) and stops.
        let _ = self.client.try_disconnect();
    }
}

struct Driver {
    events: EventLoop,
    client: AsyncClient,
    tracker: Arc<Mutex<Tracker>>,
    state: watch::Sender<State>,
    retired: Arc<AtomicBool>,
    broker: String,
    config: ConnectionConfig,
}

/// Drive one link until it closes: hand out packet ids, settle acknowledgements, and on the
/// first error fail everything still waiting on it.
async fn drive(mut link: Driver) {
    // How many rejected QoS 2 publishes the link tolerates before it retires (each leaks one of
    // rumqttc's in-flight slots); set from the broker's receive maximum.
    let mut leak_limit = u32::from(IN_FLIGHT / 2);
    let mut leaked = 0u32;
    let mut disconnecting = false;

    let reason = loop {
        let event = link.events.poll().await;
        let mut tracker = lock(&link.tracker);

        match event {
            Ok(Event::Incoming(Packet::ConnAck(ack))) => {
                let properties = ack.properties.as_ref();
                let receive_max = properties
                    .and_then(|properties| properties.receive_max)
                    .unwrap_or(u16::MAX)
                    .min(IN_FLIGHT);
                leak_limit = u32::from((receive_max / 2).max(1));
                let _ = link.state.send(State::Up {
                    max_packet: properties.and_then(|properties| properties.max_packet_size),
                });
            }
            Ok(Event::Outgoing(Outgoing::Publish(pkid))) => tracker.sent(pkid),
            Ok(Event::Outgoing(Outgoing::AwaitAck(pkid))) => tracker.held_back(pkid),
            Ok(Event::Incoming(Packet::PubAck(ack))) => {
                let outcome = match ack.reason {
                    PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                    reason => Err((
                        format!("{reason:?}"),
                        ack.properties
                            .and_then(|properties| properties.reason_string),
                    )),
                };
                tracker.finish(ack.pkid, outcome);
            }
            Ok(Event::Incoming(Packet::PubRec(rec))) => match rec.reason {
                PubRecReason::Success | PubRecReason::NoMatchingSubscribers => {
                    tracker.received(rec.pkid);
                }
                reason => {
                    tracker.finish(
                        rec.pkid,
                        Err((
                            format!("{reason:?}"),
                            rec.properties
                                .and_then(|properties| properties.reason_string),
                        )),
                    );

                    leaked += 1;
                    if leaked >= leak_limit && !link.retired.swap(true, Ordering::SeqCst) {
                        tracing::info!(
                            broker = %link.broker,
                            "retiring the MQTT publishing connection after {leaked} rejected QoS 2 publishes"
                        );
                    }
                }
            },
            Ok(Event::Incoming(Packet::PubComp(comp))) => {
                let outcome = match comp.reason {
                    PubCompReason::Success => Ok(()),
                    reason => Err((format!("{reason:?}"), None)),
                };
                tracker.completed(comp.pkid, outcome);
            }
            Ok(Event::Outgoing(Outgoing::Disconnect)) | Err(ConnectionError::RequestsDone) => {
                break format!("the MQTT connection to {} closed", link.broker);
            }
            Ok(_) => {}
            Err(error) => {
                break connection_failed(&link.broker, &link.config, &error).to_string();
            }
        }

        // A retired link closes once everything it carried is settled.
        if link.retired.load(Ordering::SeqCst) && !tracker.is_busy() && !disconnecting {
            disconnecting = true;
            let _ = link.client.try_disconnect();
        }
    };

    link.retired.store(true, Ordering::SeqCst);
    let _ = link.state.send(State::Closed(reason.clone()));
    lock(&link.tracker).fail_all(&reason);
}

/// A caller waiting for its publish to be acknowledged.
struct Waiter {
    qos: QoS,
    topic: String,
    done: oneshot::Sender<Result<()>>,
}

/// How the broker settled a publish: `Err((reason, detail))` when it rejected it.
type Outcome = std::result::Result<(), (String, Option<String>)>;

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
        if pkid != 0 && self.held_back.as_ref().is_some_and(|(id, _)| *id == pkid) {
            // The held-back publish, now going out.
            if let Some((_, waiter)) = self.held_back.take() {
                self.in_flight.entry(pkid).or_default().push_back(waiter);
            }
            return;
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

    /// The link closed: fail everything still waiting, saying whether it could have arrived.
    fn fail_all(&mut self, reason: &str) {
        for waiter in self.unsent.drain(..) {
            let _ = waiter.done.send(Err(Error::msg(format!(
                "the message on `{}` wasn't sent: {reason}",
                waiter.topic
            ))));
        }

        let sent = self
            .held_back
            .take()
            .map(|(_, waiter)| waiter)
            .into_iter()
            .chain(self.in_flight.drain().flat_map(|(_, waiters)| waiters))
            .chain(self.releasing.drain().flat_map(|(_, waiters)| waiters));

        for waiter in sent {
            let _ = waiter.done.send(Err(Error::msg(format!(
                "the connection closed before the message on `{}` was acknowledged, so it may or may not have been delivered: {reason}",
                waiter.topic
            ))));
        }
    }

    fn is_busy(&self) -> bool {
        !self.unsent.is_empty()
            || self.held_back.is_some()
            || !self.in_flight.is_empty()
            || !self.releasing.is_empty()
    }
}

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
    fn packet_ids_are_handed_out_in_queue_order() {
        let mut tracker = Tracker::default();
        let (a, mut a_done) = waiter(QoS::AtLeastOnce);
        let (b, mut b_done) = waiter(QoS::AtMostOnce);
        let (c, mut c_done) = waiter(QoS::ExactlyOnce);
        tracker.unsent.extend([a, b, c]);

        tracker.sent(7); // a
        tracker.sent(0); // b, QoS 0: done when sent
        tracker.sent(8); // c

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
        tracker.sent(3); // b reuses id 3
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

        tracker.sent(1); // a, QoS 2
        tracker.held_back(1); // b would reuse id 1: held back
        tracker.sent(2); // c

        tracker.sent(1); // b goes out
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

    #[test]
    fn a_closed_link_fails_every_waiter_saying_whether_it_was_sent() {
        let mut tracker = Tracker::default();
        let (sent, mut sent_done) = waiter(QoS::AtLeastOnce);
        let (queued, mut queued_done) = waiter(QoS::AtLeastOnce);
        tracker.unsent.extend([sent, queued]);
        tracker.sent(4);

        tracker.fail_all("connection reset");

        let sent_error = sent_done.try_recv().unwrap().unwrap_err().to_string();
        let queued_error = queued_done.try_recv().unwrap().unwrap_err().to_string();
        assert!(
            sent_error.contains("may or may not have been delivered"),
            "{sent_error}"
        );
        assert!(queued_error.contains("wasn't sent"), "{queued_error}");
        assert!(!tracker.is_busy());
    }
}
