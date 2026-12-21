//! A long-lived connection per broker for publishing.
//!
//! Publishes share the connection and are pipelined: many can be in flight at once, and each
//! caller waits only for its own acknowledgement. rumqttc doesn't tell a caller which packet id
//! its publish got, but it reports every publish it sends (`Outgoing::Publish(pkid)`) in the
//! order the publishes were queued. So each caller registers itself and queues its publish in
//! one step, under a lock, and the driver hands out packet ids first in, first out, then matches
//! each PUBACK / PUBREC / PUBCOMP by packet id.
//!
//! That matching only holds while rumqttc's view and ours agree, so a connection is never
//! reconnected in place (on a clean reconnect rumqttc silently drops everything in flight).
//! When a connection (a [`Link`]) closes, every publish still waiting on it settles at once:
//! one that was never handed to the socket is sent again on the next link, and one that was
//! fails, saying it may or may not have been delivered.
//!
//! A link retires (takes no new publishes, finishes what it has, then disconnects) when a
//! publish on it times out while the broker has gone quiet, since the connection may be dead
//! without the socket knowing, or
//! when rejected QoS 2 publishes have leaked too many of rumqttc's in-flight slots (rumqttc
//! doesn't release the slot of a QoS 2 publish rejected at PUBREC). A retired link that doesn't
//! finish within the timeout is closed. A link that can't make progress at all is closed at once.
//!
//! rumqttc drops a publish it can't encode (too large for the broker) after reporting it, so
//! publishes are checked against the broker's limit first.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use laravel::{Error, Result};
use rumqttc::Outgoing;
use rumqttc::v5::mqttbytes::v5::{Packet, PubAckReason, PubCompReason, PubRecReason, Publish};
use rumqttc::v5::{AsyncClient, Event, EventLoop};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::time::Instant;

use crate::connection::{Outbound, connection_failed, random_client_id, refused, rejected};
use crate::{ConnectionConfig, QoS};

/// Publishes a connection may have unacknowledged at once (the broker may allow fewer).
const IN_FLIGHT: u16 = 100;

/// Publishes that may wait in rumqttc's queue before callers wait to add more.
const QUEUE_CAPACITY: usize = 256;

/// After this many links closed before sending a publish, wait [`RETRY_DELAY`] between tries.
const QUICK_ATTEMPTS: usize = 3;
const RETRY_DELAY: Duration = Duration::from_millis(100);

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
        let mut attempts = 0;

        loop {
            attempts += 1;
            let link = self.link()?;

            let reason = match link.publish(&message, deadline).await {
                Sent::Done(result) => return result,
                Sent::Not(reason) => reason,
            };

            // A link that never connected means the broker can't be reached: say so.
            if !link.shared.connected.load(Ordering::SeqCst) {
                return Err(Error::msg(reason));
            }

            // Links keep closing (a broker rejecting a flood of QoS 2 messages, say): keep
            // trying until the deadline, but slow down so a misbehaving broker isn't flooded
            // with connections.
            let retry_at = if attempts >= QUICK_ATTEMPTS {
                Instant::now() + RETRY_DELAY
            } else {
                Instant::now()
            };

            if retry_at >= deadline {
                return Err(Error::msg(format!(
                    "the message on `{}` wasn't sent: {reason}",
                    message.topic
                )));
            }

            tokio::time::sleep_until(retry_at).await;
        }
    }

    /// The current link, or a new one when there's none or it has retired.
    fn link(&self) -> Result<Arc<Link>> {
        let mut current = lock(&self.link);

        if let Some(link) = current.as_ref()
            && !link.shared.retired.load(Ordering::SeqCst)
        {
            return Ok(Arc::clone(link));
        }

        let link = Link::open(&self.config, &self.broker)?;
        *current = Some(Arc::clone(&link));

        Ok(link)
    }
}

/// What became of a publish on one link.
enum Sent {
    /// Settled: acknowledged, rejected, timed out, or lost in flight.
    Done(Result<()>),
    /// Never handed to the connection, which closed or retired; the reason. Safe to resend.
    Not(String),
}

/// The state of a link.
#[derive(Clone, Debug)]
enum State {
    Connecting,
    Up { max_packet: Option<u32> },
    Closed(String),
}

/// What a link's callers and its driver share.
struct Shared {
    client: AsyncClient,
    broker: String,
    timeout: Duration,
    tracker: Mutex<Tracker>,
    /// The broker accepted the connection.
    connected: AtomicBool,
    /// When the link opened, and when the broker last sent anything (milliseconds since then).
    opened: Instant,
    heard_at: AtomicU64,
    /// The link takes no new publishes.
    retired: AtomicBool,
    disconnecting: AtomicBool,
    /// Tells the driver to close the connection now.
    close: Notify,
}

impl Shared {
    /// Stop taking new publishes; disconnect once the ones in progress are settled, or close
    /// the connection after `drain`.
    fn retire(self: &Arc<Self>, drain: Duration) {
        if self.retired.swap(true, Ordering::SeqCst) {
            return;
        }

        self.disconnect_if_idle();

        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let shared = Arc::clone(self);
                runtime.spawn(async move {
                    tokio::time::sleep(drain).await;
                    shared.close.notify_one();
                });
            }
            Err(_) => self.close.notify_one(),
        }
    }

    /// The broker sent something.
    fn heard(&self) {
        let millis = u64::try_from(self.opened.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.heard_at.store(millis, Ordering::SeqCst);
    }

    /// A publish timed out. If the broker has also been silent for a while, the connection may
    /// be dead without the network noticing: retire it, so new publishes get a new one. A broker
    /// that's merely slow keeps its connection.
    fn timed_out(self: &Arc<Self>) {
        let heard = self.opened + Duration::from_millis(self.heard_at.load(Ordering::SeqCst));

        if heard.elapsed() >= self.timeout / 2 {
            self.retire(self.timeout);
        }
    }

    fn disconnect_if_idle(&self) {
        if !self.retired.load(Ordering::SeqCst) || lock(&self.tracker).is_busy() {
            return;
        }

        if !self.disconnecting.swap(true, Ordering::SeqCst) {
            let _ = self.client.try_disconnect();
        }
    }
}

/// One connection: a rumqttc client and the driver task that owns its event loop.
struct Link {
    shared: Arc<Shared>,
    state: watch::Receiver<State>,
    /// Room in rumqttc's request queue; a permit is held until the publish is handed over.
    queue: Arc<Semaphore>,
}

impl Link {
    fn open(config: &ConnectionConfig, broker: &str) -> Result<Arc<Self>> {
        config.validate()?;
        let mut options = config.options(&random_client_id(), false)?;
        options.set_outgoing_inflight_upper_limit(IN_FLIGHT);

        // Room for every permit, plus the DISCONNECT: queueing never has to wait.
        let (client, events) = AsyncClient::new(options, QUEUE_CAPACITY + 8);
        let (state_tx, state) = watch::channel(State::Connecting);
        let shared = Arc::new(Shared {
            client,
            broker: broker.to_owned(),
            timeout: config.timeout,
            tracker: Mutex::new(Tracker::default()),
            connected: AtomicBool::new(false),
            opened: Instant::now(),
            heard_at: AtomicU64::new(0),
            retired: AtomicBool::new(false),
            disconnecting: AtomicBool::new(false),
            close: Notify::new(),
        });

        tokio::spawn(drive(events, Arc::clone(&shared), state_tx, config.clone()));

        Ok(Arc::new(Self {
            shared,
            state,
            queue: Arc::new(Semaphore::new(QUEUE_CAPACITY)),
        }))
    }

    async fn publish(&self, message: &Outbound, deadline: Instant) -> Sent {
        let topic = &message.topic;

        let max_packet = match self.wait_until_up(deadline).await {
            Ok(max_packet) => max_packet,
            Err(sent) => return sent,
        };

        if let Some(max) = max_packet {
            let mut packet = Publish::new(
                topic.clone(),
                message.qos.to_rumqttc(),
                message.payload.clone(),
                Some(message.properties.clone()),
            );
            // QoS 1 and 2 publishes carry a 2-byte packet id, counted only when it's set.
            packet.pkid = 1;
            let size = packet.size();

            if size > max as usize {
                return Sent::Done(Err(refused(format!(
                    "the MQTT message on `{topic}` is {size} bytes, but the broker at {} accepts at most {max}",
                    self.shared.broker
                ))));
            }
        }

        let permit = match tokio::time::timeout_at(deadline, self.queue.clone().acquire_owned())
            .await
        {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => return Sent::Not(self.closed_reason()),
            Err(_) => {
                self.shared.timed_out();
                // Never queued, so it can't go out later.
                return Sent::Done(Err(Error::msg(format!(
                    "the message on `{topic}` wasn't sent: the queue for the MQTT broker at {} was still full after {:?}",
                    self.shared.broker, self.shared.timeout
                ))));
            }
        };

        let (done, outcome) = oneshot::channel();

        // Registering and queueing happen together, with nothing to cancel in between, so the
        // order of `tracker.unsent` always matches rumqttc's queue.
        let id = {
            let mut tracker = lock(&self.shared.tracker);

            if self.shared.retired.load(Ordering::SeqCst) {
                return Sent::Not(self.closed_reason());
            }

            let id = tracker.next_id();
            tracker.unsent.push_back(Waiter {
                id,
                qos: message.qos,
                topic: topic.clone(),
                done,
                permit: Some(permit),
            });

            let queued = self.shared.client.try_publish_with_properties(
                topic.clone(),
                message.qos.to_rumqttc(),
                message.retain,
                message.payload.clone(),
                message.properties.clone(),
            );

            if queued.is_err() {
                tracker.unsent.pop_back();
                return Sent::Not(self.closed_reason());
            }

            id
        };

        match tokio::time::timeout_at(deadline, outcome).await {
            Ok(Ok(sent)) => sent,
            Ok(Err(_)) => Sent::Done(Err(Error::msg(format!(
                "the connection to the MQTT broker at {} closed before the message on `{topic}` was acknowledged, so it may or may not have been delivered",
                self.shared.broker
            )))),
            Err(_) => {
                let unsent = lock(&self.shared.tracker).is_unsent(id);
                self.shared.timed_out();

                Sent::Done(Err(if unsent {
                    self.still_queued(topic)
                } else {
                    Error::msg(format!(
                        "the MQTT broker at {} didn't acknowledge the message on `{topic}` within {:?}; it may still be delivered",
                        self.shared.broker, self.shared.timeout
                    ))
                }))
            }
        }
    }

    /// Wait until the link is connected, returning the broker's maximum packet size.
    async fn wait_until_up(&self, deadline: Instant) -> std::result::Result<Option<u32>, Sent> {
        let mut state = self.state.clone();

        loop {
            match state.borrow_and_update().clone() {
                State::Up { max_packet } => return Ok(max_packet),
                State::Closed(reason) => return Err(Sent::Not(reason)),
                State::Connecting => {}
            }

            match tokio::time::timeout_at(deadline, state.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err(Sent::Not(self.closed_reason())),
                Err(_) => {
                    return Err(Sent::Done(Err(Error::msg(format!(
                        "the MQTT broker at {} didn't respond within {:?}",
                        self.shared.broker, self.shared.timeout
                    )))));
                }
            }
        }
    }

    /// The publish is still in the queue: the broker is slow, or the connection is down.
    fn still_queued(&self, topic: &str) -> Error {
        Error::msg(format!(
            "the message on `{topic}` was still waiting to be sent to the MQTT broker at {} after {:?}; it may still be sent",
            self.shared.broker, self.shared.timeout
        ))
    }

    fn closed_reason(&self) -> String {
        match &*self.state.borrow() {
            State::Closed(reason) => reason.clone(),
            _ => format!(
                "the connection to the MQTT broker at {} was closed",
                self.shared.broker
            ),
        }
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        // Nobody is waiting on the link any more: disconnect, or close it shortly.
        self.shared
            .retire(self.shared.timeout.min(Duration::from_secs(1)));
    }
}

/// Drive one link until it closes: hand out packet ids, settle acknowledgements, and then
/// settle everything still waiting on it.
async fn drive(
    mut events: EventLoop,
    shared: Arc<Shared>,
    state: watch::Sender<State>,
    config: ConnectionConfig,
) {
    let broker = shared.broker.clone();
    // rumqttc's in-flight window: our limit, or the broker's receive maximum if lower.
    let mut window = IN_FLIGHT;
    // In-flight slots lost to rejected QoS 2 publishes.
    let mut leaked = 0u16;

    let reason = loop {
        let event = tokio::select! {
            biased;
            () = shared.close.notified() => {
                break format!("the connection to the MQTT broker at {broker} stopped responding and was closed");
            }
            event = events.poll() => event,
        };

        let event = match event {
            Ok(event) => event,
            Err(error) => break connection_failed(&broker, &config, &error).to_string(),
        };

        if matches!(event, Event::Incoming(_)) {
            shared.heard();
        }

        match &event {
            Event::Incoming(Packet::ConnAck(ack)) => {
                let properties = ack.properties.as_ref();
                window = properties
                    .and_then(|properties| properties.receive_max)
                    .unwrap_or(IN_FLIGHT)
                    .clamp(1, IN_FLIGHT);
                shared.connected.store(true, Ordering::SeqCst);
                let _ = state.send(State::Up {
                    max_packet: properties.and_then(|properties| properties.max_packet_size),
                });
                continue;
            }
            Event::Outgoing(Outgoing::Disconnect) => {
                break format!("the connection to the MQTT broker at {broker} was closed");
            }
            _ => {}
        }

        let rejection = lock(&shared.tracker).apply(&event);

        if let Some(rejection) = rejection {
            if rejection.leaked {
                leaked += 1;
            }

            // rumqttc can't send anything else: its window is full of leaked slots, or the
            // publish it holds back for this packet id will never be released.
            if leaked >= window || rejection.blocks_held_back {
                break format!(
                    "the connection to the MQTT broker at {broker} was closed because rejected messages blocked it"
                );
            }

            if leaked >= (window / 2).max(1) {
                shared.retire(shared.timeout);
            }
        }

        shared.disconnect_if_idle();
    };

    shared.retired.store(true, Ordering::SeqCst);
    let _ = state.send(State::Closed(reason.clone()));

    let mut tracker = lock(&shared.tracker);
    // Events rumqttc queued but we haven't seen: a publish it reported is one it handed to the
    // socket.
    while let Some(event) = events.state.events.pop_front() {
        tracker.apply(&event);
    }
    tracker.close(&reason);
}

/// A caller waiting for its publish to be settled.
struct Waiter {
    id: u64,
    qos: QoS,
    topic: String,
    done: oneshot::Sender<Sent>,
    /// Room in rumqttc's request queue, given back once rumqttc takes the publish.
    permit: Option<OwnedSemaphorePermit>,
}

/// A publish the broker rejected.
struct Rejection {
    /// rumqttc won't release its in-flight slot.
    leaked: bool,
    /// rumqttc holds back a publish for the same packet id, and never will release it.
    blocks_held_back: bool,
}

/// How the broker settled a publish: `Err((reason, detail))` when it rejected it.
type Outcome = std::result::Result<(), (String, Option<String>)>;

#[derive(Default)]
struct Tracker {
    next_id: u64,
    /// Queued with rumqttc, not yet given a packet id; in queue order.
    unsent: VecDeque<Waiter>,
    /// A publish rumqttc holds back, unsent, because its packet id is still in use
    /// (acknowledgements arrived out of order). It's sent with that id once the id is free.
    held_back: Option<(u16, Waiter)>,
    /// Sent at QoS 1 or 2, waiting for PUBACK / PUBREC; per packet id, oldest first (a
    /// held-back publish queues behind the one whose id it reuses).
    in_flight: HashMap<u16, VecDeque<Waiter>>,
    /// QoS 2, past PUBREC and waiting for PUBCOMP. rumqttc frees the packet id at PUBREC, so a
    /// new publish may already be using it.
    releasing: HashMap<u16, VecDeque<Waiter>>,
}

impl Tracker {
    fn next_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    /// Track what rumqttc reports; a rejection is returned for the driver to act on.
    fn apply(&mut self, event: &Event) -> Option<Rejection> {
        match event {
            Event::Outgoing(Outgoing::Publish(pkid)) => self.sent(*pkid),
            Event::Outgoing(Outgoing::AwaitAck(pkid)) => self.held_back(*pkid),
            Event::Incoming(Packet::PubAck(ack)) => {
                let outcome = match ack.reason {
                    PubAckReason::Success | PubAckReason::NoMatchingSubscribers => Ok(()),
                    reason => Err((
                        format!("{reason:?}"),
                        ack.properties
                            .as_ref()
                            .and_then(|properties| properties.reason_string.clone()),
                    )),
                };
                let failed = outcome.is_err();
                self.finish(ack.pkid, outcome);

                if failed {
                    return Some(Rejection {
                        leaked: false,
                        blocks_held_back: self.holds_back(ack.pkid),
                    });
                }
            }
            Event::Incoming(Packet::PubRec(rec)) => match rec.reason {
                PubRecReason::Success | PubRecReason::NoMatchingSubscribers => {
                    self.received(rec.pkid);
                }
                reason => {
                    self.finish(
                        rec.pkid,
                        Err((
                            format!("{reason:?}"),
                            rec.properties
                                .as_ref()
                                .and_then(|properties| properties.reason_string.clone()),
                        )),
                    );

                    return Some(Rejection {
                        leaked: true,
                        blocks_held_back: self.holds_back(rec.pkid),
                    });
                }
            },
            Event::Incoming(Packet::PubComp(comp)) => {
                let outcome = match comp.reason {
                    PubCompReason::Success => Ok(()),
                    reason => Err((format!("{reason:?}"), None)),
                };
                let failed = outcome.is_err();
                self.completed(comp.pkid, outcome);

                if failed {
                    return Some(Rejection {
                        leaked: true,
                        blocks_held_back: false,
                    });
                }
            }
            _ => {}
        }

        None
    }

    /// rumqttc sent a publish with `pkid`.
    fn sent(&mut self, pkid: u16) {
        if pkid != 0 && self.holds_back(pkid) {
            // The held-back publish, now going out.
            if let Some((_, waiter)) = self.held_back.take() {
                self.in_flight.entry(pkid).or_default().push_back(waiter);
            }
            return;
        }

        let Some(mut waiter) = self.unsent.pop_front() else {
            return;
        };
        waiter.permit = None;

        if waiter.qos == QoS::AtMostOnce || pkid == 0 {
            let _ = waiter.done.send(Sent::Done(Ok(())));
        } else {
            self.in_flight.entry(pkid).or_default().push_back(waiter);
        }
    }

    /// rumqttc is holding the next publish back until `pkid` is free.
    fn held_back(&mut self, pkid: u16) {
        if let Some(mut waiter) = self.unsent.pop_front() {
            waiter.permit = None;
            self.held_back = Some((pkid, waiter));
        }
    }

    fn holds_back(&self, pkid: u16) -> bool {
        self.held_back.as_ref().is_some_and(|(id, _)| *id == pkid)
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

    fn is_unsent(&self, id: u64) -> bool {
        self.unsent.iter().any(|waiter| waiter.id == id)
            || self
                .held_back
                .as_ref()
                .is_some_and(|(_, waiter)| waiter.id == id)
    }

    /// The link closed: what was never sent can be sent again, and what was sent may or may
    /// not have arrived.
    fn close(&mut self, reason: &str) {
        let unsent = self
            .unsent
            .drain(..)
            .chain(self.held_back.take().map(|(_, waiter)| waiter));

        for waiter in unsent {
            let _ = waiter.done.send(Sent::Not(reason.to_owned()));
        }

        let sent = self
            .in_flight
            .drain()
            .flat_map(|(_, waiters)| waiters)
            .chain(self.releasing.drain().flat_map(|(_, waiters)| waiters));

        for waiter in sent {
            let _ = waiter.done.send(Sent::Done(Err(Error::msg(format!(
                "the message on `{}` was sent but not acknowledged, so it may or may not have been delivered: {reason}",
                waiter.topic
            )))));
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
    let _ = waiter.done.send(Sent::Done(result));
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn waiter(tracker: &mut Tracker, qos: QoS) -> oneshot::Receiver<Sent> {
        let (done, outcome) = oneshot::channel();
        let id = tracker.next_id();
        tracker.unsent.push_back(Waiter {
            id,
            qos,
            topic: "t".into(),
            done,
            permit: None,
        });
        outcome
    }

    fn ok(outcome: &mut oneshot::Receiver<Sent>) -> bool {
        matches!(outcome.try_recv(), Ok(Sent::Done(Ok(()))))
    }

    fn pending(outcome: &mut oneshot::Receiver<Sent>) -> bool {
        outcome.try_recv().is_err()
    }

    #[test]
    fn packet_ids_are_handed_out_in_queue_order() {
        let mut tracker = Tracker::default();
        let mut a = waiter(&mut tracker, QoS::AtLeastOnce);
        let mut b = waiter(&mut tracker, QoS::AtMostOnce);
        let mut c = waiter(&mut tracker, QoS::ExactlyOnce);

        tracker.sent(7); // a
        tracker.sent(0); // b, QoS 0: done when sent
        tracker.sent(8); // c

        assert!(ok(&mut b));
        assert!(tracker.unsent.is_empty());

        tracker.finish(8, Err(("NotAuthorized".into(), None))); // c: PUBREC rejected
        tracker.finish(7, Ok(())); // a: PUBACK

        assert!(ok(&mut a));
        assert!(matches!(c.try_recv(), Ok(Sent::Done(Err(_)))));
        assert!(!tracker.is_busy());
    }

    #[test]
    fn a_new_publish_can_reuse_the_id_of_a_qos_2_publish_waiting_for_pubcomp() {
        let mut tracker = Tracker::default();
        let mut a = waiter(&mut tracker, QoS::ExactlyOnce);
        let mut b = waiter(&mut tracker, QoS::AtLeastOnce);

        tracker.sent(3); // a, QoS 2
        tracker.received(3); // PUBREC: id 3 is free again
        tracker.sent(3); // b reuses id 3
        assert!(tracker.unsent.is_empty());

        tracker.finish(3, Ok(())); // b: PUBACK
        assert!(ok(&mut b));
        assert!(pending(&mut a), "a still waits for PUBCOMP");

        tracker.completed(3, Ok(())); // a: PUBCOMP
        assert!(ok(&mut a));
        assert!(!tracker.is_busy());
    }

    #[test]
    fn a_held_back_publish_is_settled_after_the_one_whose_id_it_reuses() {
        let mut tracker = Tracker::default();
        let mut a = waiter(&mut tracker, QoS::ExactlyOnce);
        let mut b = waiter(&mut tracker, QoS::AtLeastOnce);
        let mut c = waiter(&mut tracker, QoS::AtLeastOnce);

        tracker.sent(1); // a, QoS 2
        tracker.held_back(1); // b would reuse id 1: held back
        tracker.sent(2); // c

        tracker.sent(1); // b goes out
        tracker.received(1); // a: PUBREC
        tracker.completed(1, Ok(())); // a: PUBCOMP
        assert!(ok(&mut a));
        assert!(pending(&mut b), "b isn't settled yet");

        tracker.finish(2, Ok(())); // c
        tracker.finish(1, Ok(())); // b: PUBACK
        assert!(ok(&mut b));
        assert!(ok(&mut c));
        assert!(!tracker.is_busy());
    }

    #[test]
    fn a_closed_link_resends_what_it_never_sent_and_fails_the_rest() {
        let mut tracker = Tracker::default();
        let mut sent = waiter(&mut tracker, QoS::AtLeastOnce);
        let mut collided = waiter(&mut tracker, QoS::AtLeastOnce);
        let mut queued = waiter(&mut tracker, QoS::AtMostOnce);
        tracker.sent(4);
        tracker.held_back(4);

        tracker.close("connection reset");

        let Ok(Sent::Done(Err(error))) = sent.try_recv() else {
            panic!("the sent message should fail");
        };
        assert!(
            error
                .to_string()
                .contains("may or may not have been delivered"),
            "{error}"
        );
        assert!(matches!(collided.try_recv(), Ok(Sent::Not(_))));
        assert!(matches!(queued.try_recv(), Ok(Sent::Not(_))));
        assert!(!tracker.is_busy());
    }

    #[test]
    fn a_rejection_for_the_id_of_a_held_back_publish_is_reported_as_blocking() {
        use rumqttc::v5::mqttbytes::v5::PubAck;

        let mut tracker = Tracker::default();
        let _a = waiter(&mut tracker, QoS::AtLeastOnce);
        let _b = waiter(&mut tracker, QoS::AtLeastOnce);
        tracker.sent(1);
        tracker.held_back(1);

        let mut ack = PubAck::new(1, None);
        ack.reason = PubAckReason::NotAuthorized;
        let rejection = tracker
            .apply(&Event::Incoming(Packet::PubAck(ack)))
            .expect("a rejection");

        assert!(rejection.blocks_held_back);
        assert!(!rejection.leaked);
    }
}
