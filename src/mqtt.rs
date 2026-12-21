//! The `Mqtt` service: publish, subscribe, queue, and a fake for tests.

use std::collections::HashMap;
use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::Bytes;
use laravel::{Error, Result};
use rumqttc::v5::mqttbytes::matches;
use rumqttc::v5::mqttbytes::v5::PublishProperties;
use tokio::sync::Notify;

use crate::connection::{Live, Outbound};
use crate::job::PublishMqttMessage;
use crate::publisher::Publisher;
use crate::topic::{validate_filter, validate_topic};
use crate::{Message, MqttConfig, Protocol, QoS};

/// Publish and subscribe to MQTT topics. Inject it with `Inject<Mqtt>`, or swap in
/// [`Mqtt::fake()`] in tests.
#[derive(Clone)]
pub struct Mqtt {
    inner: Arc<Inner>,
}

enum Inner {
    Real(MqttConfig, Publishers),
    Fake(Recorder),
}

impl Mqtt {
    /// The real client for `config`.
    pub fn new(config: MqttConfig) -> Self {
        Self {
            inner: Arc::new(Inner::Real(config, Publishers::default())),
        }
    }

    /// A fake that records publishes, queued publishes and subscriptions instead of talking to
    /// a broker. Feed subscribers with [`Mqtt::deliver`].
    pub fn fake() -> Self {
        Self {
            inner: Arc::new(Inner::Fake(Recorder::default())),
        }
    }

    /// Start publishing `payload` to `topic`. Await the result to send it, or call
    /// [`PendingPublish::queue`] to hand it to a queue worker.
    pub fn publish(&self, topic: impl Into<String>, payload: impl Into<Bytes>) -> PendingPublish {
        PendingPublish {
            mqtt: self.clone(),
            connection: None,
            topic: topic.into(),
            payload: payload.into(),
            qos: None,
            retain: None,
            properties: PublishProperties::default(),
        }
    }

    /// Start subscribing to one or more topic filters. Await the result to connect.
    pub fn subscribe<I, S>(&self, filters: I) -> PendingSubscribe
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        PendingSubscribe {
            mqtt: self.clone(),
            connection: None,
            filters: filters.into_iter().map(Into::into).collect(),
            qos: None,
        }
    }

    fn recorder(&self) -> &Recorder {
        match &*self.inner {
            Inner::Fake(recorder) => recorder,
            Inner::Real(..) => panic!(
                "this assertion needs `Mqtt::fake()`; swap it in with `app.swap(Mqtt::fake())`"
            ),
        }
    }

    // ---- Fake: feeding subscribers ------------------------------------------------------

    /// Fake only: hand `message` to every fake subscription whose filters match its topic.
    pub fn deliver(&self, message: Message) {
        let recorder = self.recorder();
        lock(&recorder.inbox).push(message);
        recorder.arrived.notify_waiters();
    }

    // ---- Fake: inspecting --------------------------------------------------------------

    /// Fake only: every published message, in order.
    pub fn published(&self) -> Vec<Message> {
        lock(&self.recorder().published)
            .iter()
            .map(|record| record.message.clone())
            .collect()
    }

    /// Fake only: every queued message, in order.
    pub fn queued(&self) -> Vec<Message> {
        lock(&self.recorder().queued)
            .iter()
            .map(|record| record.message.clone())
            .collect()
    }

    /// Fake only: the filters of every subscription made, in order.
    pub fn subscriptions(&self) -> Vec<Vec<String>> {
        lock(&self.recorder().subscriptions)
            .iter()
            .map(|(_, filters)| filters.clone())
            .collect()
    }

    // ---- Fake: assertions --------------------------------------------------------------

    /// Assert a message was published to `topic`.
    #[track_caller]
    pub fn assert_published(&self, topic: &str) {
        self.assert_published_where(topic, |_| true);
    }

    /// Assert a message was published to `topic` with exactly `payload`.
    #[track_caller]
    pub fn assert_published_payload(&self, topic: &str, payload: impl AsRef<[u8]>) {
        let payload = payload.as_ref();
        let records = lock(&self.recorder().published);
        let on_topic: Vec<&Message> = records
            .iter()
            .map(|record| &record.message)
            .filter(|message| message.topic == topic)
            .collect();

        if !on_topic.is_empty() && !on_topic.iter().any(|m| m.payload.as_ref() == payload) {
            let payloads: Vec<String> = on_topic
                .iter()
                .map(|m| format!("{:?}", String::from_utf8_lossy(&m.payload)))
                .collect();
            panic!(
                "no MQTT message published to `{topic}` had the payload {:?}; payloads published there: {}",
                String::from_utf8_lossy(payload),
                payloads.join(", ")
            );
        }

        assert_recorded(&records, "published", topic, |message| {
            message.payload.as_ref() == payload
        });
    }

    /// Assert a message published to `topic` satisfies `check`.
    #[track_caller]
    pub fn assert_published_where(&self, topic: &str, check: impl Fn(&Message) -> bool) {
        assert_recorded(&lock(&self.recorder().published), "published", topic, check);
    }

    /// Assert a message was published to `topic` on the named connection.
    #[track_caller]
    pub fn assert_published_on(&self, connection: &str, topic: &str) {
        let records = lock(&self.recorder().published);
        let on_connection: Vec<&Record> = records
            .iter()
            .filter(|r| r.message.topic == topic)
            .collect();

        assert!(
            on_connection
                .iter()
                .any(|record| record.connection == connection),
            "no MQTT message was published to `{topic}` on the `{connection}` connection; it was published on: {}",
            if on_connection.is_empty() {
                "none".to_owned()
            } else {
                on_connection
                    .iter()
                    .map(|r| format!("`{}`", r.connection))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        );
    }

    /// Assert nothing was published to `topic`.
    #[track_caller]
    pub fn assert_not_published(&self, topic: &str) {
        let count = count_on(&lock(&self.recorder().published), topic);
        assert!(
            count == 0,
            "{count} MQTT message(s) were unexpectedly published to `{topic}`"
        );
    }

    /// Assert `count` messages were published in total.
    #[track_caller]
    pub fn assert_published_count(&self, count: usize) {
        let actual = lock(&self.recorder().published).len();
        assert!(
            actual == count,
            "expected {count} MQTT message(s) to be published, got {actual}"
        );
    }

    /// Assert nothing was published at all.
    #[track_caller]
    pub fn assert_nothing_published(&self) {
        self.assert_published_count(0);
    }

    /// Assert a message was queued for `topic`.
    #[track_caller]
    pub fn assert_queued(&self, topic: &str) {
        self.assert_queued_where(topic, |_| true);
    }

    /// Assert a message queued for `topic` satisfies `check`.
    #[track_caller]
    pub fn assert_queued_where(&self, topic: &str, check: impl Fn(&Message) -> bool) {
        assert_recorded(&lock(&self.recorder().queued), "queued", topic, check);
    }

    /// Assert nothing was queued at all.
    #[track_caller]
    pub fn assert_nothing_queued(&self) {
        let actual = lock(&self.recorder().queued).len();
        assert!(
            actual == 0,
            "expected no queued MQTT messages, got {actual}"
        );
    }

    /// Assert a subscription included `filter`.
    #[track_caller]
    pub fn assert_subscribed(&self, filter: &str) {
        let subscriptions = lock(&self.recorder().subscriptions);
        let mut made: Vec<&str> = subscriptions
            .iter()
            .flat_map(|(_, filters)| filters.iter().map(String::as_str))
            .collect();

        if made.contains(&filter) {
            return;
        }

        made.sort_unstable();
        made.dedup();

        if made.is_empty() {
            panic!(
                "no MQTT subscription to `{filter}` was made; no subscriptions were made at all"
            );
        }

        panic!(
            "no MQTT subscription to `{filter}` was made; subscriptions were made to: {}",
            made.join(", ")
        );
    }
}

impl std::fmt::Debug for Mqtt {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &*self.inner {
            Inner::Real(config, _) => f.debug_tuple("Mqtt").field(config).finish(),
            Inner::Fake(_) => f.write_str("Mqtt::fake()"),
        }
    }
}

/// A publish being built. Await it to send; it resolves once the broker acknowledges it (for
/// QoS 1 and 2) or once it's written (QoS 0), within the connection's timeout.
#[must_use = "a publish does nothing until it's awaited or queued"]
pub struct PendingPublish {
    mqtt: Mqtt,
    connection: Option<String>,
    topic: String,
    payload: Bytes,
    qos: Option<QoS>,
    retain: Option<bool>,
    properties: PublishProperties,
}

impl PendingPublish {
    /// The quality of service (default: the connection's `qos`).
    pub fn qos(mut self, qos: QoS) -> Self {
        self.qos = Some(qos);
        self
    }

    /// Whether the broker retains the message (default: the connection's `retain`).
    pub fn retain(mut self, retain: bool) -> Self {
        self.retain = Some(retain);
        self
    }

    /// Publish on a named connection instead of the default one.
    pub fn on(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    /// MQTT 5: the broker drops the message if it isn't delivered within `ttl`.
    pub fn expires_in(mut self, ttl: Duration) -> Self {
        self.properties.message_expiry_interval =
            Some(u32::try_from(ttl.as_secs()).unwrap_or(u32::MAX).max(1));
        self
    }

    /// MQTT 5: the payload's content type, e.g. `application/json`.
    pub fn content_type(mut self, content_type: impl Into<String>) -> Self {
        self.properties.content_type = Some(content_type.into());
        self
    }

    /// MQTT 5: add a user property (a key/value header).
    pub fn user_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties
            .user_properties
            .push((key.into(), value.into()));
        self
    }

    /// MQTT 5: where the receiver should send its reply.
    pub fn response_topic(mut self, topic: impl Into<String>) -> Self {
        self.properties.response_topic = Some(topic.into());
        self
    }

    /// MQTT 5: data the receiver echoes back so the reply can be matched to the request.
    pub fn correlation_data(mut self, data: impl Into<Bytes>) -> Self {
        self.properties.correlation_data = Some(data.into());
        self
    }

    /// Hand the publish to a queue worker instead of sending it now. A failed publish fails the
    /// job, so the queue retries it.
    pub async fn queue(self) -> Result<()> {
        let (connection, message) = self.resolve()?;

        match &*self.mqtt.inner {
            Inner::Fake(recorder) => {
                lock(&recorder.queued).push(Record {
                    connection,
                    message,
                });
                Ok(())
            }
            Inner::Real(..) => PublishMqttMessage::from_message(Some(connection), &message)
                .dispatch()
                .await
                .map(|_| ()),
        }
    }

    /// Validate, and fill in the connection's defaults.
    fn resolve(&self) -> Result<(String, Message)> {
        validate_topic(&self.topic)?;

        let (name, qos, retain, protocol) = match &*self.mqtt.inner {
            Inner::Real(config, _) => {
                let (name, connection) = config.connection(self.connection.as_deref())?;
                (
                    name.to_owned(),
                    self.qos.unwrap_or(connection.qos),
                    self.retain.unwrap_or(connection.retain),
                    connection.protocol,
                )
            }
            // Inside an application, the fake uses its MQTT configuration, so it applies the same
            // defaults and rejects the same unknown connections as the real client.
            Inner::Fake(_) => match app_config() {
                Some(config) => {
                    let (name, connection) = config.connection(self.connection.as_deref())?;
                    (
                        name.to_owned(),
                        self.qos.unwrap_or(connection.qos),
                        self.retain.unwrap_or(connection.retain),
                        connection.protocol,
                    )
                }
                None => (
                    self.connection
                        .clone()
                        .unwrap_or_else(|| "default".to_owned()),
                    self.qos.unwrap_or_default(),
                    self.retain.unwrap_or(false),
                    Protocol::V5,
                ),
            },
        };

        let properties = self.properties.clone();
        let mut message = Message::new(self.topic.clone(), self.payload.clone());
        message.qos = qos;
        message.retain = retain;
        message.user_properties = properties.user_properties;
        message.content_type = properties.content_type;
        message.response_topic = properties.response_topic;
        message.correlation_data = properties.correlation_data;
        message.expiry_seconds = properties.message_expiry_interval;
        message.check_protocol(protocol, &name)?;

        Ok((name, message))
    }

    async fn send(self) -> Result<()> {
        let (connection, message) = self.resolve()?;

        match &*self.mqtt.inner {
            Inner::Fake(recorder) => {
                lock(&recorder.published).push(Record {
                    connection,
                    message,
                });
                Ok(())
            }
            Inner::Real(config, publishers) => {
                let (_, settings) = config.connection(Some(&connection))?;

                publishers
                    .get(&connection, settings)?
                    .publish(Outbound {
                        topic: message.topic,
                        payload: message.payload,
                        qos: message.qos,
                        retain: message.retain,
                        properties: self.properties,
                    })
                    .await
            }
        }
    }
}

impl IntoFuture for PendingPublish {
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

/// A subscription being built. Await it to connect and subscribe.
#[must_use = "a subscription does nothing until it's awaited"]
pub struct PendingSubscribe {
    mqtt: Mqtt,
    connection: Option<String>,
    filters: Vec<String>,
    qos: Option<QoS>,
}

impl PendingSubscribe {
    /// The maximum QoS to receive messages with (default: the connection's `qos`).
    pub fn qos(mut self, qos: QoS) -> Self {
        self.qos = Some(qos);
        self
    }

    /// Subscribe on a named connection instead of the default one.
    pub fn on(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    async fn connect(mut self) -> Result<Subscription> {
        // A repeated filter is one subscription.
        let mut seen = std::collections::HashSet::new();
        self.filters.retain(|filter| seen.insert(filter.clone()));

        if self.filters.is_empty() {
            return Err(Error::msg("subscribe to at least one MQTT topic filter"));
        }

        for filter in &self.filters {
            validate_filter(filter)?;
        }

        match &*self.mqtt.inner {
            Inner::Fake(recorder) => {
                let connection = match app_config() {
                    Some(config) => config.connection(self.connection.as_deref())?.0.to_owned(),
                    None => self.connection.unwrap_or_else(|| "default".to_owned()),
                };
                lock(&recorder.subscriptions).push((connection.clone(), self.filters.clone()));

                Ok(Subscription {
                    connection,
                    source: Source::Fake {
                        mqtt: self.mqtt.clone(),
                        filters: self.filters,
                        next: 0,
                    },
                })
            }
            Inner::Real(config, _) => {
                let (name, settings) = config.connection(self.connection.as_deref())?;
                let live = Live::connect(settings, &self.filters, self.qos.unwrap_or(settings.qos))
                    .await?;

                Ok(Subscription {
                    connection: name.to_owned(),
                    source: Source::Live(Box::new(live)),
                })
            }
        }
    }
}

impl IntoFuture for PendingSubscribe {
    type Output = Result<Subscription>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<Subscription>> + Send>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.connect())
    }
}

/// An active subscription. Call [`recv`](Self::recv) in a loop; it reconnects on its own.
pub struct Subscription {
    connection: String,
    source: Source,
}

enum Source {
    Live(Box<Live>),
    Fake {
        mqtt: Mqtt,
        filters: Vec<String>,
        next: usize,
    },
}

impl Subscription {
    /// The name of the connection this subscription uses.
    pub fn connection(&self) -> &str {
        &self.connection
    }

    /// Wait for the next message.
    ///
    /// The previous message is acknowledged to the broker now, once you've finished with it. If
    /// the process dies while handling a QoS 1 or 2 message, a persistent session gets it again.
    pub async fn recv(&mut self) -> Result<Message> {
        match &mut self.source {
            Source::Live(live) => live.recv().await,
            Source::Fake {
                mqtt,
                filters,
                next,
            } => loop {
                let recorder = mqtt.recorder();
                let arrived = recorder.arrived.notified();

                {
                    let inbox = lock(&recorder.inbox);

                    while *next < inbox.len() {
                        let message = &inbox[*next];
                        *next += 1;

                        if filters
                            .iter()
                            .any(|filter| matches(&message.topic, unshared(filter)))
                        {
                            return Ok(message.clone());
                        }
                    }
                }

                arrived.await;
            },
        }
    }

    /// Don't acknowledge the message received last, so the broker redelivers it on reconnect
    /// (persistent sessions only).
    pub(crate) fn keep_unacknowledged(&mut self) {
        if let Source::Live(live) = &mut self.source {
            live.keep_unacknowledged();
        }
    }

    /// Disconnect cleanly: acknowledge the message received last and disconnect, so the broker
    /// doesn't send the Last Will. Dropping a subscription without this is an unclean disconnect.
    pub async fn disconnect(self) {
        if let Source::Live(live) = self.source {
            live.disconnect().await;
        }
    }
}

/// `$share/<group>/<filter>` matches topics like `<filter>`.
fn unshared(filter: &str) -> &str {
    filter
        .strip_prefix("$share/")
        .and_then(|rest| rest.split_once('/'))
        .map_or(filter, |(_, inner)| inner)
}

#[derive(Default)]
struct Recorder {
    published: Mutex<Vec<Record>>,
    queued: Mutex<Vec<Record>>,
    subscriptions: Mutex<Vec<(String, Vec<String>)>>,
    inbox: Mutex<Vec<Message>>,
    arrived: Notify,
}

/// The shared publishing connection of each named connection, opened on first use.
#[derive(Default)]
struct Publishers(Mutex<HashMap<String, Arc<Publisher>>>);

impl Publishers {
    fn get(&self, name: &str, settings: &crate::ConnectionConfig) -> Result<Arc<Publisher>> {
        let publisher = lock(&self.0)
            .entry(name.to_owned())
            .or_insert_with(|| Arc::new(Publisher::new(settings)))
            .clone();

        Ok(publisher)
    }
}

struct Record {
    connection: String,
    message: Message,
}

/// The application's MQTT configuration, when running inside an application.
pub(crate) fn app_config() -> Option<MqttConfig> {
    laravel::context::Context::current()?;

    laravel::config().get::<MqttConfig>().cloned()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn count_on(records: &[Record], topic: &str) -> usize {
    records
        .iter()
        .filter(|record| record.message.topic == topic)
        .count()
}

#[track_caller]
fn assert_recorded(records: &[Record], verb: &str, topic: &str, check: impl Fn(&Message) -> bool) {
    let on_topic: Vec<&Message> = records
        .iter()
        .map(|record| &record.message)
        .filter(|m| m.topic == topic)
        .collect();

    if on_topic.iter().any(|message| check(message)) {
        return;
    }

    if on_topic.is_empty() {
        let mut topics: Vec<&str> = records
            .iter()
            .map(|record| record.message.topic.as_str())
            .collect();
        topics.sort_unstable();
        topics.dedup();

        if topics.is_empty() {
            panic!("no MQTT message was {verb} to `{topic}`; nothing was {verb} at all");
        }

        panic!(
            "no MQTT message was {verb} to `{topic}`; topics {verb} to: {}",
            topics.join(", ")
        );
    }

    let payloads: Vec<String> = on_topic
        .iter()
        .map(|m| format!("{:?}", String::from_utf8_lossy(&m.payload)))
        .collect();
    panic!(
        "no matching MQTT message was {verb} to `{topic}`; payloads {verb} there: {}",
        payloads.join(", ")
    );
}
