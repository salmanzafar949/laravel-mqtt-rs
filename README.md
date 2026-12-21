# laravel-mqtt-rs

[![Crates.io](https://img.shields.io/crates/v/laravel-mqtt-rs.svg)](https://crates.io/crates/laravel-mqtt-rs)
[![Downloads](https://img.shields.io/crates/d/laravel-mqtt-rs.svg)](https://crates.io/crates/laravel-mqtt-rs)
[![Docs.rs](https://img.shields.io/docsrs/laravel-mqtt-rs)](https://docs.rs/laravel-mqtt-rs)
[![CI](https://github.com/salmanzafar949/laravel-mqtt-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/salmanzafar949/laravel-mqtt-rs/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/laravel-mqtt-rs.svg)](https://github.com/salmanzafar949/laravel-mqtt-rs/blob/main/Cargo.toml)
[![Laravel for Rust](https://img.shields.io/badge/Laravel%20for%20Rust-0.4-f9322c.svg)](https://laravel.com/rust)
[![MQTT 5 and 3.1.1](https://img.shields.io/badge/MQTT-5%20%7C%203.1.1-660066.svg)](https://mqtt.org)
[![License: MIT](https://img.shields.io/crates/l/laravel-mqtt-rs.svg)](LICENSE)

MQTT 5 (and 3.1.1) for [Laravel for Rust](https://laravel.com/rust): publish and subscribe,
handle received messages as framework events, queue publishes, and test with a fake.

From the author of [`salmanzafar/laravel-mqtt`](https://github.com/salmanzafar949/MQTT-Laravel)
for Laravel (PHP). Built on [`rumqttc`](https://github.com/bytebeamio/rumqtt).

> **Beta.** Laravel for Rust is in beta and so is this crate. Expect breaking changes before 1.0.

## Features

- **Publish** with QoS 0, 1 or 2. The call resolves once the broker has acknowledged the message,
  and fails with the broker's reason code if it rejects it.
- **MQTT 5 properties**: message expiry, user properties, content type, response topic and
  correlation data.
- **MQTT 3.1.1** too, per connection, for brokers and devices that don't speak MQTT 5.
- **Subscribe** from code (`mqtt.subscribe([...]).await`) or with `mqtt:subscribe`. Wildcards and
  shared subscriptions (`$share/<group>/<filter>`) are supported, and the subscriber reconnects
  with backoff.
- **Events**: `mqtt:subscribe` dispatches `MqttMessageReceived`, so ordinary and queued
  `#[listener]`s handle incoming messages.
- **Queued publishing**: `.queue()` hands a publish to a queue worker. A failed publish fails the
  job, so it's retried.
- **Last Will**, **persistent sessions**, **TLS** with a private CA, and **mutual TLS** with
  client certificates.
- **Named connections** for more than one broker.
- **Notification channel**: send framework notifications as MQTT messages, sent or queued.
- **`mqtt:publish`** and **`mqtt:subscribe`** commands.
- **A fake** with assertions on publishes, queued publishes and subscriptions, which can also feed
  messages to subscribers.
- **Checked at boot**: an invalid QoS, port, timeout or keep-alive, a client certificate without
  its key, or a persistent session without a client id stops the application before it starts.

## Installation

```shell
cargo add laravel-mqtt-rs
```

The crate is named `laravel-mqtt-rs` and imported as `laravel_mqtt`. Register the provider in
`src/app.rs`:

```rust
use laravel::Application;

Application::configure()
    .with_providers(|providers| {
        providers.add(laravel_mqtt::MqttServiceProvider);
    })
```

Point it at your broker in `.env`:

```ini
MQTT_HOST=127.0.0.1
```

Without the provider, the `Mqtt` service, the commands and the `MqttConfig` section don't exist,
and the framework reports that ("there's no `Mqtt` service", "unknown command `mqtt:publish`",
or "config section `MqttConfig` isn't set").

## Publishing

Inject `Mqtt` into a handler, job or command:

```rust
use laravel::container::Inject;
use laravel_mqtt::{Mqtt, QoS};

pub async fn switch_on(mqtt: Inject<Mqtt>) -> laravel::Result<&'static str> {
    mqtt.publish("lights/hall", "on").qos(QoS::AtLeastOnce).retain(true).await?;

    Ok("On")
}
```

With MQTT 5 properties:

```rust
use std::time::Duration;

mqtt.publish("orders/created", serde_json::to_vec(&order)?)
    .qos(QoS::ExactlyOnce)
    .content_type("application/json")
    .user_property("tenant", "acme")
    .expires_in(Duration::from_secs(300)) // rounded up to whole seconds
    .response_topic("orders/created/replies")
    .correlation_data(order.id.to_be_bytes().to_vec())
    .await?;
```

Publishes share one connection per broker, opened on the first publish and kept open (with a
clean session, a random client id and no Last Will). Many publishes can be in flight on it at
once, and each call waits only for its own acknowledgement, so publishing is fast even over TLS.
If the broker is down, a publish fails straight away instead of waiting out the timeout.

When the connection drops, or the broker disconnects, the publishes waiting on it are settled at
once. One that hadn't been handed to the connection yet is sent again on a new connection (shared
by all of them), until its timeout runs out. One that had been sent but not acknowledged fails
with "may or may not have been delivered": it's never resent automatically, since that could
deliver it twice. A publish that returns `Ok` at QoS 1 or 2 was acknowledged by the broker; at
QoS 0 it was handed to the connection, with no guarantee it arrives. An error saying "wasn't
sent" means the message never left.

A publish fails if the broker doesn't acknowledge it within `MQTT_TIMEOUT` seconds, including
any time spent connecting or waiting behind other publishes. A publish that timed out may still
reach the broker (the error says whether it may), so a retry can deliver it twice; QoS 1 allows
duplicates anyway. If the broker has also gone quiet, the connection may be dead without the
network noticing, so it's retired: new publishes get a new connection, and the old one is closed
once its publishes are settled, or after another `MQTT_TIMEOUT`. Over MQTT 5, a message larger
than the broker accepts is refused before it's sent.

### Queued publishing

To keep a request from waiting on the broker, queue the publish instead of awaiting it:

```rust
mqtt.publish("orders/created", payload).qos(QoS::AtLeastOnce).queue().await?;
```

A queue worker (`laravel queue:work`) runs it as a `PublishMqttMessage` job. A publish that fails
because the broker is unreachable or slow is retried: up to 5 attempts in all, waiting 5 seconds,
30 seconds, then 2 minutes between them, before the job is recorded as failed. Over MQTT 5, one the
broker rejects (a reason code such as `NotAuthorized`), or that's larger than the broker accepts,
fails at once, since sending it again wouldn't help. Binary payloads are supported.

The topic, the QoS and the connection name are checked when you call `.queue()`; the broker's
size limit is only known to the worker. A message expiry counts from when the message was queued:
the worker publishes it with the time that's left, or not at all if it has run out.

### From the command line

```shell
laravel mqtt:publish lights/hall on --qos 1 --retain
```

`mqtt:publish <topic> <message>` takes `--qos 0|1|2` (default `MQTT_QOS`), `--retain` or
`--no-retain` (default `MQTT_RETAIN`) and `--connection <name>`. It waits for the broker's
acknowledgement and exits with status 1 if the publish fails.

## Subscribing

### With the command and listeners

Run a subscriber, for example under your process manager:

```shell
laravel mqtt:subscribe "sensors/+/temperature" '$share/workers/orders/#' --qos 1
```

It prints each message and dispatches `MqttMessageReceived`, so you handle messages with listeners.
Every listener receives every message, so check the topic:

```rust
use laravel::event::{Event, listener};
use laravel_mqtt::MqttMessageReceived;

#[listener]
pub async fn record_temperature(event: Event<MqttMessageReceived>) -> laravel::Result<()> {
    if !event.topic.starts_with("sensors/") {
        return Ok(());
    }

    // `tracing` is the framework's logger: `cargo add tracing`.
    let Some(celsius) = event.text().and_then(|text| text.parse::<f64>().ok()) else {
        // Log bad input instead of returning an error: see "Delivery guarantees" below.
        tracing::warn!(topic = %event.topic, "not a temperature");
        return Ok(());
    };
    tracing::info!(topic = %event.topic, celsius, "measured");

    Ok(())
}
```

Use `#[listener(queued)]` to handle messages on your queue workers (run `laravel queue:work`).

`mqtt:subscribe` takes one or more topic filters, `--qos 0|1|2` (default `MQTT_QOS`),
`--connection <name>` and `--retries <n>` (below). It prints each message's topic and payload;
a binary payload is shown as its size. If the broker can't be reached when it starts, it exits
with an error, so your process manager can restart it; once connected, it reconnects on its own.

**Delivery guarantees.** A QoS 1 or 2 message is acknowledged to the broker only after its event
has been dispatched, so if the process dies while handling it, a persistent session gets it
again. Delivery is at least once: after a crash or a dropped connection, a message can arrive
twice, so make listeners for QoS 1 and 2 safe to repeat. The connection is kept alive in the
background while a listener runs, however long it takes.

If dispatching fails (a listener returns an error, or the queue is down), the message is logged
with its topic and skipped. The framework also skips the listeners after the one that failed. So
log bad input in a listener rather than returning an error. To ride out short queue outages, pass
`--retries 3`: a failed message is then retried with backoff (1, 2, 4 seconds) before it's
skipped. Each retry runs *every* listener again, so only use it with listeners that are safe to
repeat. If the subscriber is stopped during a retry, the message stays unacknowledged.

On SIGINT or SIGTERM the subscriber finishes the current message, acknowledges it and disconnects
cleanly, so the Last Will isn't sent. Messages it received but hadn't started are left to the
broker: a persistent session gets them again.

**Throughput.** One `mqtt:subscribe` process handles messages one at a time; with fast listeners
that's a few thousand a second. If messages arrive faster than that, the broker queues them for
the subscriber and drops what doesn't fit (Mosquitto's `max_queued_messages`, 1000 by default).
Raise that limit, keep listeners fast (queue the slow work), or spread the load across several
subscribers with a shared subscription. Over MQTT 5 the subscriber holds at most 64 unacknowledged
QoS 1 and 2 messages (it tells the broker so; over MQTT 3.1.1 the broker's own limit applies). It
holds up to 10,000 QoS 0 messages or 64 MB of their payloads; QoS 0 messages beyond that are
dropped, with a warning.

### From code

```rust
let mut subscription = mqtt.subscribe(["sensors/#"]).qos(QoS::AtLeastOnce).await?;

// Handle the next 10 messages.
for _ in 0..10 {
    let message = subscription.recv().await?;
    println!("{}: {}", message.topic, message.text()?);
}

// Always disconnect when you're done: dropping a subscription is an unclean disconnect, so the
// broker would send your Last Will.
subscription.disconnect().await;
```

The connection is looked after in the background: it stays alive while you handle a message,
reconnects on its own when it drops (with backoff from 1 up to 30 seconds, starting again from 1
once a connection has stayed up for 10 seconds), and subscribes again
when the broker didn't keep the session. If the broker refuses that new subscription, `recv`
returns the error. Each message is acknowledged when you call `recv` for the next one (or
`disconnect`), so a message you were still handling when the process died is delivered again to
a persistent session.

## Notifications

Send [notifications](https://laravel.com/rust) over MQTT next to email, SMS and Slack. Add a
`#[via(MqttChannel)]` method that builds an `MqttNotification`:

```rust
use laravel::notification;
use laravel_mqtt::{MqttChannel, MqttNotification, QoS};

pub struct DoorOpened {
    pub door: String,
}

#[notification]
impl DoorOpened {
    #[via(MqttChannel)]
    fn mqtt(&self, _device: &Device) -> MqttNotification {
        MqttNotification::new(format!("{} is open", self.door)).qos(QoS::AtLeastOnce)
    }
}
```

The notifiable says which topic it receives on. Returning `None` skips the channel for it:

```rust
use laravel::notification::Receives;
use laravel_mqtt::MqttChannel;

impl Receives<MqttChannel> for Device {
    fn route(&self) -> Option<String> {
        Some(format!("devices/{}/alerts", self.id))
    }
}
```

Then send or queue it as usual:

```rust
notification::to(&device).send(DoorOpened { door: "front".into() }).await?;
notification::to(&device).queue(DoorOpened { door: "back".into() }).await?;
```

`MqttNotification` also takes `.topic(..)` to publish somewhere other than the notifiable's
topic, `.retain(..)`, `.on(..)` for a named connection, MQTT 5 `.content_type(..)`,
`.user_property(..)` and `.expires_in(..)`, and `MqttNotification::json(&value)?` for a JSON
payload (which also sets the content type to `application/json`). Unset options use the
connection's defaults. An invalid topic, QoS or connection name fails when the notification is
built, not later on a queue worker, and so do MQTT 5 properties on an [MQTT 3.1.1](#mqtt-311)
connection (where `json` leaves its content type out). A queued notification needs a running
queue worker (and, as for any queued notification, `APP_KEY` set); if its publish fails, the
queue retries it.

In tests, `app.swap(Mqtt::fake())` records what notifications publish, and the framework's
`notification::fake()` exposes the built message with `sent.message::<MqttChannel>()`.

## Configuration

| Variable | Default | |
|---|---|---|
| `MQTT_HOST` | `127.0.0.1` | |
| `MQTT_PORT` | `1883`, or `8883` with TLS | |
| `MQTT_PROTOCOL` | `5` | `5` or `3.1.1` ([MQTT 3.1.1](#mqtt-311)) |
| `MQTT_MAX_INFLIGHT` | `20` | MQTT 3.1.1: publishes awaiting acknowledgement at once, 1 to 100; at most the broker's limit |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | | |
| `MQTT_CLIENT_ID` | random | For subscribers; publishes always use a random id |
| `MQTT_TIMEOUT` | `10` | Seconds to wait for the broker, e.g. `0.5`. Must be more than 0 |
| `MQTT_KEEPALIVE` | `60` | Seconds; 5 to 65535 |
| `MQTT_QOS` | `0` | Default QoS: `0`, `1` or `2` |
| `MQTT_RETAIN` | `false` | Default retain flag |
| `MQTT_CLEAN_SESSION` | `true` | `false` keeps a subscriber's session; needs `MQTT_CLIENT_ID` |
| `MQTT_SESSION_EXPIRY` | `3600` | Seconds the broker keeps a persistent session |
| `MQTT_TLS` | `false` | Use TLS with the system's trust store |
| `MQTT_CERT_FILE` | | PEM CA file; turns TLS on |
| `MQTT_LOCAL_CERT`, `MQTT_LOCAL_PK` | | PEM client certificate and key for mutual TLS |
| `MQTT_LAST_WILL_TOPIC` | | Turns the Last Will on for subscribers |
| `MQTT_LAST_WILL_MESSAGE`, `MQTT_LAST_WILL_QOS`, `MQTT_LAST_WILL_RETAIN` | `""`, `0`, `false` | |
| `MQTT_CONNECTION` | `default` | The connection used when none is named |

### Persistent sessions

To receive the messages published while a subscriber was offline, give it a fixed client id,
turn off the clean session, and subscribe at QoS 1 or 2:

```ini
MQTT_CLIENT_ID=orders-worker-1
MQTT_CLEAN_SESSION=false
```

Each subscriber process needs its own client id: the broker disconnects a client when another one
connects with the same id. To spread messages across several workers, use a shared subscription
(`$share/<group>/<filter>`) instead. (With Mosquitto, a shared subscription keeps sending an
offline persistent member its share, held until it comes back.)

A persistent session remembers its subscriptions: if you change the filters, the old ones still
deliver until the session expires (`MQTT_SESSION_EXPIRY`). Use a new client id when you change
what a persistent subscriber listens to.

> **Mosquitto:** with `per_listener_settings true` (even with a single anonymous listener),
> Mosquitto 2.0.18 resumes the session but doesn't queue messages for the offline client, so
> nothing arrives on reconnect. This happens with Mosquitto's own `mosquitto_sub` too. Persistent
> sessions work without that setting.

### More than one broker

Add connections in code and select them with `.on(..)` or `--connection`:

```rust
use std::time::Duration;
use laravel_mqtt::{ConnectionConfig, LastWill, MqttConfig, QoS};

Application::configure().with_config(|config, _| {
    let mut factory = ConnectionConfig::new("factory.internal");
    factory.port = 8883;
    factory.tls = true;
    factory.ca_file = Some("certs/factory-ca.pem".into());
    factory.client_cert = Some("certs/client.pem".into());
    factory.client_key = Some("certs/client.key".into());
    factory.username = Some("line-1".into());
    factory.password = Some(std::env::var("FACTORY_MQTT_PASSWORD").unwrap_or_default());
    factory.qos = QoS::AtLeastOnce;
    factory.keep_alive = Duration::from_secs(30);
    factory.last_will = Some(LastWill::new("line/1/status", "offline"));

    config.section_mut::<MqttConfig>().connections.insert("factory".into(), factory);
})
```

Every field of `ConnectionConfig` matches one of the variables above; see its
[API docs](https://docs.rs/laravel-mqtt-rs/latest/laravel_mqtt/struct.ConnectionConfig.html).
Connections added in code are checked at boot like the default one.

```rust
mqtt.publish("line/1/state", "running").on("factory").await?;
```

### MQTT 3.1.1

For a broker or device that doesn't speak MQTT 5, set the connection's protocol:

```ini
MQTT_PROTOCOL=3.1.1
# Keep at or below the broker's in-flight limit (Mosquitto: max_inflight_messages, 20).
MQTT_MAX_INFLIGHT=20
```

Or, for a connection added in code, `connection.protocol = Protocol::V311`. Publishing, queued
publishing, subscribing, `mqtt:subscribe`, notifications, Last Will, persistent sessions, TLS and
the fake all work over it, and MQTT 3.1.1 and MQTT 5 clients on the same broker exchange
messages as usual. What MQTT 3.1.1 can't do:

- **Message properties.** User properties, a content type, a response topic, correlation data and
  a message expiry need MQTT 5. A publish or notification that sets any of them on an MQTT 3.1.1
  connection fails with an error, instead of quietly losing them. The one exception is a
  notification's content type of `application/json` (which `MqttNotification::json` sets on its
  own): it's left out. Received messages have no properties.
- **Reason codes.** A broker can't refuse a publish in MQTT 3.1.1, so a QoS 1 or 2 publish that
  returns `Ok` means the broker received it, not that it accepted it. Mosquitto, for one,
  acknowledges a publish its ACL denies, or one over its in-flight limit, and then drops it. So
  the publisher keeps at most `MQTT_MAX_INFLIGHT` publishes (default 20) awaiting their
  acknowledgement; set it to your broker's limit. A refused subscription is reported without a
  reason (`Failure`).
- **Limits the broker announces.** An MQTT 3.1.1 broker can't announce a maximum packet size, so
  an oversized message isn't refused up front: the broker drops the connection, which fails (or,
  at QoS 0, loses) the other publishes in flight on it too, and a queued one is retried. Nor can
  the subscriber tell the broker how many messages to send ahead: the broker's own in-flight
  limit is what keeps a slow subscriber's memory in check (Mosquitto's default of 20 does), so
  don't turn it off. And `MQTT_SESSION_EXPIRY` doesn't apply: the broker decides how long a
  persistent session lasts.

### Limitations

- Mutual TLS needs a CA file (`MQTT_CERT_FILE`); a client certificate can't be combined with the
  system's trust store yet. For AWS IoT, download Amazon's root CA and point `MQTT_CERT_FILE` at it.
- The publishing connection uses a random client id, so brokers that only accept specific client
  ids can be used for subscribing but not yet for publishing.

## Testing

Swap in the fake:

```rust
use laravel::testing::prelude::*;
use laravel_mqtt::{Message, Mqtt, QoS};

#[laravel::test]
async fn the_light_goes_on(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    app.post("/lights/hall").await.assert_ok();

    mqtt.assert_published_payload("lights/hall", "on");
    mqtt.assert_published_where("lights/hall", |message| message.qos == QoS::AtLeastOnce);
    mqtt.assert_not_published("lights/kitchen");
}
```

Available assertions: `assert_published`, `assert_published_payload`, `assert_published_where`,
`assert_published_on` (a named connection), `assert_not_published`, `assert_published_count`,
`assert_nothing_published`, `assert_queued`, `assert_queued_where`, `assert_nothing_queued` and
`assert_subscribed`. A failing assertion lists what was published, queued or subscribed to
instead.

When your code runs inside the application (a request, command or job), the fake uses your MQTT
configuration: connection defaults such as `MQTT_QOS` and `MQTT_RETAIN` apply, and an unknown
connection name fails, exactly as in production.

To test code that subscribes, feed the fake messages with `mqtt.deliver(Message::new(topic, payload))`.
Fake subscriptions receive the delivered messages that match their filters.

## Logging

Logs go through the framework's logger (`tracing`). `rumqttc` also logs, for example a warning
for each message the broker rejects, which the crate already reports as an error. To hide its
warnings, filter the `rumqttc` target in your logging configuration (for example
`RUST_LOG=info,rumqttc=error`).

## Compared with `laravel-mqtt`

[`laravel-mqtt`](https://crates.io/crates/laravel-mqtt) is another crate for Laravel for Rust,
speaking MQTT 3.1.1. This one speaks MQTT 5 as well as 3.1.1, and adds MQTT 5 properties and
reason codes, Last Will, mutual TLS, framework events for received messages, queued publishing,
subscribing from code, an `mqtt:publish` command and a fuller fake.

## Contributing

Issues and pull requests are welcome on [GitHub](https://github.com/salmanzafar949/laravel-mqtt-rs).
See [CONTRIBUTING.md](https://github.com/salmanzafar949/laravel-mqtt-rs/blob/main/CONTRIBUTING.md)
for running the tests (including against a real broker) and how releases work.

## License

MIT
