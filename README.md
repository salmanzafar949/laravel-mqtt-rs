# laravel-mqtt-rs

[![Crates.io](https://img.shields.io/crates/v/laravel-mqtt-rs.svg)](https://crates.io/crates/laravel-mqtt-rs)
[![Downloads](https://img.shields.io/crates/d/laravel-mqtt-rs.svg)](https://crates.io/crates/laravel-mqtt-rs)
[![Docs.rs](https://img.shields.io/docsrs/laravel-mqtt-rs)](https://docs.rs/laravel-mqtt-rs)
[![CI](https://github.com/salmanzafar949/laravel-mqtt-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/salmanzafar949/laravel-mqtt-rs/actions/workflows/ci.yml)
[![MSRV](https://img.shields.io/crates/msrv/laravel-mqtt-rs.svg)](https://github.com/salmanzafar949/laravel-mqtt-rs/blob/main/Cargo.toml)
[![Laravel for Rust](https://img.shields.io/badge/Laravel%20for%20Rust-0.4-f9322c.svg)](https://laravel.com/rust)
[![MQTT 5](https://img.shields.io/badge/MQTT-5-660066.svg)](https://mqtt.org)
[![License: MIT](https://img.shields.io/crates/l/laravel-mqtt-rs.svg)](LICENSE)

MQTT 5 for [Laravel for Rust](https://laravel.com/rust): publish and subscribe, handle received
messages as framework events, queue publishes, and test with a fake.

From the author of [`salmanzafar/laravel-mqtt`](https://github.com/salmanzafar949/MQTT-Laravel)
for Laravel (PHP). Built on [`rumqttc`](https://github.com/bytebeamio/rumqtt)'s MQTT 5 client.

> **Beta.** Laravel for Rust is in beta and so is this crate. Expect breaking changes before 1.0.

## Features

- **Publish** with QoS 0, 1 or 2. The call resolves once the broker has acknowledged the message,
  and fails with the broker's reason code if it rejects it.
- **MQTT 5 properties**: message expiry, user properties, content type, response topic and
  correlation data.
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
- **`mqtt:publish`** and **`mqtt:subscribe`** commands.
- **A fake** with assertions on publishes, queued publishes and subscriptions, which can also feed
  messages to subscribers.
- **Checked at boot**: an invalid QoS, a client certificate without its key, or a persistent
  session without a client id stops the application before it starts.

## Installation

```shell
cargo add laravel-mqtt-rs
```

Register the provider in `src/app.rs`:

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
    .expires_in(Duration::from_secs(300))
    .await?;
```

Every publish uses its own short connection: a clean session, a random client id, and no Last
Will. It fails if the broker doesn't acknowledge the message within `MQTT_TIMEOUT` seconds.

### Queued publishing

To keep a request from waiting on the broker, queue the publish instead of awaiting it:

```rust
mqtt.publish("orders/created", payload).qos(QoS::AtLeastOnce).queue().await?;
```

A queue worker runs it as a `PublishMqttMessage` job. If the publish fails, the job fails and is
retried. Binary payloads are supported.

## Subscribing

### With the command and listeners

Run a subscriber, for example under your process manager:

```shell
laravel mqtt:subscribe "sensors/+/temperature" '$share/workers/orders/#' --qos 1
```

It prints each message and dispatches `MqttMessageReceived`, so you handle messages with listeners:

```rust
use laravel::event::{Event, listener};
use laravel_mqtt::MqttMessageReceived;

#[listener]
pub async fn record_temperature(event: Event<MqttMessageReceived>) -> laravel::Result<()> {
    let celsius: f64 = event.text().unwrap_or_default().parse()?;
    tracing::info!(topic = %event.topic, celsius, "measured");

    Ok(())
}
```

Use `#[listener(queued)]` to handle messages on your queue workers. On SIGINT or SIGTERM the
subscriber finishes the current message and disconnects cleanly, so the Last Will isn't sent.

### From code

```rust
let mut subscription = mqtt.subscribe(["sensors/#"]).qos(QoS::AtLeastOnce).await?;

loop {
    let message = subscription.recv().await?;
    println!("{}: {}", message.topic, message.text()?);
}
```

`recv` reconnects on its own when the connection drops, with backoff up to 30 seconds, and
subscribes again when the broker didn't keep the session.

## Configuration

| Variable | Default | |
|---|---|---|
| `MQTT_HOST` | `127.0.0.1` | |
| `MQTT_PORT` | `1883`, or `8883` with TLS | |
| `MQTT_USERNAME`, `MQTT_PASSWORD` | | |
| `MQTT_CLIENT_ID` | random | For subscribers; publishes always use a random id |
| `MQTT_TIMEOUT` | `10` | Seconds to wait for the broker. Fractions work |
| `MQTT_KEEPALIVE` | `60` | Seconds |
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
(`$share/<group>/<filter>`) instead.

> **Mosquitto:** with `per_listener_settings true`, Mosquitto 2.0.18 resumes the session but
> doesn't queue messages for offline clients, so nothing arrives on reconnect. Persistent sessions
> work with the default settings.

### More than one broker

Add connections in code and select them with `.on(..)` or `--connection`:

```rust
use laravel_mqtt::{ConnectionConfig, MqttConfig};

Application::configure().with_config(|config, _| {
    let mut factory = ConnectionConfig::new("factory.internal");
    factory.port = 8883;
    factory.tls = true;

    config.section_mut::<MqttConfig>().connections.insert("factory".into(), factory);
})
```

```rust
mqtt.publish("line/1/state", "running").on("factory").await?;
```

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
`assert_not_published`, `assert_published_count`, `assert_nothing_published`, `assert_queued`,
`assert_queued_where`, `assert_nothing_queued` and `assert_subscribed`. A failing payload
assertion lists what was published to that topic.

To test code that subscribes, feed the fake messages with `mqtt.deliver(Message::new(topic, payload))`.
Fake subscriptions receive the delivered messages that match their filters.

## Compared with `laravel-mqtt`

[`laravel-mqtt`](https://crates.io/crates/laravel-mqtt) is another crate for Laravel for Rust,
speaking MQTT 3.1.1. This one adds MQTT 5 properties and reason codes, Last Will, mutual TLS,
framework events for received messages, queued publishing, subscribing from code, an
`mqtt:publish` command and a fuller fake.

## Development

```shell
cargo test                      # unit and package tests, no broker needed
MQTT_E2E=1 cargo test           # also runs tests/broker.rs against Mosquitto on 127.0.0.1:1883
```

See `tests/broker.rs` for the optional auth and TLS broker variables.

## Releasing

Releases are published from CI. Bump `version` in `Cargo.toml` (and update `CHANGELOG.md`), then
merge to `main`. Once every check passes, the `release` job publishes that version to crates.io and
creates the matching `vX.Y.Z` tag and GitHub release. A version that's already on crates.io is
skipped.

It needs a crates.io API token (scopes `publish-new` and `publish-update`) saved as the
`CARGO_REGISTRY_TOKEN` repository secret.

## License

MIT
