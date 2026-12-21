# Changelog

All notable changes to `laravel-mqtt-rs` are documented here. This project follows
[Semantic Versioning](https://semver.org/); before 1.0, minor versions may break the API.

## [0.1.0] - Unreleased

First release, for Laravel for Rust 0.4.

### Added
- `MqttServiceProvider`, configured from `MQTT_*` environment variables, with named connections
  added in code and checks at boot.
- `Mqtt` service: publish with QoS 0–2, acknowledgement checks with MQTT 5 reason codes, message
  expiry, user properties, content type, response topic and correlation data.
- Queued publishing via `.queue()` and the `PublishMqttMessage` job.
- Subscribing from code, with reconnect and resubscribe; wildcards and shared subscriptions.
- `MqttMessageReceived` event, dispatched by `mqtt:subscribe`.
- `mqtt:publish` and `mqtt:subscribe` commands.
- Last Will, persistent sessions, TLS with a private CA and mutual TLS.
- `Mqtt::fake()` with assertions and `deliver` for fake subscriptions.
