# Changelog

All notable changes to `laravel-mqtt-rs` are documented here. This project follows
[Semantic Versioning](https://semver.org/); before 1.0, minor versions may break the API.

## [0.6.0] - 2026-12-21

### Added
- **MQTT 3.1.1**, per connection: `MQTT_PROTOCOL=3.1.1`, or `protocol = Protocol::V311` for a
  connection added in code (`5` stays the default). Publishing, queued publishing, subscribing,
  `mqtt:subscribe`, notifications, Last Will, persistent sessions, TLS and the fake all work over
  it. MQTT 5 message properties aren't available: a publish or notification that sets one on an
  MQTT 3.1.1 connection fails with an error instead of losing it (`MqttNotification::json` just
  leaves its content type out). The real-broker tests run over both protocols.
- `MQTT_MAX_INFLIGHT` (`max_inflight`, default 20): how many QoS 1 and 2 publishes an MQTT 3.1.1
  connection has awaiting acknowledgement at once. An MQTT 3.1.1 broker can't announce its limit,
  and Mosquitto drops what's over it (20 by default) while still acknowledging it.
- When the first connection to a broker is closed straight after the MQTT 5 CONNECT, the error
  suggests `MQTT_PROTOCOL=3.1.1`.

## [0.5.0] - 2026-12-21

Fixes from two more independent QA passes: an in-depth one on subscribing, and an end-user one
on the published 0.4.2. 0.5.0 rather than 0.4.3 because some configurations that were accepted
now stop the boot, and some error messages are worded differently.

### Fixed
- **A persistent QoS 2 subscriber couldn't reconnect after any stop** (a clean disconnect,
  SIGTERM or a crash): the broker resent a pending PUBREL, rumqttc rejected it as unsolicited,
  and every later attempt failed. Pending releases are now completed.
- **A subscriber whose listener took longer than 1.5 × the keep-alive lost its connection**
  (and the broker sent its Last Will and redelivered the message, again and again). The
  connection is now kept alive in the background while messages are handled.
- **A clean disconnect under load wasn't clean**: the socket was closed with data still unread,
  so the broker dropped the last acknowledgements and the DISCONNECT, sent the Last Will, and
  redelivered messages that had been handled. The subscriber now waits for the broker to close.
- **A rejected re-subscription after a reconnect was silent**, leaving the subscriber waiting
  forever. `recv` now returns the error, and `mqtt:subscribe` exits.
- A message's acknowledgement goes out as soon as `recv` is called for the next one (it could
  wait behind buffered messages), and messages buffered from a dropped connection are no longer
  handed out again ahead of the broker's redelivery. Far fewer messages come twice after a
  dropped connection or a crash, though delivery remains at least once.
- The reconnect backoff starts again from 1 second once a connection has stayed up, and is no
  longer skipped when `recv` is cancelled.
- The "same client id" warning no longer fires when the broker disconnects for another reason
  (it still does when the network drops within 5 seconds of connecting with a fixed client id).
- SIGINT or SIGTERM while `mqtt:subscribe` is still connecting stops it at once, and once a
  shutdown arrives no further waiting message is started.
- A subscription larger than the broker's maximum packet size, a SUBACK that answers only some
  of the filters, and topics or filters with control characters are reported clearly instead of
  dropping the connection. Topics and filters in error messages are shortened, with control
  characters escaped.
- A `ConnectionConfig` made in code is checked when it's used, like the configured ones: a
  persistent session without a client id no longer silently uses a clean session.
- A queued publish the broker rejects, or that's larger than it accepts, fails at once instead
  of being retried 5 times.
- A notification for an unknown connection fails when it's sent or queued, not on the worker.

### Changed
- A queued publish's message expiry counts from when it was queued: the worker publishes it
  with the time that's left, or drops it once it has run out. `PublishMqttMessage` has a new
  `queued_at` field (jobs queued by older versions keep their full expiry).
- Port 0, an empty host and a keep-alive over 65,535 seconds stop the boot. Validation errors
  name both the `ConnectionConfig` field and the environment variable.
- Subscribers tell the broker to send at most 64 unacknowledged messages at once, and hold up to
  10,000 QoS 0 messages (64 MB of payload) for a slow handler; more are dropped, with one warning
  until the backlog halves.
- `mqtt:subscribe` prints binary payloads as their size. Reconnects are logged at `info`.
- Fake assertions show the expected payload, and the subscriptions made.
- Error messages for connections are worded consistently.
- The docs.rs front page has a quick start, and `PublishMqttMessage`'s fields are documented.
- README: the import name, what's missing without the provider, the `mqtt:publish` and
  `mqtt:subscribe` options,
  response topic and correlation data, queue workers and `APP_KEY`, connections in code,
  logging, persistent sessions keeping their old subscriptions, and at-least-once delivery.

## [0.4.2] - 2026-12-21

More fixes to the shared publishing connection, from a second QA pass on 0.4.1. Upgrade from
0.3.0, 0.4.0 or 0.4.1.

### Fixed
- **A publish could get another message's result** (`Ok` for a rejected message, or an error
  for a delivered one) once a caller gave up, or timed out, while the send queue was full. A
  publish is now registered and queued in one step that can't be interrupted.
- **Rejected QoS 2 publishes could still jam a connection** when as many arrived at once as the
  broker allows in flight, holding up other publishes until they timed out and leaving the
  connection open. A connection that can no longer send is now closed at once, and the
  publishes it hadn't sent are retried on a new one until their timeout.
- **A dropped connection caused a burst of reconnects** (up to one per waiting publish). They
  now share one new connection.
- **A dead connection the network hadn't noticed** failed every QoS 1 and 2 publish until the
  keepalive caught it (up to 2 minutes). A publish that times out while the broker is silent
  now retires the connection, and a retired connection that doesn't settle within the timeout
  is closed, so none linger after the client is dropped.
- With brokers that acknowledge out of order, a rejected publish could stall the connection for
  minutes. It's now closed and the publishes it hadn't sent are retried.

### Changed
- Publishes that hadn't been sent when their connection closed are retried on a new one, until
  their timeout, instead of failing with "wasn't sent".
- Clearer errors: a lost connection and a broker DISCONNECT (with its reason) are described as
  such, and a timed-out publish says whether it may still be delivered.

## [0.4.1] - 2026-12-21

Fixes to the shared publishing connection added in 0.3.0, found by an independent QA pass.
Upgrade from 0.3.0 or 0.4.0.

### Fixed
- **Wrong results after a dropped connection.** When the connection dropped with publishes in
  flight, rumqttc reconnected and silently discarded them, and later publishes could be reported
  as sent when they weren't (or the other way round). A connection is now never reconnected in
  place: when it drops, every publish waiting on it fails at once, saying whether the message was
  sent, and the next publish opens a new connection.
- **A broker that rejected QoS 2 publishes could block the connection for good.** rumqttc doesn't
  free its slot when a broker rejects a QoS 2 publish at PUBREC; after about 20 rejections (with
  Mosquitto's defaults) nothing else could be sent. The connection is now replaced before it
  fills up.
- **Publishes could wait well past the timeout** when many were queued (one test waited 120 s
  with a 1 s timeout). The timeout now covers connecting, queueing and the acknowledgement.
- **A broker DISCONNECT** now fails the waiting publishes straight away instead of after the
  timeout.
- **A QoS 1 or 2 message just over the broker's size limit** passed the size check (its 2-byte
  packet id wasn't counted), then was never sent and timed out. It's now refused up front.
- **Mixing QoS 0 with QoS 1 or 2 publishes was up to 14× slower** than either alone, because
  Nagle's algorithm held small packets back. TCP_NODELAY is now set on every connection.

## [0.4.0] - 2026-12-21

### Added
- **Notification channel:** `MqttChannel` and `MqttNotification` send framework notifications as
  MQTT messages. Add a `#[via(MqttChannel)]` method to a notification and implement
  `Receives<MqttChannel>` on the notifiable to give its topic. Works with sent and queued
  notifications; messages can set their own topic, QoS, retain flag, connection and MQTT 5
  properties, and an invalid topic or QoS fails when the notification is built.

## [0.3.0] - 2026-12-21

### Changed
- **Publishes share one connection per broker** instead of connecting for every message. It's
  opened on the first publish and kept open, and publishes are pipelined on it: many can be in
  flight at once, and each call waits only for its own acknowledgement. 300 sequential QoS 1
  publishes over TLS took 13.9 s with 0.2.0 and 74 ms now; locally without TLS, 1,000 concurrent
  publishes went from 108 ms to 65 ms.
- If the connection drops, the next publish reconnects. If the broker is down, a publish fails
  straight away with the connection error instead of waiting out the timeout.
- A message larger than the broker's maximum packet size is refused before it's sent.

## [0.2.0] - 2026-12-21

Fixes from two independent end-user QA passes. 0.2.0 rather than 0.1.1 because when messages
are acknowledged, and what the fake accepts, have changed.

### Fixed
- **Memory:** each publish connection allocated an in-flight table for 65,535 messages (~13 MB),
  so many concurrent publishes could exhaust memory. Connections now allocate a few KB.
- **Queued publishes are retried:** `PublishMqttMessage` makes up to 5 attempts (backoff 5 s,
  30 s, 2 min) before failing. It used to be attempted once, though the README said otherwise.
- **`MQTT_KEEPALIVE` below 5** panicked on every connection; it's now rejected at boot.
  `MQTT_TIMEOUT` of 0 or less is rejected at boot instead of silently becoming 10 seconds.
- **Messages are acknowledged after they're handled:** a subscriber acknowledges a QoS 1/2
  message only when it asks for the next one (or disconnects), so a message being handled when
  the process dies is redelivered to a persistent session.
- **Timeouts are exact:** a failed publish no longer waits an extra second to disconnect, a
  subscribe timeout is no longer rounded down to whole seconds, and an unreachable broker is
  reported as "didn't respond" (for publishes and subscribes) rather than "didn't acknowledge".
- **The fake behaves like the real client** inside the application: it applies the connection's
  default QoS and retain, and rejects unknown connection names.

### Added
- `assert_published_on(connection, topic)` on the fake. A failed `assert_published` lists the
  topics that were published.
- `mqtt:subscribe --retries N`: retry a message whose event dispatch fails (backoff 1, 2, 4 s, …)
  before skipping it. Off by default, because a retry runs every listener again. A message is
  left unacknowledged if the subscriber stops during a retry.
- A warning when another client keeps taking over a subscriber's client id.

### Changed
- README: delivery guarantees, throughput and broker queue limits, disconnecting subscriptions
  you create in code, limitations, and corrected examples. Development and release notes moved
  to CONTRIBUTING.md.

## [0.1.0] - 2026-12-21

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
