//! MQTT 5 (and 3.1.1) for [Laravel for Rust](https://laravel.com/rust): publish and subscribe,
//! handle received messages as framework events, queue publishes, send notifications, and test
//! with a fake. Built on [`rumqttc`](https://docs.rs/rumqttc).
//!
//! The crate is named `laravel-mqtt-rs` and imported as `laravel_mqtt`. Register
//! [`MqttServiceProvider`], set `MQTT_HOST`, and inject [`Mqtt`]:
//!
//! ```ignore
//! use laravel::container::Inject;
//! use laravel_mqtt::{Mqtt, QoS};
//!
//! pub async fn switch_on(mqtt: Inject<Mqtt>) -> laravel::Result<&'static str> {
//!     mqtt.publish("lights/hall", "on").qos(QoS::AtLeastOnce).await?;
//!
//!     Ok("On")
//! }
//! ```
//!
//! - **Publishing:** [`Mqtt::publish`] returns a [`PendingPublish`]; await it to send, or call
//!   [`PendingPublish::queue`] to send from a queue worker ([`PublishMqttMessage`]).
//! - **Subscribing:** [`Mqtt::subscribe`] returns a [`PendingSubscribe`] that resolves to a
//!   [`Subscription`]; or run `mqtt:subscribe`, which dispatches [`MqttMessageReceived`] to your
//!   listeners.
//! - **Notifications:** [`MqttChannel`] sends a notification's [`MqttNotification`].
//! - **Configuration:** [`MqttConfig`] holds the named [`ConnectionConfig`]s, read from the
//!   `MQTT_*` environment variables or set in code. Each speaks MQTT 5 or 3.1.1 ([`Protocol`]).
//! - **Testing:** [`Mqtt::fake`] records publishes and subscriptions and has assertions.
//!
//! The [README](https://github.com/salmanzafar949/laravel-mqtt-rs#readme) covers setup,
//! delivery guarantees, every configuration variable and more examples.

mod config;
mod connection;
mod console;
mod events;
mod job;
mod message;
mod mqtt;
mod notification;
mod provider;
mod publisher;
mod topic;
mod wire;

pub use crate::config::{ConnectionConfig, LastWill, MqttConfig, Protocol, QoS};
pub use crate::console::{publish as publish_command, subscribe as subscribe_command};
pub use crate::events::MqttMessageReceived;
pub use crate::job::PublishMqttMessage;
pub use crate::message::Message;
pub use crate::mqtt::{Mqtt, PendingPublish, PendingSubscribe, Subscription};
pub use crate::notification::{MqttChannel, MqttNotification};
pub use crate::provider::MqttServiceProvider;
