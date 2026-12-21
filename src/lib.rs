//! MQTT 5 for [Laravel for Rust](https://laravel.com/rust).
//!
//! Publish with QoS 0–2 and MQTT 5 properties, subscribe from code or with `mqtt:subscribe`,
//! handle received messages as framework events, queue publishes, and test with a fake.
//!
//! See the README for setup and examples.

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

pub use crate::config::{ConnectionConfig, LastWill, MqttConfig, QoS};
pub use crate::console::{publish as publish_command, subscribe as subscribe_command};
pub use crate::events::MqttMessageReceived;
pub use crate::job::PublishMqttMessage;
pub use crate::message::Message;
pub use crate::mqtt::{Mqtt, PendingPublish, PendingSubscribe, Subscription};
pub use crate::notification::{MqttChannel, MqttNotification};
pub use crate::provider::MqttServiceProvider;
