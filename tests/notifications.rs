//! The `mqtt` notification channel, through the framework's notifications.

use laravel::foundation::ApplicationBuilder;
use laravel::notification;
use laravel::notification::Receives;
use laravel::testing::prelude::*;
use laravel_mqtt::{Mqtt, MqttChannel, MqttNotification, MqttServiceProvider, QoS};

fn configure() -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(|providers| {
            providers.add(MqttServiceProvider);
        })
}

fn create() -> Application {
    configure().create()
}

/// A notifiable: a device that receives notifications on its own topic.
#[derive(Clone, Debug, PartialEq)]
pub struct Device {
    pub id: u32,
    pub online: bool,
}

impl Receives<MqttChannel> for Device {
    fn route(&self) -> Option<String> {
        self.online.then(|| format!("devices/{}/alerts", self.id))
    }
}

pub struct Alert {
    pub text: String,
}

#[notification]
impl Alert {
    #[via(MqttChannel)]
    fn mqtt(&self, _device: &Device) -> MqttNotification {
        MqttNotification::new(self.text.clone())
            .qos(QoS::AtLeastOnce)
            .retain(true)
            .user_property("kind", "alert")
    }
}

/// A notification that picks its own topic and sends JSON.
pub struct Reading {
    pub celsius: f64,
}

#[notification]
impl Reading {
    #[via(MqttChannel)]
    fn mqtt(&self, device: &Device) -> laravel::Result<MqttNotification> {
        Ok(
            MqttNotification::json(&serde_json::json!({ "celsius": self.celsius }))?
                .topic(format!("telemetry/{}/temperature", device.id)),
        )
    }
}

/// A notification with an invalid topic, which `check` must reject.
pub struct Broken;

#[notification]
impl Broken {
    #[via(MqttChannel)]
    fn mqtt(&self, _device: &Device) -> MqttNotification {
        MqttNotification::new("x").topic("devices/#")
    }
}

#[laravel::test(app = create)]
async fn a_notification_is_published_to_the_notifiables_topic(
    app: Application,
) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    notification::to(&Device {
        id: 7,
        online: true,
    })
    .send(Alert {
        text: "door open".into(),
    })
    .await?;

    mqtt.assert_published_where("devices/7/alerts", |message| {
        message.text().ok() == Some("door open")
            && message.qos == QoS::AtLeastOnce
            && message.retain
            && message.user_property("kind") == Some("alert")
    });

    Ok(())
}

#[laravel::test(app = create)]
async fn a_message_can_choose_its_own_topic_and_send_json(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    notification::to(&Device {
        id: 3,
        online: true,
    })
    .send(Reading { celsius: 21.5 })
    .await?;

    mqtt.assert_published_where("telemetry/3/temperature", |message| {
        message.content_type.as_deref() == Some("application/json")
            && message.json::<serde_json::Value>().ok()
                == Some(serde_json::json!({ "celsius": 21.5 }))
    });
    mqtt.assert_not_published("devices/3/alerts");

    Ok(())
}

#[laravel::test(app = create)]
async fn a_notifiable_without_a_topic_is_skipped(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    notification::to(&Device {
        id: 9,
        online: false,
    })
    .send(Alert { text: "x".into() })
    .await?;

    mqtt.assert_nothing_published();

    Ok(())
}

/// A notification sent on a connection that isn't configured, which `check` must reject.
pub struct OnUnknownConnection;

#[notification]
impl OnUnknownConnection {
    #[via(MqttChannel)]
    fn mqtt(&self, _device: &Device) -> MqttNotification {
        MqttNotification::new("x").on("typo")
    }
}

#[laravel::test(app = create_with_sync_queue)]
async fn an_unknown_connection_fails_when_the_notification_is_sent_or_queued(app: Application) {
    let mqtt = app.swap(Mqtt::fake());
    let device = Device {
        id: 12,
        online: true,
    };

    let sent = notification::to(&device).send(OnUnknownConnection).await;
    let error = sent.expect_err("an unknown connection must be rejected");
    assert!(error.to_string().contains("typo"), "{error}");

    let queued = notification::to(&device).queue(OnUnknownConnection).await;
    assert!(
        queued.is_err(),
        "an unknown connection must be rejected when queued"
    );

    mqtt.assert_nothing_published();
}

#[laravel::test(app = create)]
async fn an_invalid_message_fails_before_anything_is_sent(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    let result = notification::to(&Device {
        id: 1,
        online: true,
    })
    .send(Broken)
    .await;

    assert!(result.is_err(), "a wildcard topic must be rejected");
    mqtt.assert_nothing_published();
}

#[laravel::test(app = create)]
async fn the_notification_fake_exposes_the_built_mqtt_message(
    _app: Application,
) -> laravel::Result<()> {
    let notifications = notification::fake();
    let device = Device {
        id: 5,
        online: true,
    };

    notification::to(&device)
        .send(Alert {
            text: "smoke".into(),
        })
        .await?;

    notifications.assert_sent_to_where::<Alert>(&device, |sent| {
        sent.message::<MqttChannel>()
            .is_some_and(|message| message.text() == Some("smoke") && message.qos == Some(1))
    });

    Ok(())
}

fn create_with_sync_queue() -> Application {
    // The sync driver runs a queued job right away, through the same serialized payload a
    // worker would read.
    configure()
        .with_envs([("QUEUE_CONNECTION", "sync")])
        .create()
}

#[laravel::test(app = create_with_sync_queue)]
async fn a_queued_notification_is_published_by_the_worker(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    notification::to(&Device {
        id: 11,
        online: true,
    })
    .queue(Alert {
        text: "queued".into(),
    })
    .await?;

    mqtt.assert_published_payload("devices/11/alerts", "queued");

    Ok(())
}

fn create_for_broker() -> Application {
    let port = std::env::var("MQTT_E2E_PORT").unwrap_or_else(|_| "1883".into());
    configure().with_envs([("MQTT_PORT", port)]).create()
}

#[laravel::test(app = create_for_broker)]
async fn a_notification_reaches_a_real_broker(app: Application) -> laravel::Result<()> {
    if std::env::var("MQTT_E2E").as_deref() != Ok("1") {
        return Ok(());
    }

    let mqtt = app.resolve::<Mqtt>().await;
    let id = std::process::id();
    let mut subscription = mqtt
        .subscribe([format!("devices/{id}/alerts")])
        .qos(QoS::AtLeastOnce)
        .await?;

    notification::to(&Device { id, online: true })
        .send(Alert {
            text: "over the wire".into(),
        })
        .await?;

    let message = tokio::time::timeout(std::time::Duration::from_secs(5), subscription.recv())
        .await
        .expect("timed out waiting for the notification")?;
    assert_eq!(message.text()?, "over the wire");
    assert_eq!(message.user_property("kind"), Some("alert"));
    subscription.disconnect().await;

    Ok(())
}

fn create_mqtt311() -> Application {
    configure().with_envs([("MQTT_PROTOCOL", "3.1.1")]).create()
}

#[laravel::test(app = create_mqtt311)]
async fn json_notifications_work_over_mqtt_3_1_1(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    notification::to(&Device {
        id: 31,
        online: true,
    })
    .send(Reading { celsius: 20.5 })
    .await?;

    // MQTT 3.1.1 can't carry the content type `json` sets, so it's left out.
    mqtt.assert_published_where("telemetry/31/temperature", |message| {
        message.content_type.is_none() && message.text().ok() == Some(r#"{"celsius":20.5}"#)
    });

    Ok(())
}

#[laravel::test(app = create_mqtt311)]
async fn mqtt_5_properties_on_an_mqtt_3_1_1_notification_are_refused(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    // `Alert` sets a user property.
    let error = notification::to(&Device {
        id: 32,
        online: true,
    })
    .send(Alert { text: "x".into() })
    .await
    .expect_err("MQTT 3.1.1 can't carry user properties")
    .to_string();

    assert!(
        error.contains("user properties, which need MQTT 5"),
        "{error}"
    );
    mqtt.assert_nothing_published();
}
