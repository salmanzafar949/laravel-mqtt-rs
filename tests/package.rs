//! The package as an application sees it: provider, config, fake, commands, boot checks.
//! No broker needed.

use std::time::Duration;

use laravel::foundation::ApplicationBuilder;
use laravel::queue;
use laravel::testing::prelude::*;
use laravel_mqtt::{
    ConnectionConfig, Message, Mqtt, MqttConfig, MqttServiceProvider, Protocol, PublishMqttMessage,
    QoS,
};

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

#[laravel::test(app = create)]
async fn the_default_connection_comes_from_the_environment(
    app: Application,
) -> laravel::Result<()> {
    let mqtt = app.resolve::<Mqtt>().await;
    assert!(format!("{mqtt:?}").contains("127.0.0.1"));

    Ok(())
}

#[laravel::test]
async fn env_variables_configure_the_connection() -> laravel::Result<()> {
    let app = configure()
        .with_envs([
            ("MQTT_HOST", "broker.example.com"),
            ("MQTT_TLS", "true"),
            ("MQTT_QOS", "2"),
            ("MQTT_TIMEOUT", "0.5"),
            ("MQTT_PASSWORD", "s3cret"),
            ("MQTT_LAST_WILL_TOPIC", "devices/1/status"),
            ("MQTT_LAST_WILL_MESSAGE", "offline"),
        ])
        .create();
    app.boot().await?;

    let config = app.config().section::<MqttConfig>();
    let (name, connection) = config.connection(None)?;

    assert_eq!(name, "default");
    assert_eq!(connection.host, "broker.example.com");
    assert_eq!(connection.port, 8883, "TLS defaults to port 8883");
    assert_eq!(connection.qos, QoS::ExactlyOnce);
    assert_eq!(connection.timeout, Duration::from_millis(500));
    assert_eq!(
        connection
            .last_will
            .as_ref()
            .map(|will| will.message.as_str()),
        Some("offline")
    );
    assert!(
        !format!("{connection:?}").contains("s3cret"),
        "Debug must not print the password"
    );

    Ok(())
}

#[test]
fn an_invalid_qos_stops_the_application_from_starting() {
    let failure = std::panic::catch_unwind(|| configure().with_envs([("MQTT_QOS", "3")]).create())
        .expect_err("creating the application should fail");
    let message = failure
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();

    assert!(message.contains("MQTT_QOS"), "{message}");
}

#[laravel::test]
async fn a_persistent_session_without_a_client_id_stops_the_boot() {
    let error = configure()
        .with_envs([("MQTT_CLEAN_SESSION", "false")])
        .create()
        .boot()
        .await
        .expect_err("boot should fail");

    assert!(error.to_string().contains("MQTT_CLIENT_ID"), "{error}");
}

#[laravel::test]
async fn a_client_certificate_without_its_key_stops_the_boot() {
    let error = configure()
        .with_envs([
            ("MQTT_CERT_FILE", "/ca.pem"),
            ("MQTT_LOCAL_CERT", "/client.pem"),
        ])
        .create()
        .boot()
        .await
        .expect_err("boot should fail");

    assert!(error.to_string().contains("private key"), "{error}");
}

#[laravel::test]
async fn an_unknown_default_connection_stops_the_boot() {
    let error = configure()
        .with_envs([("MQTT_CONNECTION", "nope")])
        .create()
        .boot()
        .await
        .expect_err("boot should fail");

    assert!(error.to_string().contains("MQTT_CONNECTION"), "{error}");
}

#[laravel::test]
async fn named_connections_can_be_added_in_code() -> laravel::Result<()> {
    let app = configure()
        .with_config(|config, _| {
            config.section_mut::<MqttConfig>().connections.insert(
                "factory".to_owned(),
                ConnectionConfig::new("factory.internal"),
            );
        })
        .create();
    app.boot().await?;

    let config = app.config().section::<MqttConfig>();
    assert_eq!(
        config.connection(Some("factory"))?.1.host,
        "factory.internal"
    );
    assert!(config.connection(Some("typo")).is_err());

    Ok(())
}

#[laravel::test(app = create)]
async fn the_fake_records_publishes_with_their_properties(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    mqtt.publish("lights/hall", "on")
        .qos(QoS::AtLeastOnce)
        .retain(true)
        .content_type("text/plain")
        .user_property("source", "test")
        .expires_in(Duration::from_secs(30))
        .await?;

    mqtt.assert_published("lights/hall");
    mqtt.assert_published_payload("lights/hall", "on");
    mqtt.assert_published_where("lights/hall", |message| {
        message.qos == QoS::AtLeastOnce
            && message.retain
            && message.user_property("source") == Some("test")
            && message.expiry_seconds == Some(30)
    });
    mqtt.assert_not_published("lights/kitchen");
    mqtt.assert_published_count(1);

    Ok(())
}

#[laravel::test(app = create)]
async fn the_fake_explains_a_payload_mismatch(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());
    mqtt.publish("t", "on").await?;

    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        mqtt.assert_published_payload("t", "off")
    }))
    .expect_err("the assertion should fail");
    let message = failure
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();

    assert!(message.contains("\"on\""), "{message}");

    Ok(())
}

#[laravel::test(app = create)]
async fn invalid_topics_are_rejected_before_connecting(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    assert!(mqtt.publish("", "x").await.is_err());
    assert!(mqtt.publish("sensors/#", "x").await.is_err());
    assert!(mqtt.subscribe(["a/#/b"]).await.is_err());
    assert!(mqtt.subscribe(Vec::<String>::new()).await.is_err());
    mqtt.assert_nothing_published();
}

#[laravel::test(app = create)]
async fn the_fake_records_queued_publishes(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    mqtt.publish("orders/created", "{\"id\":1}").queue().await?;

    mqtt.assert_queued("orders/created");
    mqtt.assert_nothing_published();

    Ok(())
}

#[laravel::test(app = create)]
async fn queueing_for_real_dispatches_the_publish_job(app: Application) -> laravel::Result<()> {
    let jobs = queue::fake();
    let mqtt = app.resolve::<Mqtt>().await;

    mqtt.publish("orders/created", vec![0xff, 0x00, 0xfe])
        .qos(QoS::ExactlyOnce)
        .queue()
        .await?;

    jobs.assert_pushed_where::<PublishMqttMessage>(|job| {
        job.topic == "orders/created" && job.payload == [0xff, 0x00, 0xfe] && job.qos == 2
    });

    Ok(())
}

#[laravel::test(app = create)]
async fn fake_subscriptions_receive_matching_delivered_messages(
    app: Application,
) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());
    let mut subscription = mqtt
        .subscribe([
            "sensors/+/temp",
            "$share/workers/alerts/#",
            "sensors/+/temp",
        ])
        .await?;

    mqtt.assert_subscribed("sensors/+/temp");
    assert_eq!(
        mqtt.subscriptions(),
        vec![vec![
            "sensors/+/temp".to_owned(),
            "$share/workers/alerts/#".to_owned()
        ]]
    );

    mqtt.deliver(Message::new("other/topic", "ignored"));
    mqtt.deliver(Message::new("sensors/1/temp", "21.5"));
    mqtt.deliver(Message::new("alerts/fire", "!"));

    assert_eq!(subscription.recv().await?.text()?, "21.5");
    assert_eq!(subscription.recv().await?.topic, "alerts/fire");

    Ok(())
}

#[laravel::test(app = create)]
async fn the_publish_command_uses_the_service(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    app.command("mqtt:publish home/light on --qos 1 --retain")
        .await
        .assert_successful()
        .assert_error_output_contains("Published to `home/light`");

    mqtt.assert_published_where("home/light", |message| {
        message.qos == QoS::AtLeastOnce && message.retain
    });
}

#[laravel::test(app = create)]
async fn the_publish_command_rejects_bad_input(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    app.command("mqtt:publish a/# on").await.assert_failed();
    app.command("mqtt:publish a on --qos 5")
        .await
        .assert_failed();
    app.command("mqtt:publish a on --retain --no-retain")
        .await
        .assert_failed();

    mqtt.assert_nothing_published();
}

#[laravel::test]
async fn a_keep_alive_below_5_seconds_stops_the_boot() {
    let error = configure()
        .with_envs([("MQTT_KEEPALIVE", "2")])
        .create()
        .boot()
        .await
        .expect_err("boot should fail");

    assert!(error.to_string().contains("MQTT_KEEPALIVE"), "{error}");
}

#[laravel::test]
async fn a_zero_or_negative_timeout_stops_the_boot() {
    for value in ["0", "-1"] {
        let error = configure()
            .with_envs([("MQTT_TIMEOUT", value)])
            .create()
            .boot()
            .await
            .expect_err("boot should fail");

        assert!(error.to_string().contains("MQTT_TIMEOUT"), "{error}");
    }
}

#[laravel::test]
async fn the_fake_applies_the_connection_defaults_like_the_real_client() -> laravel::Result<()> {
    async fn switch_on(mqtt: laravel::container::Inject<Mqtt>) -> laravel::Result<&'static str> {
        mqtt.publish("lights/hall", "on").await?;
        Ok("on")
    }

    let app = configure()
        .with_envs([("MQTT_QOS", "1"), ("MQTT_RETAIN", "true")])
        .with_routing(|routing, _| {
            routing.api(|route| {
                route.post("/lights", switch_on);
            });
        })
        .create();
    let mqtt = app.swap(Mqtt::fake());

    app.post("/api/lights").await.assert_ok();

    // The connection's defaults apply, exactly as in production.
    mqtt.assert_published_where("lights/hall", |message| {
        message.qos == QoS::AtLeastOnce && message.retain
    });
    mqtt.assert_published_on("default", "lights/hall");

    // And an unknown connection fails, as it would in production.
    app.command("mqtt:publish x y --connection typo")
        .await
        .assert_failed();
    mqtt.assert_not_published("x");

    Ok(())
}

#[laravel::test(app = create)]
async fn a_missing_topic_lists_what_was_published(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());
    mqtt.publish("lights/hall", "on").await?;

    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        mqtt.assert_published("lights/kitchen")
    }))
    .expect_err("the assertion should fail");
    let message = failure
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();

    assert!(message.contains("lights/hall"), "{message}");

    Ok(())
}

#[laravel::test(app = create)]
async fn the_subscribe_command_offers_opt_in_retries(app: Application) {
    app.command("mqtt:subscribe --help")
        .await
        .assert_successful()
        .assert_output_contains("--retries");
}

#[laravel::test(app = create)]
async fn a_missing_topic_lists_each_published_topic_once(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());
    for topic in ["b", "a", "b", "a"] {
        mqtt.publish(topic, "x").await?;
    }

    let failure =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mqtt.assert_published("c")))
            .expect_err("the assertion should fail");
    let message = failure
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();

    assert!(message.ends_with("topics published to: a, b"), "{message}");

    Ok(())
}

#[laravel::test]
async fn an_invalid_port_host_or_keep_alive_stops_the_boot() {
    for (key, value, expected) in [
        ("MQTT_PORT", "0", "MQTT_PORT"),
        ("MQTT_HOST", " ", "MQTT_HOST"),
        ("MQTT_KEEPALIVE", "70000", "65535"),
    ] {
        let error = configure()
            .with_envs([(key, value)])
            .create()
            .boot()
            .await
            .expect_err("boot should fail");

        assert!(
            error.to_string().contains(expected),
            "{key}={value}: {error}"
        );
    }
}

#[laravel::test]
async fn errors_for_a_connection_set_in_code_name_its_fields() {
    let error = configure()
        .with_config(|config, _| {
            let mut factory = ConnectionConfig::new("factory.internal");
            factory.keep_alive = Duration::from_secs(1);
            config
                .section_mut::<MqttConfig>()
                .connections
                .insert("factory".into(), factory);
        })
        .create()
        .boot()
        .await
        .expect_err("boot should fail");

    let error = error.to_string();
    assert!(error.contains("factory"), "{error}");
    assert!(error.contains("`keep_alive`"), "{error}");
}

fn failure_message(assertion: impl FnOnce()) -> String {
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(assertion))
        .expect_err("the assertion should fail");

    failure
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default()
}

#[laravel::test(app = create)]
async fn failing_assertions_show_what_happened(app: Application) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());
    mqtt.publish("lights/hall", "on").await?;
    let subscription = mqtt.subscribe(["sensors/#", "alarms/+"]).await?;

    let message = failure_message(|| mqtt.assert_published_payload("lights/hall", "off"));
    assert!(message.contains("\"off\""), "{message}");
    assert!(message.contains("\"on\""), "{message}");

    let message = failure_message(|| mqtt.assert_subscribed("doors/#"));
    assert!(message.contains("sensors/#"), "{message}");
    assert!(message.contains("alarms/+"), "{message}");

    subscription.disconnect().await;
    Ok(())
}

fn create_with_sync_queue() -> Application {
    configure()
        .with_envs([("QUEUE_CONNECTION", "sync")])
        .create()
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn queued(topic: &str, expiry_seconds: u32, queued_seconds_ago: u64) -> PublishMqttMessage {
    PublishMqttMessage {
        connection: None,
        topic: topic.into(),
        payload: b"x".to_vec(),
        qos: 1,
        retain: false,
        user_properties: Vec::new(),
        content_type: None,
        response_topic: None,
        correlation_data: None,
        expiry_seconds: Some(expiry_seconds),
        queued_at: Some(unix_seconds() - queued_seconds_ago),
    }
}

#[laravel::test(app = create_with_sync_queue)]
async fn a_queued_message_expiry_counts_from_when_it_was_queued(
    app: Application,
) -> laravel::Result<()> {
    let mqtt = app.swap(Mqtt::fake());

    queued("still/fresh", 300, 100).dispatch().await?;
    queued("expired", 5, 100).dispatch().await?;

    mqtt.assert_published_where("still/fresh", |message| {
        message
            .expiry_seconds
            .is_some_and(|left| (199..=200).contains(&left))
    });
    mqtt.assert_not_published("expired");

    Ok(())
}

#[laravel::test]
async fn the_protocol_comes_from_the_environment() {
    for (value, expected) in [
        ("5", Protocol::V5),
        ("3.1.1", Protocol::V311),
        ("v3.1.1", Protocol::V311),
        ("311", Protocol::V311),
    ] {
        let config =
            MqttConfig::from_env(&laravel::config::Env::from_iter([("MQTT_PROTOCOL", value)]));
        assert_eq!(
            config.connection(None).unwrap().1.protocol,
            expected,
            "MQTT_PROTOCOL={value}"
        );
    }

    for invalid in ["4", "v", "vv5", "3.1"] {
        let error = invalid.parse::<Protocol>().unwrap_err();
        assert!(error.contains(invalid), "{invalid}: {error}");
    }
}

#[laravel::test]
async fn an_in_flight_limit_outside_1_to_100_stops_the_boot() {
    for value in ["0", "101"] {
        let error = configure()
            .with_envs([("MQTT_MAX_INFLIGHT", value)])
            .create()
            .boot()
            .await
            .expect_err("boot should fail");

        assert!(
            error.to_string().contains("MQTT_MAX_INFLIGHT"),
            "{value}: {error}"
        );
    }
}
