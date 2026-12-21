//! Against a real MQTT 5 broker (Mosquitto 2). Skipped unless `MQTT_E2E=1`.
//!
//! - `MQTT_E2E_HOST` / `MQTT_E2E_PORT`: plain broker (default 127.0.0.1:1883).
//! - `MQTT_E2E_AUTH_PORT`: broker requiring `alice` / `s3cret` (optional).
//! - `MQTT_E2E_TLS_PORT`, `MQTT_E2E_MTLS_PORT`, `MQTT_E2E_CERTS`: TLS brokers and a directory
//!   with `ca.crt`, `client.crt` and `client.key` (optional).

use std::path::PathBuf;
use std::time::{Duration, Instant};

use laravel_mqtt::{ConnectionConfig, LastWill, Mqtt, MqttConfig, QoS};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn enabled() -> bool {
    std::env::var("MQTT_E2E").as_deref() == Ok("1")
}

macro_rules! require_broker {
    () => {
        if !enabled() {
            eprintln!("skipped: set MQTT_E2E=1 with a broker running");
            return;
        }
    };
}

fn env_port(key: &str) -> Option<u16> {
    std::env::var(key).ok()?.parse().ok()
}

fn plain() -> ConnectionConfig {
    let mut connection = ConnectionConfig::new(
        std::env::var("MQTT_E2E_HOST").unwrap_or_else(|_| "127.0.0.1".into()),
    );
    connection.port = env_port("MQTT_E2E_PORT").unwrap_or(1883);
    connection.timeout = Duration::from_secs(5);
    connection
}

fn mqtt(connection: ConnectionConfig) -> Mqtt {
    Mqtt::new(MqttConfig::new(connection))
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("laravel-mqtt-rs/{prefix}/{nanos}")
}

async fn recv(subscription: &mut laravel_mqtt::Subscription) -> laravel_mqtt::Message {
    tokio::time::timeout(Duration::from_secs(5), subscription.recv())
        .await
        .expect("timed out waiting for a message")
        .expect("receiving failed")
}

#[tokio::test]
async fn qos_0_1_and_2_round_trip_with_mqtt5_properties() {
    require_broker!();
    let mqtt = mqtt(plain());
    let topic = unique("qos");
    let mut subscription = mqtt
        .subscribe([format!("{topic}/#")])
        .qos(QoS::ExactlyOnce)
        .await
        .unwrap();

    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        let started = Instant::now();
        mqtt.publish(format!("{topic}/{qos}"), format!("payload-{qos}"))
            .qos(qos)
            .content_type("text/plain")
            .user_property("level", qos.to_string())
            .response_topic(format!("{topic}/replies"))
            .correlation_data("req-1")
            .expires_in(Duration::from_secs(60))
            .await
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "a local publish should be fast"
        );

        let message = recv(&mut subscription).await;
        assert_eq!(message.topic, format!("{topic}/{qos}"));
        assert_eq!(message.text().unwrap(), format!("payload-{qos}"));
        assert_eq!(message.qos, qos);
        assert_eq!(message.content_type.as_deref(), Some("text/plain"));
        assert_eq!(
            message.user_property("level"),
            Some(qos.to_string().as_str())
        );
        assert_eq!(message.response_topic, Some(format!("{topic}/replies")));
        assert_eq!(message.correlation_data.as_deref(), Some(&b"req-1"[..]));
        assert!(message.expiry_seconds.is_some_and(|seconds| seconds <= 60));
    }

    subscription.disconnect().await;
}

#[tokio::test]
async fn binary_and_large_payloads_arrive_intact() {
    require_broker!();
    let mqtt = mqtt(plain());
    let topic = unique("binary");
    let mut subscription = mqtt.subscribe([topic.clone()]).await.unwrap();

    let payload: Vec<u8> = (0..=255u8).cycle().take(256 * 1024).collect();
    mqtt.publish(&topic, payload.clone())
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    assert_eq!(
        recv(&mut subscription).await.payload.as_ref(),
        payload.as_slice()
    );
    subscription.disconnect().await;
}

#[tokio::test]
async fn retained_messages_are_delivered_to_new_subscribers() {
    require_broker!();
    let mqtt = mqtt(plain());
    let topic = unique("retain");

    mqtt.publish(&topic, "kept")
        .retain(true)
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut subscription = mqtt.subscribe([topic.clone()]).await.unwrap();
    let message = recv(&mut subscription).await;
    assert!(message.retain);
    assert_eq!(message.text().unwrap(), "kept");

    // Clear it again.
    mqtt.publish(&topic, Vec::<u8>::new())
        .retain(true)
        .await
        .unwrap();
    subscription.disconnect().await;
}

#[tokio::test]
async fn the_last_will_is_published_when_a_subscriber_drops() {
    require_broker!();
    let will_topic = unique("will");
    let watcher = mqtt(plain());
    let mut wills = watcher
        .subscribe([will_topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut device = plain();
    let mut will = LastWill::new(&will_topic, "offline");
    will.qos = QoS::AtLeastOnce;
    device.last_will = Some(will);
    let device = mqtt(device).subscribe([unique("idle")]).await.unwrap();

    // Dropping without disconnect() closes the socket without a DISCONNECT packet.
    drop(device);

    assert_eq!(recv(&mut wills).await.text().unwrap(), "offline");
    wills.disconnect().await;
}

#[tokio::test]
async fn a_clean_disconnect_does_not_send_the_last_will() {
    require_broker!();
    let will_topic = unique("no-will");
    let watcher = mqtt(plain());
    let mut wills = watcher.subscribe([will_topic.clone()]).await.unwrap();

    let mut device = plain();
    device.last_will = Some(LastWill::new(&will_topic, "offline"));
    mqtt(device)
        .subscribe([unique("idle")])
        .await
        .unwrap()
        .disconnect()
        .await;

    assert!(
        tokio::time::timeout(Duration::from_secs(1), wills.recv())
            .await
            .is_err(),
        "no will expected"
    );
    wills.disconnect().await;
}

#[tokio::test]
async fn a_persistent_session_receives_messages_sent_while_offline() {
    require_broker!();
    let topic = unique("persist");
    let mut subscriber = plain();
    subscriber.client_id = Some(format!("lmq-persist-{}", std::process::id()));
    subscriber.clean_session = false;
    let subscriber = mqtt(subscriber);

    subscriber
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap()
        .disconnect()
        .await;

    mqtt(plain())
        .publish(&topic, "while-offline")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut again = subscriber
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(recv(&mut again).await.text().unwrap(), "while-offline");
    again.disconnect().await;
}

#[tokio::test]
async fn a_broker_that_never_answers_times_out() {
    require_broker!();
    // Accepts TCP (the backlog) but never sends CONNACK.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut silent = ConnectionConfig::new("127.0.0.1");
    silent.port = listener.local_addr().unwrap().port();
    silent.timeout = Duration::from_secs(1);

    let started = Instant::now();
    let error = mqtt(silent.clone())
        .publish("t", "m")
        .await
        .expect_err("should time out");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "took {:?}",
        started.elapsed()
    );
    assert!(error.to_string().contains("didn't"), "{error}");

    assert!(mqtt(silent).subscribe(["t"]).await.is_err());
}

#[tokio::test]
async fn a_missing_puback_times_out() {
    require_broker!();
    // Sends an MQTT 5 CONNACK, then ignores everything.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 1024];
        let _ = socket.read(&mut buffer).await;
        socket
            .write_all(&[0x20, 0x03, 0x00, 0x00, 0x00])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    let mut connection = ConnectionConfig::new("127.0.0.1");
    connection.port = port;
    connection.timeout = Duration::from_secs(1);

    let started = Instant::now();
    assert!(
        mqtt(connection)
            .publish("t", "m")
            .qos(QoS::AtLeastOnce)
            .await
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test]
async fn a_refused_connection_fails_fast() {
    require_broker!();
    let mut nothing = ConnectionConfig::new("127.0.0.1");
    nothing.port = 1;

    let started = Instant::now();
    assert!(mqtt(nothing).publish("t", "m").await.is_err());
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test]
async fn username_and_password() {
    require_broker!();
    let Some(port) = env_port("MQTT_E2E_AUTH_PORT") else {
        return;
    };

    let mut good = plain();
    good.port = port;
    good.username = Some("alice".into());
    good.password = Some("s3cret".into());
    mqtt(good.clone()).publish("auth/test", "ok").await.unwrap();

    let mut bad = good;
    bad.password = Some("wrong".into());
    assert!(mqtt(bad).publish("auth/test", "nope").await.is_err());
}

fn certs() -> Option<PathBuf> {
    std::env::var("MQTT_E2E_CERTS").ok().map(PathBuf::from)
}

#[tokio::test]
async fn tls_with_a_private_ca() {
    require_broker!();
    let (Some(port), Some(certs)) = (env_port("MQTT_E2E_TLS_PORT"), certs()) else {
        return;
    };

    let mut tls = ConnectionConfig::new("localhost");
    tls.port = port;
    tls.tls = true;
    tls.ca_file = Some(certs.join("ca.crt"));
    mqtt(tls.clone())
        .publish("tls/test", "ok")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    // The system trust store doesn't know the private CA.
    tls.ca_file = None;
    assert!(mqtt(tls).publish("tls/test", "nope").await.is_err());
}

#[tokio::test]
async fn mutual_tls() {
    require_broker!();
    let (Some(port), Some(certs)) = (env_port("MQTT_E2E_MTLS_PORT"), certs()) else {
        return;
    };

    let mut mtls = ConnectionConfig::new("localhost");
    mtls.port = port;
    mtls.tls = true;
    mtls.ca_file = Some(certs.join("ca.crt"));
    mtls.client_cert = Some(certs.join("client.crt"));
    mtls.client_key = Some(certs.join("client.key"));
    mqtt(mtls.clone())
        .publish("mtls/test", "ok")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    mtls.client_cert = None;
    mtls.client_key = None;
    assert!(mqtt(mtls).publish("mtls/test", "nope").await.is_err());
}

#[tokio::test]
async fn a_message_dropped_before_it_was_handled_is_redelivered() {
    require_broker!();
    let topic = unique("redeliver");
    let mut subscriber = plain();
    subscriber.client_id = Some(format!("lmq-redeliver-{}", std::process::id()));
    subscriber.clean_session = false;
    let subscriber = mqtt(subscriber);

    let mut first = subscriber
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    mqtt(plain())
        .publish(&topic, "important")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(recv(&mut first).await.text().unwrap(), "important");

    // The process "dies" while handling it: no recv() of the next one, no disconnect().
    drop(first);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mut second = subscriber
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(
        recv(&mut second).await.text().unwrap(),
        "important",
        "unhandled message must come back"
    );

    // This time it's handled: disconnect() acknowledges it, so it doesn't come back again.
    second.disconnect().await;
    let mut third = subscriber
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), third.recv())
            .await
            .is_err()
    );
    third.disconnect().await;
}

fn peak_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find(|line| line.starts_with("VmHWM:"))
                .and_then(|line| line.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_publishes_use_little_memory() {
    require_broker!();
    let mqtt = mqtt(plain());
    let topic = unique("memory");
    let before = peak_rss_kb();

    let publishes: Vec<_> = (0..200)
        .map(|i| {
            let mqtt = mqtt.clone();
            let topic = topic.clone();
            tokio::spawn(async move {
                mqtt.publish(topic, format!("m{i}"))
                    .qos(QoS::AtLeastOnce)
                    .await
            })
        })
        .collect();

    for publish in publishes {
        publish.await.unwrap().unwrap();
    }

    let grown_mb = peak_rss_kb().saturating_sub(before) / 1024;
    // Peak memory: each connection used to allocate ~13 MB (2.6 GB for 200); now a few KB each.
    assert!(
        grown_mb < 200,
        "200 concurrent publishes grew memory by {grown_mb} MB"
    );
}

#[tokio::test]
async fn fractional_timeouts_are_exact() {
    require_broker!();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut silent = ConnectionConfig::new("127.0.0.1");
    silent.port = listener.local_addr().unwrap().port();

    silent.timeout = Duration::from_millis(500);
    let started = Instant::now();
    let error = mqtt(silent.clone())
        .publish("t", "m")
        .await
        .expect_err("should time out");
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(900),
        "publish took {elapsed:?}"
    );
    assert!(error.to_string().contains("didn't respond"), "{error}");

    silent.timeout = Duration::from_millis(1500);
    let started = Instant::now();
    let error = mqtt(silent)
        .subscribe(["t"])
        .await
        .err()
        .expect("should time out");
    assert!(error.to_string().contains("didn't respond"), "{error}");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(1400) && elapsed < Duration::from_millis(1900),
        "subscribe took {elapsed:?}"
    );
}
