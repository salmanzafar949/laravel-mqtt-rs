//! Against a real MQTT 5 broker (Mosquitto 2). Skipped unless `MQTT_E2E=1`.
//!
//! - `MQTT_E2E_HOST` / `MQTT_E2E_PORT`: plain broker (default 127.0.0.1:1883).
//! - `MQTT_E2E_AUTH_PORT`: broker requiring `alice` / `s3cret` (optional).
//! - `MQTT_E2E_TLS_PORT`, `MQTT_E2E_MTLS_PORT`, `MQTT_E2E_CERTS`: TLS brokers and a directory
//!   with `ca.crt`, `client.crt` and `client.key` (optional).

use std::future::IntoFuture;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use laravel_mqtt::{ConnectionConfig, LastWill, Mqtt, MqttConfig, Protocol, QoS};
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

/// The protocol under test: `MQTT_E2E_PROTOCOL=3.1.1` runs the suite over MQTT 3.1.1.
fn protocol() -> Protocol {
    std::env::var("MQTT_E2E_PROTOCOL")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or_default()
}

macro_rules! require_mqtt5 {
    () => {
        if protocol() == Protocol::V311 {
            eprintln!("skipped: MQTT 5 only");
            return;
        }
    };
}

/// A connection to `host` in the protocol under test.
fn config_for(host: &str) -> ConnectionConfig {
    let mut config = ConnectionConfig::new(host);
    config.protocol = protocol();
    config
}

/// CONNACK (connection accepted, no session) in the protocol under test.
fn connack() -> &'static [u8] {
    match protocol() {
        Protocol::V311 => &[0x20, 0x02, 0x00, 0x00],
        _ => &[0x20, 0x03, 0x00, 0x00, 0x00],
    }
}

fn env_port(key: &str) -> Option<u16> {
    std::env::var(key).ok()?.parse().ok()
}

fn plain() -> ConnectionConfig {
    let mut connection =
        config_for(&std::env::var("MQTT_E2E_HOST").unwrap_or_else(|_| "127.0.0.1".into()));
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
    require_mqtt5!();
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
    let mut silent = config_for("127.0.0.1");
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
        socket.write_all(connack()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    let mut connection = config_for("127.0.0.1");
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
    let mut nothing = config_for("127.0.0.1");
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

    let mut tls = config_for("localhost");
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

    let mut mtls = config_for("localhost");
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
    let mut silent = config_for("127.0.0.1");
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

/// A TCP proxy to a broker that counts connections and can cut or freeze them.
struct Proxy {
    port: u16,
    target: ConnectionConfig,
    accepted: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    links: std::sync::Arc<std::sync::Mutex<Vec<ProxyLink>>>,
    _accept: tokio::task::JoinHandle<()>,
}

struct ProxyLink {
    task: tokio::task::JoinHandle<()>,
    frozen: tokio::sync::watch::Sender<bool>,
}

impl Proxy {
    async fn start() -> Self {
        Self::to(plain()).await
    }

    async fn to(target: ConnectionConfig) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let address = format!("{}:{}", target.host, target.port);
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let links = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (count, all) = (accepted.clone(), links.clone());

        let accept = tokio::spawn(async move {
            loop {
                let Ok((inbound, _)) = listener.accept().await else {
                    return;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let address = address.clone();
                let (frozen, watch) = tokio::sync::watch::channel(false);
                let task = tokio::spawn(async move {
                    let Ok(outbound) = tokio::net::TcpStream::connect(address).await else {
                        return;
                    };
                    let (from_client, to_client) = inbound.into_split();
                    let (from_broker, to_broker) = outbound.into_split();
                    tokio::select! {
                        () = forward(from_client, to_broker, watch.clone()) => {}
                        () = forward(from_broker, to_client, watch) => {}
                    }
                });
                all.lock().unwrap().push(ProxyLink { task, frozen });
            }
        });

        Self {
            port,
            target,
            accepted,
            links,
            _accept: accept,
        }
    }

    fn connections(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Drop every proxied connection, as a network failure would.
    fn cut(&self) {
        for link in self.links.lock().unwrap().drain(..) {
            link.task.abort();
        }
    }

    /// Stop passing data on the current connections, keeping them open (a half-open
    /// connection); new connections still work.
    fn freeze(&self) {
        for link in self.links.lock().unwrap().iter() {
            let _ = link.frozen.send(true);
        }
    }

    /// Pass data on the current connections again.
    fn thaw(&self) {
        for link in self.links.lock().unwrap().iter() {
            let _ = link.frozen.send(false);
        }
    }

    fn config(&self) -> ConnectionConfig {
        let mut config = self.target.clone();
        config.host = "127.0.0.1".into();
        config.port = self.port;
        config
    }
}

/// Copy `from` to `to`, holding data back while `frozen`.
async fn forward(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut frozen: tokio::sync::watch::Receiver<bool>,
) {
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        if frozen.wait_for(|frozen| !frozen).await.is_err() {
            return;
        }
        let read = match from.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if frozen.wait_for(|frozen| !frozen).await.is_err() {
            return;
        }
        if to.write_all(&buffer[..read]).await.is_err() {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn publishes_share_one_connection() {
    require_broker!();
    let proxy = Proxy::start().await;
    let mqtt = mqtt(proxy.config());
    let topic = unique("reuse");

    for i in 0..50 {
        mqtt.publish(&topic, format!("m{i}"))
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
    }

    assert_eq!(
        proxy.connections(),
        1,
        "50 publishes should use one connection"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_publishes_are_each_acknowledged_and_delivered() {
    require_broker!();
    let mqtt = mqtt(plain());
    let topic = unique("pipelined");
    let mut subscription = mqtt
        .subscribe([format!("{topic}/#")])
        .qos(QoS::ExactlyOnce)
        .await
        .unwrap();

    let publishes: Vec<_> = (0..300)
        .map(|i| {
            let mqtt = mqtt.clone();
            let topic = topic.clone();
            let qos = [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce][i % 3];
            tokio::spawn(async move {
                mqtt.publish(format!("{topic}/{i}"), format!("{i}"))
                    .qos(qos)
                    .await
            })
        })
        .collect();

    for publish in publishes {
        publish.await.unwrap().unwrap();
    }

    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < 300 {
        let message = recv(&mut subscription).await;
        assert_eq!(
            message.topic,
            format!("{topic}/{}", message.text().unwrap())
        );
        seen.insert(message.text().unwrap().parse::<usize>().unwrap());
    }

    assert_eq!(seen.len(), 300);
    subscription.disconnect().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publishing_recovers_after_the_connection_drops() {
    require_broker!();
    let proxy = Proxy::start().await;
    let mqtt = mqtt(proxy.config());
    let topic = unique("recover");

    mqtt.publish(&topic, "before")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    proxy.cut();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The next publish reconnects (possibly after noticing the drop) and goes through.
    let started = Instant::now();
    mqtt.publish(&topic, "after")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "took {:?}",
        started.elapsed()
    );
    assert_eq!(proxy.connections(), 2);
}

#[tokio::test]
async fn an_oversized_message_fails_without_disturbing_other_publishes() {
    require_broker!();
    require_mqtt5!();
    // A broker with `max_packet_size` set (it's sent in CONNACK).
    let Some(port) = env_port("MQTT_E2E_SMALL_PORT") else {
        return;
    };
    let mut small = plain();
    small.port = port;
    let mqtt = mqtt(small);
    let topic = unique("oversized");

    mqtt.publish(&topic, "first")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let error = mqtt
        .publish(&topic, vec![0u8; 64 * 1024])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("accepts at most"), "{error}");

    for i in 0..20 {
        mqtt.publish(&topic, format!("after-{i}"))
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_cut_mid_burst_never_reports_an_undelivered_message_as_sent() {
    require_broker!();
    let proxy = Proxy::start().await;
    let publisher = mqtt(proxy.config());
    // The subscriber connects directly, so the cut doesn't touch it.
    let topic = unique("cut");
    let mut subscription = mqtt(plain())
        .subscribe([format!("{topic}/#")])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let publishes: Vec<_> = (0..400)
        .map(|i| {
            let publisher = publisher.clone();
            let topic = topic.clone();
            tokio::spawn(async move {
                publisher
                    .publish(format!("{topic}/{i}"), format!("{i}"))
                    .qos(QoS::AtLeastOnce)
                    .await
                    .map(|()| i)
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(5)).await;
    proxy.cut();

    let mut sent = std::collections::BTreeSet::new();
    for publish in publishes {
        if let Ok(i) = publish.await.unwrap() {
            sent.insert(i);
        }
    }

    // Publishing carries on, on a new connection.
    for i in 400..420 {
        publisher
            .publish(format!("{topic}/{i}"), format!("{i}"))
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
        sent.insert(i);
    }

    // Every publish reported as sent was delivered.
    let mut received = std::collections::BTreeSet::new();
    while !sent.is_subset(&received) {
        let message = tokio::time::timeout(Duration::from_secs(3), subscription.recv())
            .await
            .unwrap_or_else(|_| {
                let missing: Vec<_> = sent.difference(&received).take(10).collect();
                panic!("reported as sent but never delivered: {missing:?}")
            })
            .unwrap();
        received.insert(message.text().unwrap().parse::<usize>().unwrap());
    }
    subscription.disconnect().await;

    // The publishes waiting on the dropped connection share one new connection.
    assert!(
        proxy.connections() <= 3,
        "{} connections for one cut",
        proxy.connections()
    );
}

#[tokio::test]
async fn messages_at_the_size_limit_are_sent_or_refused_never_lost() {
    require_broker!();
    require_mqtt5!();
    let Some(port) = env_port("MQTT_E2E_SMALL_PORT") else {
        return;
    };
    let mut small = plain();
    small.port = port;
    small.timeout = Duration::from_secs(2);
    let mqtt = mqtt(small);
    let topic = unique("limit");

    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        let (mut accepted, mut refused) = (0, 0);

        for size in 3950..4110 {
            match mqtt.publish(&topic, vec![b'x'; size]).qos(qos).await {
                Ok(()) => accepted += 1,
                Err(error) => {
                    assert!(
                        error.to_string().contains("accepts at most"),
                        "{size} bytes at {qos:?}: {error}"
                    );
                    refused += 1;
                }
            }
        }

        assert!(
            accepted > 0 && refused > 0,
            "{accepted} sent, {refused} refused"
        );
        mqtt.publish(&topic, "after").qos(qos).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rejected_qos_2_publishes_do_not_block_the_connection() {
    require_broker!();
    require_mqtt5!();
    // The small broker denies `forbidden/#` (an ACL), so it rejects those publishes at PUBREC.
    let Some(port) = env_port("MQTT_E2E_SMALL_PORT") else {
        return;
    };
    let mut small = plain();
    small.port = port;
    small.timeout = Duration::from_secs(2);
    let mqtt = mqtt(small);
    let topic = unique("allowed");

    for i in 0..60 {
        let error = mqtt
            .publish("forbidden/qos2", format!("{i}"))
            .qos(QoS::ExactlyOnce)
            .await
            .expect_err("the broker should reject it");
        assert!(error.to_string().contains("NotAuthorized"), "{error}");
    }

    let started = Instant::now();
    for i in 0..30 {
        mqtt.publish(&topic, format!("{i}"))
            .qos(QoS::ExactlyOnce)
            .await
            .unwrap();
    }
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "took {:?}",
        started.elapsed()
    );
}

/// A server that accepts MQTT connections, then reads (and ignores) everything; `respond`
/// decides what it writes after the CONNACK.
async fn fake_broker(respond: &'static [u8]) -> ConnectionConfig {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 64 * 1024];
                let _ = socket.read(&mut buffer).await;
                socket.write_all(connack()).await.unwrap();
                let mut responded = false;
                while let Ok(read) = socket.read(&mut buffer).await {
                    if read == 0 {
                        return;
                    }
                    if !responded && !respond.is_empty() {
                        responded = true;
                        let _ = socket.write_all(respond).await;
                    }
                }
            });
        }
    });

    let mut connection = config_for("127.0.0.1");
    connection.port = port;
    connection
}

#[tokio::test(flavor = "multi_thread")]
async fn many_unacknowledged_publishes_all_time_out_on_time() {
    require_broker!();
    let mut connection = fake_broker(&[]).await;
    connection.timeout = Duration::from_secs(1);
    let mqtt = mqtt(connection);

    let started = Instant::now();
    let publishes: Vec<_> = (0..600)
        .map(|i| {
            let mqtt = mqtt.clone();
            tokio::spawn(async move {
                mqtt.publish("t", format!("{i}"))
                    .qos(QoS::AtLeastOnce)
                    .await
            })
        })
        .collect();

    for publish in publishes {
        assert!(publish.await.unwrap().is_err());
    }
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "took {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_broker_disconnect_fails_the_publish_at_once() {
    require_broker!();
    require_mqtt5!();
    // DISCONNECT, reason 0x80 (unspecified error), no properties.
    let mut connection = fake_broker(&[0xE0, 0x02, 0x80, 0x00]).await;
    connection.timeout = Duration::from_secs(5);

    let started = Instant::now();
    let error = mqtt(connection)
        .publish("t", "m")
        .qos(QoS::AtLeastOnce)
        .await
        .expect_err("the broker disconnected");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "took {:?}",
        started.elapsed()
    );
    assert!(error.to_string().contains("may or may not"), "{error}");
}

/// The broker with a packet-size limit and a deny ACL on `forbidden/#`, if configured.
fn small() -> Option<ConnectionConfig> {
    let mut small = plain();
    small.port = env_port("MQTT_E2E_SMALL_PORT")?;
    Some(small)
}

#[tokio::test(flavor = "multi_thread")]
async fn abandoned_publishes_do_not_mix_up_the_results_of_later_ones() {
    require_broker!();
    require_mqtt5!();
    let Some(small) = small() else {
        return;
    };
    let proxy = Proxy::to(small).await;
    let mqtt = mqtt(proxy.config());
    mqtt.publish("warm/up", "x")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    // Callers give up (their futures are dropped) while the connection is stalled and the
    // queue is full.
    proxy.freeze();
    let abandoned: Vec<_> = (0..400)
        .map(|i| {
            let mqtt = mqtt.clone();
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    Duration::from_millis(200),
                    mqtt.publish(format!("abandoned/{i}"), "x")
                        .qos(QoS::AtLeastOnce)
                        .into_future(),
                )
                .await;
            })
        })
        .collect();
    for task in abandoned {
        task.await.unwrap();
    }
    proxy.thaw();

    let publishes: Vec<_> = (0..60)
        .map(|i| {
            let mqtt = mqtt.clone();
            let topic = if i % 2 == 0 {
                format!("forbidden/{i}")
            } else {
                format!("allowed/{i}")
            };
            tokio::spawn(async move {
                let result = mqtt.publish(&topic, "x").qos(QoS::AtLeastOnce).await;
                (topic, result)
            })
        })
        .collect();

    for publish in publishes {
        let (topic, result) = publish.await.unwrap();
        match result {
            Ok(()) => assert!(topic.starts_with("allowed"), "{topic} was reported as sent"),
            Err(error) => assert!(
                topic.starts_with("forbidden") && error.to_string().contains("NotAuthorized"),
                "{topic}: {error}"
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_half_open_connection_is_replaced_after_a_timeout() {
    require_broker!();
    let mut config = plain();
    config.timeout = Duration::from_secs(1);
    let proxy = Proxy::to(config).await;
    let mqtt = mqtt(proxy.config());
    mqtt.publish("half/open", "before")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    proxy.freeze();
    let error = mqtt
        .publish("half/open", "lost")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("didn't acknowledge"), "{error}");

    let started = Instant::now();
    mqtt.publish("half/open", "after")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "took {:?}",
        started.elapsed()
    );
    assert_eq!(proxy.connections(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn many_concurrent_rejected_qos_2_publishes_do_not_hold_up_others() {
    require_broker!();
    require_mqtt5!();
    let Some(mut small) = small() else {
        return;
    };
    small.timeout = Duration::from_secs(2);
    let mqtt = mqtt(small);
    let topic = unique("mixed");

    let started = Instant::now();
    let publishes: Vec<_> = (0..400)
        .map(|i| {
            let mqtt = mqtt.clone();
            let topic = if i % 5 == 0 {
                format!("forbidden/{i}")
            } else {
                format!("{topic}/{i}")
            };
            let qos = [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce][i % 3];
            tokio::spawn(async move {
                let result = mqtt.publish(&topic, "x").qos(qos).await;
                (topic, qos, result)
            })
        })
        .collect();

    for publish in publishes {
        let (topic, qos, result) = publish.await.unwrap();
        if topic.starts_with("forbidden") {
            // Mosquitto drops a denied QoS 0 publish silently.
            if qos != QoS::AtMostOnce {
                let error = result.expect_err(&topic);
                assert!(
                    error.to_string().contains("NotAuthorized"),
                    "{topic}: {error}"
                );
            }
        } else {
            result.unwrap_or_else(|error| panic!("{topic} at {qos:?}: {error}"));
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "took {:?}",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timed_out_publish_never_claims_it_was_not_sent() {
    require_broker!();
    let mut config = plain();
    config.timeout = Duration::from_secs(1);
    let proxy = Proxy::to(config).await;
    let mqtt = mqtt(proxy.config());
    mqtt.publish("timed/out", "warm")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    proxy.freeze();
    let publishes: Vec<_> = (0..100)
        .map(|i| {
            let mqtt = mqtt.clone();
            tokio::spawn(async move {
                mqtt.publish(format!("timed/out/{i}"), "x")
                    .qos(QoS::ExactlyOnce)
                    .await
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(1300)).await;
    proxy.thaw();

    for publish in publishes {
        // Each may still arrive once the connection recovers, so no error may say otherwise.
        let error = publish.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("may still"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_flood_of_rejected_qos_2_publishes_does_not_fail_good_ones() {
    require_broker!();
    require_mqtt5!();
    let Some(mut small) = small() else {
        return;
    };
    small.timeout = Duration::from_secs(3);
    let mqtt = mqtt(small);
    let topic = unique("flood");

    let publishes: Vec<_> = (0..1500)
        .map(|i| {
            let mqtt = mqtt.clone();
            let topic = if i % 5 == 0 {
                format!("forbidden/{i}")
            } else {
                format!("{topic}/{i}")
            };
            let qos = [QoS::AtLeastOnce, QoS::ExactlyOnce, QoS::ExactlyOnce][i % 3];
            tokio::spawn(async move {
                let result = mqtt.publish(&topic, "x").qos(qos).await;
                (topic, result)
            })
        })
        .collect();

    for publish in publishes {
        let (topic, result) = publish.await.unwrap();
        if topic.starts_with("forbidden") {
            assert!(result.is_err(), "{topic} was reported as sent");
        } else {
            result.unwrap_or_else(|error| panic!("{topic}: {error}"));
        }
    }
}

fn persistent(name: &str) -> ConnectionConfig {
    let mut config = plain();
    config.client_id = Some(format!("lmq-{name}-{}", std::process::id()));
    config.clean_session = false;
    config
}

#[tokio::test]
async fn a_persistent_qos_2_session_resumes_after_a_disconnect() {
    require_broker!();
    let topic = unique("qos2-session");
    let subscriber = mqtt(persistent("qos2"));
    let publisher = mqtt(plain());

    for round in 0..3 {
        let mut subscription = subscriber
            .subscribe([topic.clone()])
            .qos(QoS::ExactlyOnce)
            .await
            .unwrap_or_else(|error| panic!("round {round}: {error}"));
        publisher
            .publish(&topic, format!("m{round}"))
            .qos(QoS::ExactlyOnce)
            .await
            .unwrap();

        assert_eq!(
            recv(&mut subscription).await.text().unwrap(),
            format!("m{round}")
        );
        // Disconnecting right after the acknowledgement leaves the broker's PUBREL pending
        // for the next session.
        subscription.disconnect().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnecting_under_load_is_clean() {
    require_broker!();
    let topic = unique("busy");
    let will_topic = unique("busy-will");
    let mut wills = mqtt(plain())
        .subscribe([will_topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut config = persistent("busy");
    let mut will = LastWill::new(&will_topic, "offline");
    will.qos = QoS::AtLeastOnce;
    config.last_will = Some(will);
    let subscriber = mqtt(config);
    subscriber
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap()
        .disconnect()
        .await;

    // Queued while the subscriber is away, so the broker sends them all as it comes back.
    let publisher = mqtt(plain());
    for i in 0..100 {
        publisher
            .publish(&topic, format!("{i}"))
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
    }

    for round in 0..5 {
        let mut subscription = subscriber
            .subscribe([topic.clone()])
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
        let mut handled = Vec::new();
        for _ in 0..10 {
            handled.push(recv(&mut subscription).await.text().unwrap().to_owned());
        }
        subscription.disconnect().await;

        assert!(
            tokio::time::timeout(Duration::from_millis(500), wills.recv())
                .await
                .is_err(),
            "round {round}: a clean disconnect must not send the Last Will"
        );

        // The handled messages were acknowledged: the session doesn't deliver them again.
        let mut again = subscriber
            .subscribe([topic.clone()])
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
        let next = recv(&mut again).await.text().unwrap().to_owned();
        assert!(
            !handled.contains(&next),
            "round {round}: {next} was handled, then delivered again"
        );
        again.disconnect().await;
    }
    wills.disconnect().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_handler_keeps_the_connection() {
    require_broker!();
    let topic = unique("slow");
    let will_topic = unique("slow-will");
    let mut wills = mqtt(plain())
        .subscribe([will_topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let mut config = persistent("slow");
    config.keep_alive = Duration::from_secs(5);
    config.last_will = Some(LastWill::new(&will_topic, "offline"));
    let mut subscription = mqtt(config)
        .subscribe([topic.clone()])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    let publisher = mqtt(plain());

    publisher
        .publish(&topic, "first")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(recv(&mut subscription).await.text().unwrap(), "first");

    // Well past what the broker allows a silent client (1.5 × keep-alive).
    tokio::time::sleep(Duration::from_secs(14)).await;

    publisher
        .publish(&topic, "second")
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(recv(&mut subscription).await.text().unwrap(), "second");
    assert!(
        tokio::time::timeout(Duration::from_millis(500), wills.recv())
            .await
            .is_err(),
        "the connection must have stayed up"
    );
    subscription.disconnect().await;
    wills.disconnect().await;
}

#[tokio::test]
async fn a_persistent_session_without_a_client_id_is_refused() {
    let mut config = config_for("127.0.0.1");
    config.clean_session = false;

    let Err(error) = mqtt(config).subscribe(["a/b"]).await else {
        panic!("the subscribe should fail");
    };
    assert!(error.to_string().contains("client id"), "{error}");
}

/// A broker that accepts every connection; the first SUBSCRIBE succeeds, and the connection is
/// dropped right after it, then every later SUBSCRIBE is refused with NotAuthorized (0x87).
async fn refusing_broker() -> ConnectionConfig {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut connections = 0;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            connections += 1;
            let first = connections == 1;
            tokio::spawn(async move {
                let mut buffer = vec![0u8; 4096];
                // CONNECT, then CONNACK (MQTT 5, no session).
                if socket.read(&mut buffer).await.unwrap_or(0) == 0 {
                    return;
                }
                socket.write_all(connack()).await.unwrap();

                loop {
                    let Ok(read) = socket.read(&mut buffer).await else {
                        return;
                    };
                    if read == 0 {
                        return;
                    }
                    // SUBSCRIBE: 0x82, a one-byte remaining length here, then the packet id.
                    if buffer[0] == 0x82 && read >= 4 {
                        let suback = match (protocol(), first) {
                            (Protocol::V311, true) => vec![0x90, 0x03, buffer[2], buffer[3], 0x01],
                            (Protocol::V311, false) => vec![0x90, 0x03, buffer[2], buffer[3], 0x80],
                            (_, true) => vec![0x90, 0x04, buffer[2], buffer[3], 0x00, 0x01],
                            (_, false) => vec![0x90, 0x04, buffer[2], buffer[3], 0x00, 0x87],
                        };
                        socket.write_all(&suback).await.unwrap();
                        if first {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            return;
                        }
                    }
                }
            });
        }
    });

    let mut config = config_for("127.0.0.1");
    config.port = port;
    config.timeout = Duration::from_secs(2);
    config
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_resubscription_is_reported() {
    require_broker!();
    let mut subscription = mqtt(refusing_broker().await)
        .subscribe(["a/b"])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();

    let error = tokio::time::timeout(Duration::from_secs(5), subscription.recv())
        .await
        .expect("recv should fail, not wait forever")
        .expect_err("the resubscription was rejected");
    assert!(
        error.to_string().contains("rejected the subscription"),
        "{error}"
    );
}

fn over(protocol: Protocol) -> ConnectionConfig {
    let mut config = plain();
    config.protocol = protocol;
    config
}

#[tokio::test]
async fn mqtt_3_1_1_and_mqtt_5_clients_exchange_messages() {
    require_broker!();
    for (publisher, subscriber) in [
        (Protocol::V311, Protocol::V5),
        (Protocol::V5, Protocol::V311),
        (Protocol::V311, Protocol::V311),
    ] {
        let topic = unique("mixed-protocols");
        let mut subscription = mqtt(over(subscriber))
            .subscribe([topic.clone()])
            .qos(QoS::ExactlyOnce)
            .await
            .unwrap();
        let sender = mqtt(over(publisher));

        for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
            sender
                .publish(&topic, format!("{qos:?}"))
                .qos(qos)
                .await
                .unwrap();
            let message = recv(&mut subscription).await;
            assert_eq!(message.text().unwrap(), format!("{qos:?}"));
            assert_eq!(message.qos, qos, "{publisher:?} -> {subscriber:?}");
        }

        subscription.disconnect().await;
    }
}

#[tokio::test]
async fn mqtt_5_properties_are_refused_on_an_mqtt_3_1_1_connection() {
    let mqtt = mqtt(over(Protocol::V311));

    let error = mqtt
        .publish("a/b", "x")
        .content_type("text/plain")
        .user_property("k", "v")
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("MQTT 3.1.1"), "{error}");
    assert!(
        error.contains("user properties and a content type, which need MQTT 5"),
        "{error}"
    );

    let error = mqtt
        .publish("a/b", "x")
        .expires_in(Duration::from_secs(5))
        .queue()
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("a message expiry"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn many_concurrent_qos_2_publishes_are_all_delivered() {
    require_broker!();
    // More than a stock Mosquitto accepts in flight from one client (20): over MQTT 3.1.1 the
    // broker can't say so, and drops the excess while acknowledging it.
    let topic = unique("qos2-burst");
    let mut subscription = mqtt(plain())
        .subscribe([format!("{topic}/#")])
        .qos(QoS::ExactlyOnce)
        .await
        .unwrap();
    let publisher = mqtt(plain());

    let publishes: Vec<_> = (0..500)
        .map(|i| {
            let publisher = publisher.clone();
            let topic = topic.clone();
            tokio::spawn(async move {
                publisher
                    .publish(format!("{topic}/{i}"), format!("{i}"))
                    .qos(QoS::ExactlyOnce)
                    .await
            })
        })
        .collect();
    for publish in publishes {
        publish.await.unwrap().unwrap();
    }

    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < 500 {
        let message = tokio::time::timeout(Duration::from_secs(3), subscription.recv())
            .await
            .unwrap_or_else(|_| panic!("only {} of 500 arrived", seen.len()))
            .unwrap();
        seen.insert(message.text().unwrap().to_owned());
    }
    subscription.disconnect().await;
}
