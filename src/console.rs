//! `mqtt:publish` and `mqtt:subscribe`.

use std::future::IntoFuture;
use std::time::Duration;

use laravel::console::{Console, Shutdown, command};
use laravel::container::Inject;

use crate::{Message, Mqtt, MqttMessageReceived, QoS};

/// Dispatch `MqttMessageReceived`, retrying up to `retries` times with backoff (1 s, 2 s, 4 s,
/// …) when a listener or the queue fails. A retry runs every listener again. The message is
/// acknowledged only after this returns. Returns `false` if a shutdown arrived first.
async fn handle(connection: &str, message: &Message, retries: u32, shutdown: &Shutdown) -> bool {
    let attempts = retries.saturating_add(1);
    let mut delay = Duration::from_secs(1);

    for attempt in 1..=attempts {
        let error = match MqttMessageReceived::new(connection, message)
            .dispatch()
            .await
        {
            Ok(()) => return true,
            Err(error) => error,
        };

        if attempt == attempts {
            tracing::error!(
                topic = %message.topic,
                connection,
                attempts,
                %error,
                "skipping an MQTT message: dispatching MqttMessageReceived failed"
            );
            laravel::report(error);

            return true;
        }

        tracing::warn!(
            topic = %message.topic,
            connection,
            attempt,
            retry_in = ?delay,
            %error,
            "dispatching MqttMessageReceived failed; retrying"
        );

        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = shutdown.wait() => return false,
        }

        delay = (delay * 2).min(Duration::from_secs(60));
    }

    true
}

/// Publish a message to an MQTT topic.
#[command("mqtt:publish")]
pub async fn publish(
    /// The topic to publish to.
    topic: String,
    /// The message payload.
    message: String,
    /// Quality of service: 0, 1 or 2 (default: the connection's).
    #[arg(long)]
    qos: Option<u8>,
    /// Ask the broker to retain the message.
    #[arg(long, conflicts_with = "no_retain")]
    retain: bool,
    /// Don't retain the message, even if the connection retains by default.
    #[arg(long)]
    no_retain: bool,
    /// The connection to use (default: MQTT_CONNECTION).
    #[arg(long)]
    connection: Option<String>,
    console: &mut Console,
    mqtt: Inject<Mqtt>,
) -> laravel::Result<u8> {
    let mut pending = mqtt.publish(&topic, message);

    if let Some(level) = qos {
        match QoS::try_from(level) {
            Ok(qos) => pending = pending.qos(qos),
            Err(error) => {
                console.error(error.to_string());
                return Ok(1);
            }
        }
    }

    if retain || no_retain {
        pending = pending.retain(retain);
    }

    if let Some(connection) = connection {
        pending = pending.on(connection);
    }

    match pending.await {
        Ok(()) => {
            console.success(format!("Published to `{topic}`."));
            Ok(0)
        }
        Err(error) => {
            console.error(format!("Failed to publish to `{topic}`: {error}"));
            Ok(1)
        }
    }
}

/// Subscribe to MQTT topic filters, print each message and dispatch `MqttMessageReceived`.
#[command("mqtt:subscribe", long_running)]
pub async fn subscribe(
    /// One or more topic filters (wildcards and `$share/<group>/...` allowed).
    #[arg(required = true)]
    filters: Vec<String>,
    /// Maximum quality of service: 0, 1 or 2 (default: the connection's).
    #[arg(long)]
    qos: Option<u8>,
    /// The connection to use (default: MQTT_CONNECTION).
    #[arg(long)]
    connection: Option<String>,
    /// Retry a message whose event dispatch fails this many times (with backoff) before skipping
    /// it. Each retry runs every listener again, so keep listeners idempotent.
    #[arg(long, value_name = "N", default_value_t = 0)]
    retries: u32,
    console: &mut Console,
    mqtt: Inject<Mqtt>,
) -> laravel::Result<u8> {
    let mut pending = mqtt.subscribe(filters.clone());

    if let Some(level) = qos {
        match QoS::try_from(level) {
            Ok(qos) => pending = pending.qos(qos),
            Err(error) => {
                console.error(error.to_string());
                return Ok(1);
            }
        }
    }

    if let Some(connection) = connection {
        pending = pending.on(connection);
    }

    let shutdown = console.trap_shutdown()?;

    let subscribed = tokio::select! {
        subscribed = pending.into_future() => subscribed,
        // Stopped while still connecting.
        () = shutdown.wait() => return Ok(0),
    };

    let mut subscription = match subscribed {
        Ok(subscription) => subscription,
        Err(error) => {
            console.error(format!("Failed to subscribe: {error}"));
            return Ok(1);
        }
    };

    console.info(format!(
        "Subscribed to {} (Ctrl+C to stop).",
        filters.join(", ")
    ));

    loop {
        tokio::select! {
            biased;
            () = shutdown.wait() => break,
            received = subscription.recv() => {
                let message = match received {
                    Ok(message) => message,
                    Err(error) => {
                        console.error(format!("The MQTT subscription failed: {error}"));
                        return Ok(1);
                    }
                };

                // A shutdown arrived while messages were waiting: leave this one to the broker.
                if shutdown.is_requested() {
                    subscription.keep_unacknowledged();
                    break;
                }

                // Silenced by the console's global `--quiet`.
                console.line(format!("[{}] {}", message.topic, printable(&message.payload)));

                if !handle(subscription.connection(), &message, retries, &shutdown).await {
                    // Stopped before the message was handled: leave it unacknowledged, so a
                    // persistent session gets it again.
                    subscription.keep_unacknowledged();
                    break;
                }
            }
        }
    }

    subscription.disconnect().await;
    console.info("Stopped the MQTT subscription.");

    Ok(0)
}

/// The payload as text, or a summary when it's binary (it would garble the terminal).
fn printable(payload: &[u8]) -> String {
    match std::str::from_utf8(payload) {
        Ok(text)
            if !text
                .chars()
                .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t')) =>
        {
            text.to_owned()
        }
        _ => format!("<{} bytes of binary data>", payload.len()),
    }
}

#[cfg(test)]
mod tests {
    use super::printable;

    #[test]
    fn binary_payloads_are_summarised() {
        assert_eq!(printable(b"on\toff\n"), "on\toff\n");
        assert_eq!(printable("21.5 \u{b0}C".as_bytes()), "21.5 \u{b0}C");
        assert_eq!(printable(&[0, 1, 255]), "<3 bytes of binary data>");
        assert_eq!(printable(b"\x1b[31mred"), "<8 bytes of binary data>");
    }
}
