//! README examples, compiled as written so they can't drift from the API.

// The listener from "With the command and listeners", verbatim.
use laravel::event::{Event, listener};
use laravel_mqtt::MqttMessageReceived;

#[listener]
pub async fn record_temperature(event: Event<MqttMessageReceived>) -> laravel::Result<()> {
    if !event.topic.starts_with("sensors/") {
        return Ok(());
    }

    // `tracing` is the framework's logger: `cargo add tracing`.
    let Some(celsius) = event.text().and_then(|text| text.parse::<f64>().ok()) else {
        // Log bad input instead of returning an error: see "Delivery guarantees" below.
        tracing::warn!(topic = %event.topic, "not a temperature");
        return Ok(());
    };
    tracing::info!(topic = %event.topic, celsius, "measured");

    Ok(())
}

#[test]
fn the_readme_listener_compiles() {}
