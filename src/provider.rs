//! The service provider applications register in `src/app.rs`.

use laravel::Result;
use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

use crate::{Mqtt, MqttConfig};

/// Registers the MQTT configuration, the [`Mqtt`] service and the `mqtt:*` commands.
///
/// ```ignore
/// Application::configure().with_providers(|providers| {
///     providers.add(laravel_mqtt::MqttServiceProvider);
/// })
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct MqttServiceProvider;

impl ServiceProvider for MqttServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(MqttConfig::from_env(env));
    }

    fn register(&self, app: &mut Registrar) {
        app.singleton(async |app| Ok(Mqtt::new(app.config().section::<MqttConfig>().clone())));
        app.discover(env!("CARGO_CRATE_NAME"));
    }

    async fn boot(&self, app: &Container) -> Result<()> {
        app.config().section::<MqttConfig>().validate()
    }
}
