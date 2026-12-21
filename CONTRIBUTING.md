# Contributing

## Tests

```shell
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test                      # unit and package tests; no broker needed
```

The real-broker tests in `tests/broker.rs` run against Mosquitto 2 (MQTT 5) when `MQTT_E2E=1`:

| Variable | |
|---|---|
| `MQTT_E2E_HOST`, `MQTT_E2E_PORT` | Plain broker (default `127.0.0.1:1883`). Don't set `per_listener_settings true` on it: Mosquitto then drops messages for offline persistent sessions. |
| `MQTT_E2E_AUTH_PORT` | Broker requiring `alice` / `s3cret` (optional) |
| `MQTT_E2E_TLS_PORT`, `MQTT_E2E_MTLS_PORT` | TLS and mutual-TLS brokers (optional) |
| `MQTT_E2E_CERTS` | Directory with `ca.crt`, `client.crt` and `client.key` (X.509 v3) |

```shell
MQTT_E2E=1 cargo test --test broker
```

`.github/workflows/ci.yml` shows a complete setup, including generating the certificates.

## Releasing

Releases are published from CI. Bump `version` in `Cargo.toml` and update `CHANGELOG.md`, then
merge to `main`. Once every check passes, the `release` job publishes that version to crates.io
and creates the matching `vX.Y.Z` tag and GitHub release. A version already on crates.io is
skipped.

It uses a crates.io API token (scopes `publish-new` and `publish-update`) saved as the
`CARGO_REGISTRY_TOKEN` repository secret.
