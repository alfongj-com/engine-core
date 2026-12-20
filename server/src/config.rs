use engine_core::chain::RpcEndpointConfig;
use engine_executors::solana_executor::StatusBatchWindow;
use std::{collections::BTreeMap, env};

use config::{Config, File};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct EngineConfig {
    pub server: ServerConfig,
    #[serde(default)]
    pub evm_rpc: EvmRpcConfig,
    pub queue: QueueConfig,
    pub redis: RedisConfig,
    #[serde(default)]
    pub recovery: RecoveryConfig,
    pub solana: SolanaConfig,
}

/// Only EVM RPC endpoints are overridden; bundler/paymaster configuration is separate.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EvmRpcConfig {
    pub endpoints: BTreeMap<String, RpcEndpointConfig>,
    pub request_timeout_ms: u64,
    pub connect_timeout_ms: u64,
}

impl Default for EvmRpcConfig {
    fn default() -> Self {
        Self {
            endpoints: BTreeMap::new(),
            request_timeout_ms: 30_000,
            connect_timeout_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct SolanaConfig {
    /// Disable for endpoints where historical status batching is unsuitable.
    #[serde(
        default = "default_status_batching_enabled",
        deserialize_with = "deserialize_boolean"
    )]
    pub status_batching_enabled: bool,
    /// How long to collect status queries for a partial batch (1–25 ms).
    #[serde(
        default,
        rename = "status_batch_window_ms",
        deserialize_with = "deserialize_status_window"
    )]
    pub status_batch_window: StatusBatchWindow,
    pub devnet: SolanRpcConfigData,
    pub mainnet: SolanRpcConfigData,
    #[serde(default = "default_local_rpc_config")]
    pub local: SolanRpcConfigData,
}

fn default_status_batching_enabled() -> bool {
    true
}

fn deserialize_boolean<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Boolean {
        Value(bool),
        Text(String),
    }
    match Boolean::deserialize(deserializer)? {
        Boolean::Value(value) => Ok(value),
        Boolean::Text(value) if value == "true" => Ok(true),
        Boolean::Text(value) if value == "false" => Ok(false),
        _ => Err(serde::de::Error::custom("expected true or false")),
    }
}

fn default_local_rpc_config() -> SolanRpcConfigData {
    SolanRpcConfigData {
        http_url: "http://127.0.0.1:8899".to_string(),
        ws_url: "ws://127.0.0.1:8900".to_string(),
        leader_routing: false,
    }
}

#[derive(Clone, Deserialize)]
pub struct SolanRpcConfigData {
    pub http_url: String,
    pub ws_url: String,
    /// Also send preflighted, signed bytes to verified Solana leaders over QUIC.
    #[serde(default, deserialize_with = "deserialize_boolean")]
    pub leader_routing: bool,
}

/// Endpoint URLs can contain credentials in the authority, path or query.
/// Keep debugging the containing EngineConfig safe by default.
macro_rules! private_config {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl std::fmt::Debug for $ty {
                fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.debug_struct(stringify!($ty)).finish_non_exhaustive()
                }
            }
        )+
    };
}

private_config!(RedisConfig, SolanRpcConfigData);

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("log_format", &self.log_format)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct QueueConfig {
    pub webhook_workers: usize,

    pub external_bundler_send_workers: usize,
    pub userop_confirm_workers: usize,
    pub eoa_executor_workers: usize,
    /// Per signer/chain mempool window. Size for RPC account limits and inclusion latency.
    #[serde(
        default = "default_eoa_max_inflight",
        deserialize_with = "deserialize_eoa_max_inflight"
    )]
    pub eoa_max_inflight: u64,
    /// Per signer/chain broadcast tasks, independent of build/sign concurrency.
    #[serde(
        default = "default_eoa_concurrency",
        deserialize_with = "deserialize_eoa_broadcast_concurrency"
    )]
    pub eoa_broadcast_concurrency: usize,
    /// Concurrent validation, gas lookups and signing per EVM worker.
    #[serde(
        default = "default_eoa_concurrency",
        deserialize_with = "deserialize_eoa_preparation_concurrency"
    )]
    pub eoa_preparation_concurrency: usize,
    pub solana_executor_workers: usize,
    /// Base polling interval. A confirmed status with a count may delay
    /// the next check up to 16 seconds before queue and transport delays.
    #[serde(
        default = "default_solana_confirmation_poll_interval_seconds",
        deserialize_with = "deserialize_solana_confirmation_poll_interval_seconds"
    )]
    pub solana_confirmation_poll_interval_seconds: u64,

    pub execution_namespace: Option<String>,

    /// Legacy field for source compatibility. Each queue has its own worker count.
    #[serde(default)]
    pub local_concurrency: usize,
    pub polling_interval_ms: u64,
    pub lease_duration_seconds: u64,

    #[serde(default)]
    pub monitoring: MonitoringConfig,

    #[serde(default = "default_completed_transaction_ttl_seconds")]
    pub completed_transaction_ttl_seconds: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct MonitoringConfig {
    pub eoa_send_degradation_threshold_seconds: u64,
    pub eoa_confirmation_degradation_threshold_seconds: u64,
    pub eoa_stuck_threshold_seconds: u64,
}

impl Default for MonitoringConfig {
    fn default() -> Self {
        Self {
            eoa_send_degradation_threshold_seconds: 10, // 10 seconds
            eoa_confirmation_degradation_threshold_seconds: 120, // 2 minutes
            eoa_stuck_threshold_seconds: 600,           // 10 minutes
        }
    }
}

fn default_completed_transaction_ttl_seconds() -> u64 {
    86400 // 1 day in seconds
}

fn default_solana_confirmation_poll_interval_seconds() -> u64 {
    1
}

/// Parse either YAML integers or the corresponding environment variable.
/// An untagged number rejects booleans and fractions before conversion.
fn config_integer<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Number {
        Integer(u64),
        Text(String),
    }
    match Number::deserialize(deserializer)? {
        Number::Integer(n) => Ok(n),
        Number::Text(s) => s.parse().map_err(serde::de::Error::custom),
    }
}

fn deserialize_status_window<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<StatusBatchWindow, D::Error> {
    StatusBatchWindow::from_millis(config_integer(d)?)
        .ok_or_else(|| serde::de::Error::custom("status_batch_window_ms must be between 1 and 25"))
}

fn queue_number<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
    min: u64,
    max: u64,
    name: &str,
) -> Result<u64, D::Error> {
    let value = config_integer(deserializer)?;
    if !(min..=max).contains(&value) {
        return Err(serde::de::Error::custom(format!(
            "{name} must be between {min} and {max}"
        )));
    }
    Ok(value)
}

fn deserialize_solana_confirmation_poll_interval_seconds<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<u64, D::Error> {
    queue_number(d, 1, 5, "solana_confirmation_poll_interval_seconds")
}

fn default_eoa_concurrency() -> usize {
    32
}

fn deserialize_eoa_preparation_concurrency<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<usize, D::Error> {
    queue_number(d, 1, 128, "eoa_preparation_concurrency").map(|n| n as usize)
}

fn deserialize_eoa_broadcast_concurrency<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<usize, D::Error> {
    queue_number(d, 1, 128, "eoa_broadcast_concurrency").map(|n| n as usize)
}

fn default_eoa_max_inflight() -> u64 {
    50
}

fn deserialize_eoa_max_inflight<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    queue_number(d, 1, 4096, "eoa_max_inflight")
}

impl QueueConfig {
    pub(crate) fn worker_options(&self, local_concurrency: usize) -> twmq::queue::QueueOptions {
        use std::time::Duration;
        twmq::queue::QueueOptions {
            local_concurrency,
            polling_interval: Duration::from_millis(self.polling_interval_ms),
            lease_duration: Duration::from_secs(self.lease_duration_seconds),
            max_failed: 1_000,
            ..Default::default()
        }
    }

    pub(crate) fn validate_retention(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=twmq::queue::QueueOptions::MAX_LEASE_SECONDS)
                .contains(&self.completed_transaction_ttl_seconds),
            "queue.completed_transaction_ttl_seconds must be positive and fit in a Redis expiry"
        );
        Ok(())
    }

    /// Reject non-working queues before opening the journal or serving HTTP.
    /// Maintenance commands do not start workers and can still run offline.
    pub fn validate_workers(&self) -> anyhow::Result<()> {
        self.validate_retention()?;
        for (name, workers) in [
            ("webhook_workers", self.webhook_workers),
            (
                "external_bundler_send_workers",
                self.external_bundler_send_workers,
            ),
            ("userop_confirm_workers", self.userop_confirm_workers),
            ("eoa_executor_workers", self.eoa_executor_workers),
            ("solana_executor_workers", self.solana_executor_workers),
        ] {
            self.worker_options(workers)
                .validate_worker()
                .map_err(|error| {
                    anyhow::anyhow!("Invalid worker settings for queue.{name}. {error}")
                })?;
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize)]
pub struct RedisConfig {
    pub url: String,
}

/// Independent durable state. Ordinary startup never creates a missing ledger.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RecoveryConfig {
    pub journal_path: std::path::PathBuf,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            journal_path: "data/recovery.sqlite".into(),
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub log_format: LogFormat,
    pub diagnostic_access_password: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    Json,
    Pretty,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            port: 3000,
            host: "0.0.0.0".into(),
            log_format: LogFormat::Pretty,
            diagnostic_access_password: None,
        }
    }
}

/// Kept for library callers which expect an infallible configuration loader.
pub fn get_config() -> EngineConfig {
    try_get_config().expect("Failed to load Engine configuration")
}

pub fn try_get_config() -> anyhow::Result<EngineConfig> {
    let directory = env::current_dir()?.join("configuration");
    let environment: Environment = match env::var("APP_ENVIRONMENT") {
        Ok(value) => value.try_into().map_err(|_| {
            anyhow::anyhow!("APP_ENVIRONMENT must be local, development or production")
        })?,
        Err(env::VarError::NotPresent) => Environment::Local,
        Err(_) => anyhow::bail!("Invalid APP_ENVIRONMENT"),
    };
    let overlay = format!("server_{}.yaml", environment.as_str());
    // Parser errors can include raw environment values or lines of YAML
    // containing credentials. Identify the source or setting without them.
    let config = Config::builder()
        .add_source(File::from(directory.join("server_base.yaml")))
        .add_source(File::from(directory.join(&overlay)))
        .add_source(config::Environment::with_prefix("app").separator("__"))
        .build()
        .map_err(|_| {
            anyhow::anyhow!(
                "Check configuration/server_base.yaml, configuration/{overlay} and APP__ overrides"
            )
        })?;
    config.try_deserialize::<EngineConfig>().map_err(|error| {
        use config::ConfigError;
        match error {
            ConfigError::Type { key: Some(key), .. } | ConfigError::At { key: Some(key), .. }
                if key.len() <= 96
                    && key
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.')) =>
            {
                anyhow::anyhow!("Invalid Engine configuration at {key}. Check type and range")
            }
            _ => anyhow::anyhow!(
                "Invalid Engine configuration. Check the required fields and APP__ overrides"
            ),
        }
    })
}

/// The possible runtime environment for our application.
pub enum Environment {
    Local,
    Development,
    Production,
}

impl Environment {
    pub fn as_str(&self) -> &'static str {
        match self {
            Environment::Local => "local",
            Environment::Development => "development",
            Environment::Production => "production",
        }
    }
}

impl TryFrom<String> for Environment {
    type Error = String;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        match s.to_lowercase().as_str() {
            "local" => Ok(Self::Local),
            "development" => Ok(Self::Development),
            "production" => Ok(Self::Production),
            other => Err(format!(
                "{other} is not a supported environment. Use either `local`, `development`, or `production`."
            )),
        }
    }
}

#[cfg(test)]
mod throughput_config_tests {
    use super::*;

    // Exercise the actual production struct and checked-in configuration layer.
    // No Environment source or process environment mutation enters these tests.
    fn configured(
        override_value: Option<(&str, config::Value)>,
    ) -> Result<EngineConfig, config::ConfigError> {
        let mut builder = Config::builder()
            .add_source(File::from_str(
                include_str!("../configuration/server_base.yaml"),
                config::FileFormat::Yaml,
            ))
            .add_source(File::from_str(
                include_str!("../configuration/server_production.yaml"),
                config::FileFormat::Yaml,
            ));
        if let Some((key, value)) = override_value {
            builder = builder.set_override(key, value)?;
        }
        builder.build()?.try_deserialize()
    }

    #[test]
    fn solana_status_batching_can_be_disabled_by_boolean_or_environment_string() {
        assert!(configured(None).unwrap().solana.status_batching_enabled);
        for (value, expected) in [
            (config::Value::from(true), true),
            (config::Value::from(false), false),
            (config::Value::from("true"), true),
            (config::Value::from("false"), false),
        ] {
            let config = configured(Some(("solana.status_batching_enabled", value))).unwrap();
            assert_eq!(config.solana.status_batching_enabled, expected);
        }
        for value in [
            config::Value::from(0u64),
            config::Value::from(1u64),
            config::Value::from("yes"),
            config::Value::from(""),
        ] {
            assert!(configured(Some(("solana.status_batching_enabled", value))).is_err());
        }
    }

    #[test]
    fn leader_routing_is_strict_and_opt_in_per_network() {
        let base = configured(None).unwrap().solana;
        assert!(
            !base.local.leader_routing
                && !base.devnet.leader_routing
                && !base.mainnet.leader_routing
        );
        const KEY: &str = "solana.devnet.leader_routing";
        for value in [config::Value::from(true), config::Value::from("true")] {
            let cfg = configured(Some((KEY, value))).unwrap().solana;
            assert!(
                cfg.devnet.leader_routing
                    && !cfg.mainnet.leader_routing
                    && !cfg.local.leader_routing
            );
        }
        for value in ["1", "yes", "", "TRUE"] {
            assert!(configured(Some((KEY, value.into()))).is_err());
        }
    }

    #[test]
    fn solana_history_window_is_bounded_for_yaml_and_environment() {
        const KEY: &str = "solana.status_batch_window_ms";
        let default = configured(None).unwrap().solana.status_batch_window;
        assert_eq!(default, StatusBatchWindow::default());
        assert_eq!(default.duration(), std::time::Duration::from_millis(5));
        for n in 1..=25u64 {
            for value in [config::Value::from(n), config::Value::from(n.to_string())] {
                let actual = configured(Some((KEY, value)))
                    .unwrap()
                    .solana
                    .status_batch_window;
                assert_eq!(actual.duration(), std::time::Duration::from_millis(n));
            }
        }
        for value in [
            config::Value::from(true),
            config::Value::from(1.5f64),
            config::Value::from(0u64),
            config::Value::from(26u64),
            config::Value::from("18446744073709551616"),
            config::Value::from("25ms"),
            config::Value::from("-1"),
            config::Value::from(""),
        ] {
            assert!(configured(Some((KEY, value))).is_err());
        }
    }

    #[test]
    fn inflight_window_accepts_environment_values_but_rejects_unsafe_bounds() {
        assert_eq!(configured(None).unwrap().queue.eoa_max_inflight, 50);
        for value in [config::Value::from(1024u64), config::Value::from("1024")] {
            let config = configured(Some(("queue.eoa_max_inflight", value))).unwrap();
            assert_eq!(config.queue.eoa_max_inflight, 1024);
        }
        for value in [
            config::Value::from(0u64),
            config::Value::from(4097u64),
            config::Value::from(-1i64),
            config::Value::from(1.5f64),
            config::Value::from(true),
            config::Value::from("1e3"),
        ] {
            assert!(configured(Some(("queue.eoa_max_inflight", value))).is_err());
        }
    }

    #[test]
    fn independent_eoa_concurrency_limits_include_defaults_and_validate_production_config() {
        assert_eq!(
            configured(None).unwrap().queue.eoa_preparation_concurrency,
            32
        );
        assert_eq!(
            configured(None).unwrap().queue.eoa_broadcast_concurrency,
            32
        );
        for expected in [1u64, 32, 64, 128] {
            for value in [
                config::Value::from(expected),
                config::Value::from(expected.to_string()),
            ] {
                let prepared =
                    configured(Some(("queue.eoa_preparation_concurrency", value.clone()))).unwrap();
                assert_eq!(
                    prepared.queue.eoa_preparation_concurrency,
                    expected as usize
                );
                assert_eq!(prepared.queue.eoa_broadcast_concurrency, 32);
                assert_eq!(prepared.queue.eoa_max_inflight, 50);
                let config = configured(Some(("queue.eoa_broadcast_concurrency", value))).unwrap();
                assert_eq!(config.queue.eoa_broadcast_concurrency, expected as usize);
                assert_eq!(config.queue.eoa_preparation_concurrency, 32);
                // This override must not enlarge the separate nonce window.
                assert_eq!(config.queue.eoa_max_inflight, 50);
            }
        }
        for value in [
            config::Value::from(0u64),
            config::Value::from(129u64),
            config::Value::from("0"),
            config::Value::from("129"),
            config::Value::from(-1i64),
            config::Value::from(1.5f64),
            config::Value::from(true),
            config::Value::from("32.0"),
            config::Value::from("1e2"),
            config::Value::from(""),
        ] {
            assert!(
                configured(Some(("queue.eoa_preparation_concurrency", value.clone()))).is_err()
            );
            assert!(configured(Some(("queue.eoa_broadcast_concurrency", value))).is_err());
        }
    }

    #[test]
    fn whole_second_polling_preserves_default_and_rejects_unbounded_or_fractional_input() {
        assert_eq!(
            configured(None)
                .unwrap()
                .queue
                .solana_confirmation_poll_interval_seconds,
            1
        );
        for value in [config::Value::from(2u64), config::Value::from("2")] {
            let config = configured(Some((
                "queue.solana_confirmation_poll_interval_seconds",
                value,
            )))
            .unwrap();
            assert_eq!(config.queue.solana_confirmation_poll_interval_seconds, 2);
        }
        for value in [
            config::Value::from(0u64),
            config::Value::from(6u64),
            config::Value::from(-1i64),
            config::Value::from(1.5f64),
            config::Value::from(true),
            config::Value::from("2.0"),
        ] {
            assert!(
                configured(Some((
                    "queue.solana_confirmation_poll_interval_seconds",
                    value
                )))
                .is_err()
            );
        }
    }

    #[test]
    fn configuration_debug_does_not_reveal_credentials_or_private_endpoints() {
        let mut config = configured(None).unwrap();
        const SECRET: &str = "value-must-stay-private";
        config.redis.url = SECRET.into();
        config.server.diagnostic_access_password = Some(SECRET.into());
        config.solana.devnet.http_url = SECRET.into();
        assert!(!format!("{config:?}").contains(SECRET));
    }
}
