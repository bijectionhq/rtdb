//! The single root-parsed observability configuration (`ObservabilityConfig`) (Pass G item 4).
//! The production effects are [`rtdb_effects::system::SystemEffects`].

use std::path::PathBuf;

use rtdb_value::error::{Anomaly, Result};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

/// Single root-parsed observability and logging configuration replacing scattered library environment reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObservabilityConfig {
    pub arrow_flow_sample_every: Option<u64>,
    pub point_trace_path: Option<PathBuf>,
    pub write_path_databases: Vec<String>,
    pub log_level: String,
    pub log_format: LogFormat,
}

impl ObservabilityConfig {
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let arrow_flow_sample_every = match lookup("RTDB_ARROW_FLOW_SAMPLE_EVERY") {
            Some(raw) if !raw.trim().is_empty() => {
                let parsed = raw.trim().parse::<u64>().map_err(|_| {
                    Anomaly::incorrect(
                        "rtdb.host/invalid-config",
                        format!("RTDB_ARROW_FLOW_SAMPLE_EVERY must be a positive integer: {raw}"),
                    )
                })?;
                if parsed == 0 {
                    None
                } else {
                    Some(parsed)
                }
            }
            _ => None,
        };
        let point_trace_path = lookup("RTDB_POINT_TRACE_PATH")
            .filter(|value| !value.trim().is_empty())
            .map(PathBuf::from);
        let write_path_databases = lookup("RTDB_WRITE_PATH_DATABASES")
            .map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let log_level = lookup("RTDB_LOG_LEVEL")
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| "info".into());
        let log_format = match lookup("RTDB_LOG_FORMAT").as_deref().map(str::trim) {
            Some("json" | "JSON") => LogFormat::Json,
            _ => LogFormat::Text,
        };
        Ok(Self {
            arrow_flow_sample_every,
            point_trace_path,
            write_path_databases,
            log_level,
            log_format,
        })
    }
}

/// Reads the process environment at the root boundary, skipping non-UTF-8 entries.
pub fn process_environment() -> impl Iterator<Item = (String, String)> {
    std::env::vars_os().filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)))
}

/// Installs the process-wide `tracing` subscriber at the root boundary.
pub fn install_logging(
    config: rtdb_metrics::logging::LogConfig,
    output: rtdb_metrics::logging::LogOutput,
) -> Result<()> {
    tracing::subscriber::set_global_default(rtdb_metrics::logging::build_subscriber(config, output))
        .map_err(|error| Anomaly::fault("rtdb.logging/installed", format!("A log subscriber is already installed: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observability_config_parses_generic_fields_without_reading_process_env() {
        let config = ObservabilityConfig::from_lookup(|key| match key {
            "RTDB_ARROW_FLOW_SAMPLE_EVERY" => Some("64".into()),
            "RTDB_POINT_TRACE_PATH" => Some("/tmp/points.jsonl".into()),
            "RTDB_WRITE_PATH_DATABASES" => Some("alpha, beta ,".into()),
            "RTDB_LOG_LEVEL" => Some("debug".into()),
            "RTDB_LOG_FORMAT" => Some("json".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(config.arrow_flow_sample_every, Some(64));
        assert_eq!(config.point_trace_path, Some(PathBuf::from("/tmp/points.jsonl")));
        assert_eq!(config.write_path_databases, vec!["alpha", "beta"]);
        assert_eq!(config.log_level, "debug");
        assert_eq!(config.log_format, LogFormat::Json);
    }
}
