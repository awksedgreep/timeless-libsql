use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use timeless_api_common::{server_build_identity, AuthConfig};
use timeless_metrics_api::{run, Config, OtelTracesConfig, PromQueryLimits};
const USAGE: &str = "usage: timeless-metrics-api <libtimeless_ext.so> <database> [listen-address]";

#[tokio::main]
async fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(extension_path) = args.next() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    if extension_path == "--version" {
        if args.next().is_some() {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
        println!("{}", server_build_identity("metrics"));
        return ExitCode::SUCCESS;
    }
    let Some(database_path) = args.next() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let listen: SocketAddr = match args
        .next()
        .unwrap_or_else(|| "127.0.0.1:19439".to_string())
        .parse()
    {
        Ok(listen) => listen,
        Err(error) => {
            eprintln!("invalid listen address: {error}");
            return ExitCode::from(2);
        }
    };
    if args.next().is_some() {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }

    let auth = match AuthConfig::from_env("metrics") {
        Ok(auth) => auth,
        Err(error) => return usage_error(error),
    };
    if auth.is_open() {
        eprintln!(
            "WARNING: timeless-metrics-api starting with authentication DISABLED: \
             ingest, query, and admin routes are open to whoever can reach the listener. \
             Set TIMELESS_AUTH_MODE=required with TIMELESS_AUTH_POLICY_FILE (and \
             optionally TIMELESS_ADMIN_KEY) to lock it down."
        );
    }
    if let Some(warning) =
        timeless_api_common::copy_on_write_warning(std::path::Path::new(&database_path))
    {
        eprintln!("WARNING: timeless-metrics-api: {warning}");
    }

    let defaults = Config::default();
    let reader_connections = match positive_usize_from_env(
        "TIMELESS_METRICS_READER_CONNECTIONS",
        defaults.reader_connections,
    ) {
        Ok(value) => value,
        Err(error) => return usage_error(error),
    };
    let command_queue_batches = match positive_usize_from_env(
        "TIMELESS_METRICS_COMMAND_QUEUE_BATCHES",
        defaults.command_queue_batches,
    ) {
        Ok(value) => value,
        Err(error) => return usage_error(error),
    };
    let queue_bytes =
        match positive_usize_from_env("TIMELESS_METRICS_QUEUE_BYTES", defaults.queue_bytes) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        };
    let flush_interval = match interval_from_env(
        "TIMELESS_METRICS_FLUSH_INTERVAL_SECS",
        defaults.flush_interval,
    ) {
        Ok(value) => value,
        Err(error) => return usage_error(error),
    };
    let compact_interval = match interval_from_env(
        "TIMELESS_METRICS_COMPACT_INTERVAL_SECS",
        defaults.compact_interval,
    ) {
        Ok(value) => value,
        Err(error) => return usage_error(error),
    };
    let retention_interval = match interval_from_env(
        "TIMELESS_METRICS_RETENTION_INTERVAL_SECS",
        defaults.retention_interval,
    ) {
        Ok(value) => value,
        Err(error) => return usage_error(error),
    };
    let raw_retention = match std::env::var("TIMELESS_METRICS_RAW_RETENTION_SECS") {
        Ok(value) => match parse_raw_retention(&value) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        Err(std::env::VarError::NotPresent) => defaults.raw_retention,
        Err(error) => {
            return usage_error(format!("read TIMELESS_METRICS_RAW_RETENTION_SECS: {error}"))
        }
    };
    let rollups = match rollups_from_env("TIMELESS_METRICS_ROLLUPS", defaults.rollups.as_deref()) {
        Ok(value) => value,
        Err(error) => return usage_error(error),
    };
    let otel_traces =
        match OtelTracesConfig::from_env("TIMELESS_METRICS_OTEL_TRACES", &defaults.otel_traces) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        };
    let prom_query_limits = PromQueryLimits {
        max_points_per_series: match positive_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_POINTS_PER_SERIES",
            defaults.prom_query_limits.max_points_per_series,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        max_result_points: match positive_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_RESULT_POINTS",
            defaults.prom_query_limits.max_result_points,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        max_work_points: match positive_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_WORK_POINTS",
            defaults.prom_query_limits.max_work_points,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        max_storage_points: match positive_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_STORAGE_POINTS",
            defaults.prom_query_limits.max_storage_points,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        max_catalog_series: match non_negative_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_CATALOG_SERIES",
            defaults.prom_query_limits.max_catalog_series,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        max_catalog_bytes: match non_negative_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_CATALOG_BYTES",
            defaults.prom_query_limits.max_catalog_bytes,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        max_response_bytes: match positive_usize_from_env(
            "TIMELESS_METRICS_PROMQL_MAX_RESPONSE_BYTES",
            defaults.prom_query_limits.max_response_bytes,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        default_subquery_step: match duration_millis_from_env(
            "TIMELESS_METRICS_PROMQL_DEFAULT_SUBQUERY_STEP_MS",
            defaults.prom_query_limits.default_subquery_step,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
        deadline: match duration_millis_from_env(
            "TIMELESS_METRICS_PROMQL_DEADLINE_MS",
            defaults.prom_query_limits.deadline,
        ) {
            Ok(value) => value,
            Err(error) => return usage_error(error),
        },
    };

    let config = Config {
        extension_path: PathBuf::from(extension_path),
        database_path: PathBuf::from(database_path),
        listen,
        reader_connections,
        command_queue_batches,
        queue_bytes,
        flush_interval,
        compact_interval,
        retention_interval,
        raw_retention,
        rollups,
        otel_traces,
        prom_query_limits,
        auth,
    };

    match run(config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("timeless-metrics-api: {error}");
            ExitCode::FAILURE
        }
    }
}

fn usage_error(error: String) -> ExitCode {
    eprintln!("{error}");
    ExitCode::from(2)
}

fn parse_raw_retention(value: &str) -> Result<Duration, String> {
    let seconds = value.parse::<u64>().map_err(|_| {
        "TIMELESS_METRICS_RAW_RETENTION_SECS must be a non-negative integer (0 disables wall-clock expiry)".to_owned()
    })?;
    if seconds > i64::MAX as u64 {
        return Err("TIMELESS_METRICS_RAW_RETENTION_SECS exceeds i64::MAX seconds".into());
    }
    Ok(Duration::from_secs(seconds))
}

fn positive_usize_from_env(name: &str, default: usize) -> Result<usize, String> {
    let value = match std::env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(default),
        Err(error) => return Err(format!("read {name}: {error}")),
    };
    let value = value
        .parse::<usize>()
        .map_err(|error| format!("invalid {name}={value:?}: {error}"))?;
    if value == 0 {
        return Err(format!("{name} must be positive"));
    }
    Ok(value)
}

/// Like [`positive_usize_from_env`] but accepts `0`, which the catalog
/// settings read as "no ceiling".
fn non_negative_usize_from_env(name: &str, default: usize) -> Result<usize, String> {
    let value = match std::env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(default),
        Err(error) => return Err(format!("read {name}: {error}")),
    };
    value
        .parse::<usize>()
        .map_err(|error| format!("invalid {name}={value:?}: {error}"))
}

fn interval_from_env(name: &str, default: Duration) -> Result<Duration, String> {
    let value = match std::env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(default),
        Err(error) => return Err(format!("read {name}: {error}")),
    };
    let seconds = value
        .parse::<u64>()
        .map_err(|error| format!("invalid {name}={value:?}: {error}"))?;
    if seconds == 0 {
        return Err(format!("{name} must be positive"));
    }
    Ok(Duration::from_secs(seconds))
}

fn duration_millis_from_env(name: &str, default: Duration) -> Result<Duration, String> {
    let value = match std::env::var(name) {
        Ok(value) => value,
        Err(std::env::VarError::NotPresent) => return Ok(default),
        Err(error) => return Err(format!("read {name}: {error}")),
    };
    let milliseconds = value
        .parse::<u64>()
        .map_err(|error| format!("invalid {name}={value:?}: {error}"))?;
    if milliseconds == 0 {
        return Err(format!("{name} must be positive"));
    }
    Ok(Duration::from_millis(milliseconds))
}

fn rollups_from_env(name: &str, default: Option<&str>) -> Result<Option<String>, String> {
    match std::env::var(name) {
        Ok(value) => rollups_value(name, &value, default),
        Err(std::env::VarError::NotPresent) => Ok(default.map(str::to_owned)),
        Err(error) => Err(format!("{name} is not valid Unicode: {error}")),
    }
}

fn rollups_value(name: &str, value: &str, default: Option<&str>) -> Result<Option<String>, String> {
    let value = value.trim();
    // Empty is unset: `TIMELESS_METRICS_ROLLUPS=${UNSET}` in a compose file
    // or unit used to mean `none`, which clears every stored rollup (#163).
    // Only an explicit `none` disables rollups.
    if value.is_empty() {
        return Ok(default.map(str::to_owned));
    }
    if value.eq_ignore_ascii_case("none") {
        return Ok(Some("none".to_owned()));
    }
    if !value.chars().all(|character| {
        character.is_ascii_alphanumeric()
            || character.is_ascii_whitespace()
            || matches!(character, '@' | ',')
    }) {
        return Err(format!(
            "{name} must be 'none' or a comma-separated resolution@retention ladder"
        ));
    }
    Ok(Some(value.to_owned()))
}

#[cfg(test)]
mod tests {
    /// An empty value is unset, so the stored ladder stays; only an
    /// explicit `none` disables rollups (#163).
    #[test]
    fn an_empty_rollup_ladder_is_unset_not_none() {
        let name = "TIMELESS_METRICS_ROLLUPS";
        assert_eq!(super::rollups_value(name, "", None), Ok(None));
        assert_eq!(super::rollups_value(name, "  ", None), Ok(None));
        assert_eq!(
            super::rollups_value(name, "", Some("60@7d")),
            Ok(Some("60@7d".to_owned()))
        );
        assert_eq!(
            super::rollups_value(name, "None", None),
            Ok(Some("none".to_owned()))
        );
        assert_eq!(
            super::rollups_value(name, "60@7d,3600@90d", None),
            Ok(Some("60@7d,3600@90d".to_owned()))
        );
    }

    #[test]
    fn raw_retention_is_explicit_and_can_be_disabled() {
        assert_eq!(
            super::parse_raw_retention("0").unwrap(),
            std::time::Duration::ZERO
        );
        assert_eq!(
            super::parse_raw_retention("604800").unwrap().as_secs(),
            604800
        );
        for value in ["", "-1", "1.5", "7d", "18446744073709551615"] {
            assert!(super::parse_raw_retention(value).is_err(), "{value}");
        }
    }

    #[test]
    fn environment_overrides_require_positive_values() {
        assert_eq!(positive_usize_from_env_value("READERS", "4").unwrap(), 4);
        assert_eq!(
            positive_usize_from_env_value("READERS", "0").unwrap_err(),
            "READERS must be positive"
        );
        assert!(positive_usize_from_env_value("READERS", "many")
            .unwrap_err()
            .starts_with("invalid READERS=\"many\":"));
    }

    fn positive_usize_from_env_value(name: &str, value: &str) -> Result<usize, String> {
        let parsed = value
            .parse::<usize>()
            .map_err(|error| format!("invalid {name}={value:?}: {error}"))?;
        if parsed == 0 {
            return Err(format!("{name} must be positive"));
        }
        Ok(parsed)
    }
}
