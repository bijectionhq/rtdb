//! The process's `tracing` subscriber, configured from module-path targets.

use std::fmt::{self, Write as _};
use std::io::Write;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use chrono::{DateTime, Local, Utc};
use bijection_effects::WallClock;
use rtdb_value::error::{Anomaly, Result};
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber, span};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LogFormat { Text, Json }

/// Where log lines go: upstream writes to stdout, which a command that reserves stdout for its own output cannot share.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOutput { Stdout, Stderr }

mod template;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod logging_step;
use logging_step::{self as step, LevelScope, LineForm, Setting, TargetForm};
pub(crate) use template::{DEFAULT_TEMPLATE_URI, JsonTemplate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogConfig { format: LogFormat, json_template: JsonTemplate, levels: LogLevels }

#[derive(Clone, Debug, PartialEq, Eq)]
struct LogLevels {
    /// Loggers that are not RTDB's own, the counterpart of the dependency loggers upstream's `log4j2.xml` quietens.
    root: LevelFilter,
    /// Longest name first, so that the first prefix match is the most specific logger.
    loggers: Vec<(String, LevelFilter)>,
}
impl LogLevels {
    /// The configured logger that best matches `logger`, as its name's length and level.
    fn configured(&self, logger: &str) -> Option<(usize, LevelFilter)> {
        self.loggers.iter()
            .find(|(name, _)| step::holds_for(name.as_bytes(), logger.as_bytes()))
            .map(|(name, level)| (name.len(), *level))
    }
    /// The level of a target named `logger`.
    fn level(&self, logger: &str) -> LevelFilter {
        self.configured(logger).map_or(self.root, |(_, level)| level)
    }
    fn set(&mut self, logger: String, level: LevelFilter) {
        self.loggers.retain(|(name, _)| *name != logger);
        self.loggers.push((logger, level));
        self.loggers.sort_by(|(left, _), (right, _)| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
    }
    fn most_verbose(&self) -> LevelFilter { self.loggers.iter().map(|(_, level)| *level).fold(self.root, LevelFilter::max) }
}

impl LogConfig {
    /// Reads every `RTDB_LOGGING_LEVEL[_NS]` variable, `RTDB_LOG_FORMAT` and `RTDB_LOG_JSON_TEMPLATE`,
    /// failing on an unrecognized level, format, or template.
    pub fn from_environment(variables: impl IntoIterator<Item = (String, String)>) -> Result<Self> {
        let mut levels = LogLevels { root: LevelFilter::WARN, loggers: vec![("rtdb".into(), LevelFilter::INFO)] };
        let mut format = LogFormat::Text;
        let mut template_uri = None;
        for (name, value) in variables {
            apply_setting(&mut levels, &mut format, &mut template_uri, name, value)?;
        }
        let json_template = JsonTemplate::load(step::template_uri(template_uri.as_deref(), DEFAULT_TEMPLATE_URI))?;
        Ok(Self { format, json_template, levels })
    }
    pub(crate) fn format(&self) -> LogFormat { self.format }
    pub(crate) fn json_template(&self) -> &JsonTemplate { &self.json_template }
    /// Whether an event from `target` at `level` would be written.
    pub(crate) fn enabled(&self, target: &str, level: Level) -> bool { level <= self.levels.level(&logger_name(target)) }
}

fn apply_setting(
    levels: &mut LogLevels, format: &mut LogFormat, template: &mut Option<String>, name: String, value: String,
) -> Result<()> {
    let logger = logger_of_variable(&name);
    match step::setting(name == "RTDB_LOG_JSON_TEMPLATE", value.is_empty(), name == "RTDB_LOG_FORMAT", logger.is_some()) {
        Setting::Template => *template = Some(value),
        Setting::Format => *format = parse_format(&value)?,
        Setting::Level => if let Some(logger) = logger { levels.set(logger, parse_level(&name, &value)?); },
        Setting::Nothing => {}
    }
    Ok(())
}

/// `rtdb_logging_level(?:_([a-z\-]+(?:_[a-z\-]+)*))?`, matched against the lower-cased variable name.
fn logger_of_variable(name: &str) -> Option<String> {
    let name = name.to_ascii_lowercase();
    let rest = name.strip_prefix("rtdb_logging_level")?;
    match step::level_scope(rest.as_bytes()) {
        LevelScope::All => Some("rtdb".into()),
        LevelScope::Named => named_logger(rest.strip_prefix('_')?),
        LevelScope::Unknown => None,
    }
}

fn named_logger(components: &str) -> Option<String> {
    let components = components.split('_').collect::<Vec<_>>();
    components.iter().all(|component| step::is_component(component.as_bytes()))
        .then(|| std::iter::once("rtdb").chain(components.iter().copied()).collect::<Vec<_>>().join("."))
}

fn parse_format(value: &str) -> Result<LogFormat> {
    match step::line_form(value.as_bytes()) {
        Some(LineForm::Text) => Ok(LogFormat::Text),
        Some(LineForm::Json) => Ok(LogFormat::Json),
        None => Err(Anomaly::from_code(crate::errors::FORMAT, format!("RTDB_LOG_FORMAT must be text or json, not {value:?}"))),
    }
}

/// log4j2's level names, case-insensitively; FATAL has no `tracing` counterpart and maps to ERROR, as ALL does to TRACE.
fn parse_level(variable: &str, value: &str) -> Result<LevelFilter> {
    step::level_filter(&value.to_ascii_uppercase(), (
        LevelFilter::OFF, LevelFilter::ERROR, LevelFilter::WARN, LevelFilter::INFO, LevelFilter::DEBUG, LevelFilter::TRACE,
    )).ok_or_else(|| Anomaly::from_code(crate::errors::LEVEL, format!("{variable} names no log level: {value:?}")))
}

/// `rtdb_unit_store::disk_cache` becomes `rtdb.unit-store.disk-cache`, and the `rtdb` binary's own target `rtdb`.
pub(crate) fn logger_name(target: &str) -> String {
    let rest = target.strip_prefix("rtdb");
    let path = match step::target_form(rest.map(str::as_bytes)) {
        TargetForm::Root => Some(""),
        TargetForm::Module => rest,
        TargetForm::Crate => rest.and_then(|rest| rest.strip_prefix('_')),
        TargetForm::Foreign => None,
    };
    path.map_or_else(|| target.replace("::", "."), rtdb_logger)
}

/// The logger of the module path `path` of RTDB.
fn rtdb_logger(path: &str) -> String {
    let mut name = String::from("rtdb");
    for component in path.split("::").filter(|component| !component.is_empty()) {
        name.push('.');
        name.extend(component.chars().map(step::logger_char));
    }
    name
}

/// The target of the lines that a person has to read. RTDB's alert rules watch their number, so they are written at `ERROR`
/// under every configuration. A line of this target below `ERROR` is only a note.
const INCIDENT_TARGET: &str = "rtdb::incident";

/// The incident lines that this process wrote, whichever part of it wrote them.
static INCIDENT_LINES: AtomicU64 = AtomicU64::new(0);

pub(crate) fn incident_lines() -> u64 { INCIDENT_LINES.load(Ordering::Relaxed) }

fn is_incident(metadata: &Metadata<'_>) -> bool {
    step::is_incident(metadata.is_event(), metadata.target() == INCIDENT_TARGET, *metadata.level() == Level::ERROR)
}

enum Sink { Stdout, Stderr, #[cfg(test)] Buffer(Arc<parking_lot::Mutex<Vec<u8>>>) }
impl Sink {
    fn write(&self, line: &[u8]) {
        let _ = match self {
            Self::Stdout => std::io::stdout().lock().write_all(line),
            Self::Stderr => std::io::stderr().lock().write_all(line),
            #[cfg(test)]
            Self::Buffer(buffer) => { buffer.lock().extend_from_slice(line); Ok(()) }
        };
    }
}

/// Writes one line per enabled event and records no spans.
struct Logger { config: LogConfig, sink: Sink, wall: Arc<dyn WallClock>, inserted: AtomicU64 }
impl Logger {
    fn new(config: LogConfig, sink: Sink, wall: Arc<dyn WallClock>) -> Self { Self { config, sink, wall, inserted: AtomicU64::new(0) } }

    fn now(&self) -> DateTime<Utc> { DateTime::from_timestamp_micros(self.wall.now().as_micros()).unwrap_or_default() }

    fn line(&self, event: &Event<'_>) -> String {
        let metadata = event.metadata();
        let mut fields = Fields::default();
        event.record(&mut fields);
        let logger = logger_name(metadata.target());
        let mut line = match self.config.format {
            LogFormat::Text => text_line(self.now(), metadata, &logger, &fields),
            LogFormat::Json => self.json_line(metadata, &logger, &fields),
        };
        line.push('\n');
        line
    }

    fn json_line(&self, metadata: &Metadata<'_>, logger: &str, fields: &Fields) -> String {
        let thread = std::thread::current().name().unwrap_or("unnamed").to_owned();
        let template = &self.config.json_template;
        let counter = if template.uses_counter() { self.inserted.fetch_add(1, Ordering::Relaxed) } else { 0 };
        template.render(&template::Event {
            timestamp: self.now(), level: *metadata.level(), logger, message: &fields.message, thread: &thread,
            context: &fields.context, file: metadata.file(), line: metadata.line(), module: metadata.module_path(), counter,
        }).to_string()
    }
}

fn text_line(now: DateTime<Utc>, metadata: &Metadata<'_>, logger: &str, fields: &Fields) -> String {
    let mut line = format!("{} | {:<5} {logger} | {}", now.with_timezone(&Local).format("%H:%M:%S"), metadata.level().as_str(), fields.message);
    for (name, value) in &fields.context { let _ = write!(line, " {name}={value}"); }
    line
}

impl Subscriber for Logger {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) { Interest::always() } else { Interest::never() }
    }
    fn max_level_hint(&self) -> Option<LevelFilter> { Some(self.config.levels.most_verbose().max(LevelFilter::ERROR)) }
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        step::is_written(is_incident(metadata), metadata.is_event(), self.config.enabled(metadata.target(), *metadata.level()))
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id { span::Id::from_u64(1) }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        if is_incident(event.metadata()) { INCIDENT_LINES.fetch_add(1, Ordering::Relaxed); }
        self.sink.write(self.line(event).as_bytes());
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

#[derive(Default)]
struct Fields { message: String, context: Vec<(&'static str, String)> }
impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" { self.message.push_str(value); } else { self.context.push((field.name(), value.to_owned())); }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" { let _ = write!(self.message, "{value:?}"); } else { self.context.push((field.name(), format!("{value:?}"))); }
    }
}

/// Builds a `tracing` subscriber for the root process to install. `wall` dates its lines.
pub fn build_subscriber(config: LogConfig, output: LogOutput, wall: Arc<dyn WallClock>) -> impl Subscriber + Send + Sync + 'static {
    let sink = match output { LogOutput::Stdout => Sink::Stdout, LogOutput::Stderr => Sink::Stderr };
    Logger::new(config, sink, wall)
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;
    use super::*;

    fn config(variables: &[(&str, &str)]) -> Result<LogConfig> {
        LogConfig::from_environment(variables.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())))
    }
    fn capture(config: LogConfig, emit: impl FnOnce()) -> String {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        tracing::subscriber::with_default(Logger::new(config, Sink::Buffer(Arc::clone(&buffer)), rtdb_effects::system::wall()), emit);
        let bytes = buffer.lock().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn targets_are_named_under_the_rtdb_logger_hierarchy() {
        assert_eq!(logger_name("rtdb_unit_store::disk_cache"), "rtdb.unit-store.disk-cache");
        assert_eq!(logger_name("rtdb_multi"), "rtdb.multi");
        assert_eq!(logger_name("rtdb"), "rtdb");
        assert_eq!(logger_name("rtdb::follower_process"), "rtdb.follower-process");
        assert_eq!(logger_name("aws_config::profile"), "aws_config.profile");
        assert_eq!(logger_name("rtdbx::thing"), "rtdbx.thing");
    }

    #[test]
    fn rtdb_environment_variables_set_levels_by_logger() {
        let defaults = config(&[]).unwrap();
        assert_eq!(defaults.format(), LogFormat::Text);
        assert!(defaults.enabled("rtdb_unit_store::disk_cache", Level::INFO));
        assert!(!defaults.enabled("rtdb_unit_store::disk_cache", Level::DEBUG));
        assert!(!defaults.enabled("hyper::client", Level::INFO));
        assert!(defaults.enabled("hyper::client", Level::WARN));

        let configured = config(&[("RTDB_LOGGING_LEVEL", "warn"), ("RTDB_LOGGING_LEVEL_UNIT-STORE", "debug"), ("rtdb_logging_level_unit-store_disk-cache", "OFF"), ("RTDB_LOG_FORMAT", "json")]).unwrap();
        assert_eq!(configured.format(), LogFormat::Json);
        assert!(!configured.enabled("rtdb_node::database", Level::INFO));
        assert!(configured.enabled("rtdb_node::database", Level::WARN));
        assert!(configured.enabled("rtdb_unit_store::remote", Level::DEBUG));
        assert!(!configured.enabled("rtdb_unit_store::disk_cache", Level::ERROR));
        assert!(!configured.enabled("rtdb_unit_storex", Level::DEBUG), "a prefix only matches whole components");
        assert!(config(&[("RTDB_LOGGING_LEVEL_NODE_9", "debug")]).unwrap().enabled("rtdb_node", Level::INFO), "names outside the logger pattern are ignored");
    }

    #[test]
    fn invalid_levels_and_formats_are_refused() {
        assert_eq!(config(&[("RTDB_LOGGING_LEVEL", "verbose")]).unwrap_err().code.name, "rtdb.logging/level");
        assert_eq!(config(&[("RTDB_LOG_FORMAT", "yaml")]).unwrap_err().code.name, "rtdb.logging/format");
    }

    #[test]
    fn json_templates_are_bundled_or_read_from_a_file() {
        assert_eq!(config(&[]).unwrap().json_template().uri(), DEFAULT_TEMPLATE_URI);
        assert_eq!(config(&[("RTDB_LOG_JSON_TEMPLATE", "")]).unwrap().json_template().uri(), DEFAULT_TEMPLATE_URI);
        let refused = config(&[("RTDB_LOG_JSON_TEMPLATE", "file:///nonexistent/rtdb/layout.json")]).unwrap_err();
        assert_eq!(refused.code.name, "rtdb.logging/json-template");

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("layout.json");
        std::fs::write(&path, r#"{"lvl": {"$resolver": "level", "field": "name"}, "msg": {"$resolver": "message"}, "app": "rtdb"}"#).unwrap();
        let uri = format!("file://{}", path.display());
        let output = capture(config(&[("RTDB_LOG_FORMAT", "json"), ("RTDB_LOG_JSON_TEMPLATE", uri.as_str())]).unwrap(), || {
            tracing::warn!(target: "rtdb_node::database", "Slow");
        });
        assert_eq!(output, "{\"lvl\":\"WARN\",\"msg\":\"Slow\",\"app\":\"rtdb\"}\n");
    }

    #[test]
    fn module_path_loggers_match_by_most_specific_prefix() {
        let configured = config(&[("RTDB_LOGGING_LEVEL_TX", "debug"), ("RTDB_LOGGING_LEVEL_TX_TRANSACT", "error")]).unwrap();
        assert!(!configured.enabled("rtdb_tx::transact", Level::WARN));
        assert!(configured.enabled("rtdb_tx::transact", Level::ERROR));
        assert!(configured.enabled("rtdb_tx::resolver", Level::DEBUG));
    }

    #[test]
    fn text_lines_follow_rtdb_pattern_and_respect_levels() {
        let output = capture(config(&[]).unwrap(), || {
            tracing::warn!(target: "rtdb_unit_store::disk_cache", path = "/tmp/x", "Disk cache eviction failed");
            tracing::debug!(target: "rtdb_unit_store::disk_cache", "not written");
            tracing::info!(target: "hyper::client", "not written either");
        });
        let lines = output.lines().collect::<Vec<_>>();
        assert_eq!(lines.len(), 1, "{output}");
        let (time, rest) = lines[0].split_once(" | ").unwrap();
        assert_eq!(time.len(), 8);
        assert_eq!(rest, "WARN  rtdb.unit-store.disk-cache | Disk cache eviction failed path=/tmp/x");
    }

    #[test]
    fn an_incident_is_written_and_counted_at_every_configured_level() {
        for level in ["OFF", "error", "trace"] {
            let before = incident_lines();
            let output = capture(config(&[("RTDB_LOGGING_LEVEL", level), ("RTDB_LOGGING_LEVEL_INCIDENT", level)]).unwrap(), || {
                tracing::error!(target: "rtdb::incident", database = "orders", "A fork attach is unfinished");
            });
            assert!(output.contains("A fork attach is unfinished"), "{level}: {output}");
            assert!(incident_lines() > before);
        }
        let output = capture(config(&[("RTDB_LOGGING_LEVEL", "OFF")]).unwrap(), || {
            tracing::warn!(target: "rtdb::incident", "one failed attempt");
            tracing::error!(target: "rtdb_node::database", "an error that is no incident");
        });
        assert_eq!(output, "");
    }

    #[test]
    fn json_lines_carry_layout_fields() {
        let output = capture(config(&[("RTDB_LOG_FORMAT", "json")]).unwrap(), || {
            tracing::error!(target: "rtdb_node::database", database = "rtdb", "Custody reconciliation failed");
        });
        let line: serde_json::Value = serde_json::from_str(output.trim_end()).unwrap();
        assert_eq!(line["level"], "ERROR");
        assert_eq!(line["logger"], "rtdb.node.database");
        assert_eq!(line["message"], "Custody reconciliation failed");
        assert_eq!(line["context"]["database"], "rtdb");
        assert!(line["timestamp"].as_str().unwrap().ends_with('Z'));
        assert!(line["thread"].is_string());
    }
}
