use std::{fs::File, io::{BufRead, Read}, path::{Path, PathBuf}};
use rtdb_auth::{PasswordHash, Secret};
use rtdb_columnar::MemoryBudget;
use rtdb_format::database::proto::{LocalLog, LocalStorage, database_config::{Log, Storage}};
use rtdb_types::{Anomaly, Result};
use zeroize::Zeroizing;

use crate::config::{ConfigurationEnvironment, NodeConfiguration, ParsedConfiguration, ProcessEnvironment, PgwireSettings, FlightSettings};

mod memory;
pub use memory::{UNKNOWN_MEMORY_LIMIT_BYTES, default_memory_limit_bytes, scaled_memory_limit};

#[cfg(feature = "multi")]
mod admin;
#[cfg(feature = "multi")]
pub use admin::AdminOptions;

pub const ADMIN_HELP: &str = "Usage: rtdb admin create NAME [--incarnation UUID]\n       rtdb admin delete NAME\n\nUse --endpoint URL and --authorization-file PATH, or set RTDB_ADMIN_ENDPOINT and RTDB_ADMIN_AUTHORIZATION_FILE.\n";

pub const HELP: &str = "RTDB\n\nUsage: rtdb --build-info\n       rtdb dev [--data PATH] [--port PORT] [--flight-sql-port PORT] [--memory-limit BYTES]\n       rtdb initialize-standalone --state STAGE --name NAME --id UUID [--memory-limit BYTES]\n       rtdb standalone --state PATH --name NAME --id UUID --certificate PEM --private-key PEM\n                       --password-file FILE --ready-file FILE --parent-stdin [--custody-provider-config FILE] [--memory-limit BYTES]\n       rtdb admin --help\n       rtdb [node|ingest|playground|compactor] [-f FILE] [--memory-limit BYTES]\n       rtdb hash-password [--argon2id|--bcrypt] [PASSWORD]\n\nNode defaults to xtdb.yaml, xtdb.yml or xtdb.edn in the working directory.\nIngest configuration uses YAML.\nDev stores data in .rtdb by default and binds to loopback.\nPlayground accepts --port PORT and --flight-sql-port PORT.\nStartup accepts -Djava.util.Arrays.useLegacyMergeSort=true before or after the command.\nPasswords may be read from standard input.\nFile inspection: read-arrow-file, read-arrow-stream-file, read-hash-trie-file,\n                 read-table-block-file, read-block-file PATH [--memory-limit BYTES].\nInspection output is typed JSON.\nMemory defaults to RTDB_MEMORY_LIMIT_BYTES, else half the available physical or cgroup memory. If both are unknown, it defaults to 1073741824 bytes.\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeMode { Node, Ingest, Playground, Compactor }
#[derive(Clone, Debug)]
pub struct StartOptions { pub mode: NodeMode, pub file: Option<PathBuf>, pub allocation_limit_bytes: usize, pub pgwire_port: i32, pub flight_sql_port: i32, pub object_sort: rtdb_types::ObjectSort }
#[derive(Clone, Debug)]
pub struct DevOptions {
    pub data: PathBuf,
    pub allocation_limit_bytes: usize,
    pgwire_port: i32,
    flight_sql_port: i32,
    object_sort: rtdb_types::ObjectSort,
}

#[derive(Clone, Debug)]
pub enum Command { Help, Version, BuildInfo, Start(StartOptions), Dev(DevOptions), Inspect { kind: crate::inspect::FileKind, path: PathBuf, allocation_limit_bytes: usize },
    InitializeStandalone { target: crate::standalone::Target, allocation_limit_bytes: usize },
    Standalone { launch: crate::standalone::Launch, allocation_limit_bytes: usize },
    AdminHelp,
    #[cfg(feature = "multi")]
    Admin(AdminOptions),
    HashPassword { bcrypt: bool, password: Option<Secret> } }

pub fn parse(arguments: impl IntoIterator<Item = String>, environment: &impl Fn(&str) -> Option<String>) -> Result<Command> {
    let mut arguments = arguments.into_iter().peekable();
    let mut object_sort = rtdb_types::ObjectSort::default();
    while arguments.peek().is_some_and(|argument|argument.starts_with("-D")) {
        object_sort = crate::config::properties::command_property(&arguments.next().expect("peeked property"))?;
    }
    if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::Help); }
    if matches!(arguments.peek().map(String::as_str), Some("--version" | "-V")) { return Ok(Command::Version); }
    if arguments.peek().is_some_and(|argument| argument == "admin") {
        arguments.next();
        if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::AdminHelp); }
        #[cfg(feature = "multi")]
        return Ok(Command::Admin(AdminOptions::parse(arguments, environment)?));
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb.admin/cli", "This binary was built without Multi administration"));
    }
    if arguments.peek().is_some_and(|argument| argument == "native-dependent-custody" || argument == "multi-backup") {
        return Err(rtdb_node::serving::backup_retired());
    }
    if arguments.peek().is_some_and(|argument| argument == "--build-info") {
        arguments.next();
        if arguments.next().is_some() { return Err(invalid("--build-info accepts no arguments")); }
        return Ok(Command::BuildInfo);
    }
    if matches!(arguments.peek().map(String::as_str), Some("initialize-standalone" | "standalone")) {
        let initialize = arguments.next().expect("peeked standalone command") == "initialize-standalone";
        if matches!(arguments.peek().map(String::as_str), Some("-h" | "--help")) { return Ok(Command::Help); }
        return standalone(initialize, arguments, environment);
    }
    let inspection = match arguments.peek().map(String::as_str) {
        Some("read-arrow-file") => Some(crate::inspect::FileKind::ArrowFile),
        Some("read-arrow-stream-file") => Some(crate::inspect::FileKind::ArrowStream),
        Some("read-hash-trie-file") => Some(crate::inspect::FileKind::HashTrie),
        Some("read-table-block-file") => Some(crate::inspect::FileKind::TableBlock),
        Some("read-block-file") => Some(crate::inspect::FileKind::Block),
        _ => None,
    };
    if let Some(kind) = inspection {
        arguments.next();
        let mut path = None;
        let mut allocation_limit_bytes = memory_limit(environment)?;
        while let Some(argument) = arguments.next() {
            match argument.as_str() {
                "-h" | "--help" => return Ok(Command::Help),
                "--memory-limit" => allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
                name if !name.starts_with('-') && path.is_none() => path = Some(PathBuf::from(argument)),
                _ => return Err(invalid("File inspection accepts one path and --memory-limit")),
            }
        }
        let path = path.ok_or_else(|| invalid("File inspection requires a path"))?;
        return Ok(Command::Inspect { kind, path, allocation_limit_bytes });
    }
    if arguments.peek().is_some_and(|argument| argument == "hash-password") {
        arguments.next();
        let mut algorithm = None;
        let mut password = None;
        let mut positional = false;
        for argument in arguments {
            match argument.as_str() {
                "--" if !positional => positional = true,
                "-h" | "--help" if !positional => return Ok(Command::Help),
                "--bcrypt" | "--argon2id" if !positional => {
                    let value = argument == "--bcrypt";
                    if algorithm.is_some_and(|previous| previous != value) { return Err(invalid("Choose one of --argon2id or --bcrypt")); }
                    algorithm = Some(value);
                }
                value if !positional && value.starts_with('-') => return Err(invalid("Unknown hash-password option")),
                _ if password.is_none() => password = Some(Secret::new(argument)),
                _ => return Err(invalid("hash-password accepts one password")),
            }
        }
        return Ok(Command::HashPassword { bcrypt: algorithm.unwrap_or(false), password });
    }
    if arguments.peek().is_some_and(|argument| argument == "dev") {
        arguments.next();
        let mut options = DevOptions {
            data: ".rtdb".into(),
            allocation_limit_bytes: memory_limit(environment)?,
            pgwire_port: 5432,
            flight_sql_port: 3000,
            object_sort,
        };
        while let Some(argument) = arguments.next() {
            match argument.as_str() {
                "-h" | "--help" => return Ok(Command::Help),
                "--data" => {
                    let path = arguments.next().filter(|path| !path.is_empty() && !path.starts_with('-'))
                        .ok_or_else(|| invalid("--data requires a path"))?;
                    options.data = path.into();
                }
                "--port" => options.pgwire_port = port(arguments.next())?,
                "--flight-sql-port" => options.flight_sql_port = port(arguments.next())?,
                "--memory-limit" => options.allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
                name if name.starts_with("-D") => options.object_sort = crate::config::properties::command_property(name)?,
                _ => return Err(invalid(format!("Unknown dev option '{argument}'"))),
            }
        }
        return Ok(Command::Dev(options));
    }
    let mode = match arguments.peek().map(String::as_str) {
        Some("node") => { arguments.next(); NodeMode::Node }
        Some("ingest") => { arguments.next(); NodeMode::Ingest }
        Some("compactor") => { arguments.next(); NodeMode::Compactor }
        Some("playground") => { arguments.next(); NodeMode::Playground }
        None => NodeMode::Node,
        Some(option) if option.starts_with('-') => NodeMode::Node,
        Some(_) => return Err(invalid("Unknown RTDB command")),
    };
    let allocation_limit_bytes = memory_limit(environment)?;
    let mut options = StartOptions { mode, file: None, allocation_limit_bytes, pgwire_port: 5432, flight_sql_port: 3000, object_sort };
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "-f" | "--file" if mode != NodeMode::Playground => options.file = Some(PathBuf::from(arguments.next().ok_or_else(|| invalid("--file requires a path"))?)),
            "--memory-limit" => options.allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
            "-p" | "--port" if mode == NodeMode::Playground => options.pgwire_port = port(arguments.next())?,
            "--flight-sql-port" if mode == NodeMode::Playground => options.flight_sql_port = port(arguments.next())?,
            name if name.starts_with("-D") => options.object_sort = crate::config::properties::command_property(name)?,
            _ => return Err(invalid(format!("Unknown option '{argument}'"))),
        }
    }
    Ok(Command::Start(options))
}

fn standalone(
    initialize: bool,
    mut arguments: impl Iterator<Item = String>,
    environment: &impl Fn(&str) -> Option<String>,
) -> Result<Command> {
    use crate::standalone::{Launch, Target};

    let mut values = std::collections::BTreeMap::new();
    let mut parent_stdin = false;
    while let Some(option) = arguments.next() {
        match option.as_str() {
            "--parent-stdin" if !initialize && !parent_stdin => { parent_stdin = true; continue; }
            "--state" | "--name" | "--id" | "--memory-limit" => (),
            "--certificate" | "--private-key" | "--password-file" | "--ready-file" | "--custody-provider-config"
                if !initialize => (),
            _ => return Err(invalid(format!("Unknown or repeated standalone option '{option}'"))),
        }
        let value = arguments.next().filter(|value| !value.is_empty() && !value.starts_with("--"))
            .ok_or_else(|| invalid(format!("{option} requires a value")))?;
        if values.insert(option.clone(), value).is_some() {
            return Err(invalid(format!("Repeated standalone option '{option}'")));
        }
    }
    let allocation_limit_bytes = match values.remove("--memory-limit") {
        Some(value) => bytes(&value)?,
        None => memory_limit(environment)?,
    };
    let mut required = |key| values.remove(key).ok_or_else(|| invalid(format!("Standalone requires {key}")));
    let raw_id = required("--id")?;
    let id = uuid::Uuid::parse_str(&raw_id).ok().filter(|id| !id.is_nil() && id.to_string() == raw_id)
        .ok_or_else(|| invalid("--id must be a canonical, nonzero UUID"))?;
    let target = Target { state: required("--state")?.into(), name: required("--name")?, id };
    target.validate().map_err(|error| invalid(error.message.unwrap_or_default()))?;
    if initialize {
        return Ok(Command::InitializeStandalone { target, allocation_limit_bytes });
    }
    if !parent_stdin {
        return Err(invalid("Standalone requires --parent-stdin"));
    }
    let launch = Launch {
        target,
        certificate: required("--certificate")?.into(),
        private_key: required("--private-key")?.into(),
        password_file: required("--password-file")?.into(),
        ready_file: required("--ready-file")?.into(),
        custody_provider_config: values.remove("--custody-provider-config").map(PathBuf::from),
    };
    Ok(Command::Standalone { launch, allocation_limit_bytes })
}

impl DevOptions {
    pub fn load_reserved(&self) -> Result<ParsedConfiguration> {
        let memory = MemoryBudget::new(self.allocation_limit_bytes);
        let mut parsed = ParsedConfiguration::from_yaml("", &ProcessEnvironment, &memory, false)?;
        let config = parsed.configuration_mut();
        let log = self.data.join("log");
        let storage = self.data.join("storage");
        let path = |path: PathBuf| path.into_os_string().into_string().map_err(|_| invalid("--data must be a UTF-8 path"));
        config.primary.log = Some(Log::LocalLog(LocalLog { path: Some(path(log)?), epoch: Some(0) }));
        config.primary.storage = Some(Storage::LocalStorage(LocalStorage { path: Some(path(storage)?), epoch: Some(0) }));
        config.default_v1_serving = true;
        config.auth = rtdb_auth::AuthConfig::SingleRootUser { password: None };
        config.server = Some(PgwireSettings { port: self.pgwire_port, ..Default::default() });
        config.flight_sql = Some(FlightSettings { port: self.flight_sql_port, ..Default::default() });
        Ok(parsed.with_object_sort(self.object_sort))
    }
}

#[cfg(feature = "multi")]
fn open_private_input(path: &Path) -> Result<File> {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or("file");
    let io_error = |error| invalid(format!("Read private input {name}: {error}"));
    let metadata = std::fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_file() {
        return Err(invalid(format!("Private input {name} must be a regular file")));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(invalid(format!("Private input {name} must not be readable by group or others")));
        }
    }
    File::open(path).map_err(io_error)
}

#[cfg(feature = "multi")]
pub(crate) fn private_flight_tls(directory: &Path) -> Result<tokio_rustls::rustls::ServerConfig> {
    let certificate = read_private_input(&directory.join("certificate.pem"), 64 * 1024)?;
    let key = Zeroizing::new(read_private_input(&directory.join("key.pem"), 64 * 1024)?);
    crate::tls::from_pem_identity(&certificate, &key)
}

#[cfg(feature = "multi")]
fn read_private_input(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_private_input(path)?.take(limit as u64 + 1)
        .read_to_end(&mut bytes).map_err(|error| invalid(format!("Read private input: {error}")))?;
    if bytes.len() > limit {
        return Err(invalid(format!("Private input {} exceeds its size limit", path.display())));
    }
    Ok(bytes)
}

impl StartOptions {
    /// Reserves parsing and environment expansion before constructing startup configuration.
    pub fn load_reserved(&self) -> Result<ParsedConfiguration> {
        self.load_reserved_with_environment(&ProcessEnvironment)
    }

    fn load_reserved_with_environment(&self, environment: &impl ConfigurationEnvironment) -> Result<ParsedConfiguration> {
        let memory = MemoryBudget::new(self.allocation_limit_bytes);
        if self.mode == NodeMode::Playground {
            let mut parsed = ParsedConfiguration::from_yaml("", environment, &memory, false)?;
            self.configure_playground(parsed.configuration_mut());
            return Ok(parsed);
        }
        let path = self.file.clone().or_else(|| ["xtdb.yaml", "xtdb.yml", "xtdb.edn"].into_iter().map(PathBuf::from).find(|path| path.is_file()));
        if self.mode == NodeMode::Ingest && path.is_none() { return Err(invalid("ingest requires a YAML configuration file")); }
        let _input = path.as_ref().map(|_| memory.reserve(8 * 1024 * 1024 + 4096)).transpose()?;
        let text = path.as_deref().map(read_configuration).transpose()?.unwrap_or_default();
        let parsed = match (self.mode, path.as_deref().and_then(Path::extension).and_then(|extension| extension.to_str())) {
            (NodeMode::Ingest, Some("edn")) => return Err(invalid("Ingest configuration uses YAML")),
            (NodeMode::Ingest, _) => ParsedConfiguration::from_yaml(&text, environment, &memory, true)?,
            (_, Some("edn")) => ParsedConfiguration::from_edn(&text, environment, &memory)?,
            _ => ParsedConfiguration::from_yaml(&text, environment, &memory, false)?,
        };
        for warning in parsed.warnings() { ::tracing::warn!("{warning}"); }
        Ok(parsed.with_object_sort(self.object_sort))
    }

    pub fn load(&self) -> Result<NodeConfiguration> {
        if self.mode == NodeMode::Playground {
            let mut config = NodeConfiguration::from_yaml("")?;
            self.configure_playground(&mut config);
            return Ok(config);
        }
        let path = self.file.clone().or_else(|| ["xtdb.yaml", "xtdb.yml", "xtdb.edn"].into_iter().map(PathBuf::from).find(|path| path.is_file()));
        if self.mode == NodeMode::Ingest && path.is_none() { return Err(invalid("ingest requires a YAML configuration file")); }
        let text = path.as_deref().map(read_configuration).transpose()?.unwrap_or_default();
        let mut configuration = match (self.mode, path.as_deref().and_then(Path::extension).and_then(|extension| extension.to_str())) {
            (NodeMode::Ingest, Some("edn")) => Err(invalid("Ingest configuration uses YAML")),
            (NodeMode::Ingest, _) => NodeConfiguration::from_ingest_yaml(&text),
            (_, Some("edn")) => {
                let (configuration, warnings) = NodeConfiguration::from_edn_with_environment(&text, &|name| std::env::var(name).ok())?;
                for warning in warnings { ::tracing::warn!("{warning}"); }
                Ok(configuration)
            }
            _ => NodeConfiguration::from_yaml(&text),
        }?;
        configuration.object_sort = self.object_sort;
        Ok(configuration)
    }

    fn configure_playground(&self, config: &mut NodeConfiguration) {
        config.playground = true;
        config.server = Some(PgwireSettings { host: "0.0.0.0".into(), port: self.pgwire_port, ..Default::default() });
        config.flight_sql = Some(FlightSettings { host: "0.0.0.0".into(), port: self.flight_sql_port, ..Default::default() });
        config.object_sort = self.object_sort;
    }
}

fn read_configuration(path: &Path) -> Result<Zeroizing<String>> {
    if !matches!(path.extension().and_then(|extension| extension.to_str()), Some("yaml" | "yml" | "edn")) { return Err(invalid("Node configuration must be a YAML or EDN file")); }
    let mut text = Zeroizing::new(String::new());
    File::open(path).map_err(|error| Anomaly::incorrect("opts-file-not-found", error.to_string()))?.take(4 * 1024 * 1024 + 1).read_to_string(&mut text).map_err(invalid)?;
    if text.len() > 4 * 1024 * 1024 { return Err(invalid("Configuration exceeds 4 MiB")); }
    Ok(text)
}

pub fn hash_password(bcrypt: bool, password: Option<Secret>, input: &mut impl BufRead) -> Result<String> {
    let password = match password {
        Some(password) => password,
        None => {
            let mut line = Zeroizing::new(String::new());
            input.take(1024 * 1024 + 1).read_line(&mut line).map_err(invalid)?;
            if line.len() > 1024 * 1024 { return Err(invalid("Password input exceeds 1 MiB")); }
            if line.ends_with('\n') { line.pop(); if line.ends_with('\r') { line.pop(); } }
            if line.is_empty() { return Err(invalid("Missing password")); }
            Secret::new(line.as_str())
        }
    };
    let hash = if bcrypt { PasswordHash::bcrypt(password.expose())? } else { PasswordHash::argon2id(password.expose(), &MemoryBudget::new(128 * 1024 * 1024))? };
    Ok(hash.encoded().into())
}

pub(crate) fn memory_limit(environment: &impl Fn(&str) -> Option<String>) -> Result<usize> {
    environment("RTDB_MEMORY_LIMIT_BYTES").map(|value| bytes(&value)).transpose().map(|limit| limit.unwrap_or_else(default_memory_limit_bytes))
}
fn bytes(value: &str) -> Result<usize> { value.parse::<usize>().ok().filter(|value| *value > 1).ok_or_else(|| invalid("Memory limit must be a positive byte count greater than one")) }
fn port(value: Option<String>) -> Result<i32> { value.and_then(|value| value.parse::<i32>().ok()).filter(|value| (-1..=65535).contains(value)).ok_or_else(|| invalid("Port must be between -1 and 65535")) }
pub(crate) fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("rtdb.cli/arguments", message.to_string()) }

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_auth::AuthConfig;
    use rtdb_columnar::MemoryBudget;
    use rtdb_types::Result;

    use super::{Command, parse};
    use crate::config::{ConfigurationEnvironment, EnvironmentValue};

    struct PlaygroundEnvironment(Option<&'static str>);

    impl ConfigurationEnvironment for PlaygroundEnvironment {
        fn lookup(&self, name: &str, memory: &Arc<MemoryBudget>) -> Result<Option<EnvironmentValue>> {
            if name == "XTDB_PASSWORD" { self.0.map(|password| EnvironmentValue::copy(password, memory)).transpose() } else { Ok(None) }
        }
    }

    #[test]
    fn playground_uses_the_configured_root_password_and_defaults_to_trust() {
        let Command::Start(options) = parse(["playground".into(), "--memory-limit".into(), "67108864".into()], &|_| None).unwrap() else {
            panic!("expected playground startup");
        };
        for expected in [None, Some("playground-password")] {
            let parsed = options.load_reserved_with_environment(&PlaygroundEnvironment(expected)).unwrap();
            let (config, _, _reservation) = parsed.into_execution(options.allocation_limit_bytes).unwrap();
            let AuthConfig::SingleRootUser { password } = config.auth else { panic!("expected the default authenticator"); };
            assert!(config.playground);
            assert_eq!(password.as_ref().map(|password| password.expose()), expected);
        }
    }
}

#[cfg(all(test, not(feature = "multi")))]
#[test]
fn default_binary_keeps_admin_help_and_requires_multi_for_operations() {
    let arguments = |name: &str| ["admin".to_owned(), name.to_owned()];
    assert!(matches!(parse(arguments("--help"), &|_| None).unwrap(), Command::AdminHelp));
    let error = parse(arguments("create"), &|_| None).unwrap_err();
    assert_eq!(error.code, "rtdb.admin/cli");
}
