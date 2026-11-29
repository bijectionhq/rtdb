use std::{fs::File, io::{BufRead, Read}, path::{Path, PathBuf}};
use rtdb_auth::{PasswordHash, Secret};
use rtdb_columnar::MemoryBudget;
use rtdb_format::database::proto::{LocalLog, LocalStorage, database_config::{Log, Storage}};
use rtdb_types::{Anomaly, Result, TableRef};
use zeroize::Zeroizing;

use crate::config::{ConfigurationEnvironment, CustodyProviderSettings, NodeConfiguration, ParsedConfiguration, ProcessEnvironment, ParsedYamlDocument, PgwireSettings, FlightSettings, parse_custody_provider_config};

mod memory;
pub use memory::{UNKNOWN_MEMORY_LIMIT_BYTES, default_memory_limit_bytes, scaled_memory_limit};

#[cfg(feature = "multi")]
pub use crate::multi::activation::ActivationOptions;

#[cfg(feature = "multi")]
mod admin;
#[cfg(feature = "multi")]
pub use admin::AdminOptions;
#[cfg(feature = "multi")]
pub use crate::multi::classic_opening::operator::Options as ClassicOpeningOptions;
#[cfg(feature = "multi")]
pub use crate::multi::dependent_custody::operator::Options as NativeDependentCustodyOptions;

pub const CLASSIC_OPENING_HELP: &str = "Usage: rtdb classic-opening <open|exclude|status> --connection-file PATH --witness-file PATH\n\nSubmit one exact Classic opening request over private Multi mTLS.\n";
pub const NATIVE_DEPENDENT_CUSTODY_HELP: &str = "Usage: rtdb native-dependent-custody <settle|status> --connection-file PATH --request-file PATH\n\nSettle or recover one exact native dependent custody disposition over private Multi mTLS.\n";

pub const ADMIN_HELP: &str = "Usage: rtdb admin create NAME [--incarnation UUID]\n       rtdb admin delete NAME\n       rtdb admin export NAME BASIS_HEX PIN_UUID\n       rtdb admin fork NAME SOURCE BASIS_HEX PIN_UUID\n       rtdb admin restore NAME SOURCE CHECKPOINT_HEX\n\nUse --endpoint URL and --authorization-file PATH, or set RTDB_ADMIN_ENDPOINT and RTDB_ADMIN_AUTHORIZATION_FILE. Export and fork also accept --retain-until-micros TIME.\n";

pub const HELP: &str = "RTDB\n\nUsage: rtdb --build-info\n       rtdb dev [--multi] [--data PATH] [--port PORT] [--flight-sql-port PORT] [--memory-limit BYTES]\n       rtdb dev --multi --data PATH --multi-tls-dir DIR --incarnation UUID [--multi-authn FILE] [--multi-journal FILE] [--multi-journal-url URL] [--multi-immutable-streams] [--multi-receiver-clock FILE] [--custody-provider-config FILE] [--flight-sql-port PORT]\n       rtdb initialize-standalone --state STAGE --name NAME --id UUID\n       rtdb standalone --state PATH --name NAME --id UUID --certificate PEM --private-key PEM\n                       --password-file FILE --ready-file FILE --parent-stdin [--custody-provider-config FILE]\n       rtdb admin --help\n       rtdb multi-activation --help\n       rtdb multi-backup --help\n       rtdb multi-journal init --journal FILE\n       rtdb classic-opening --help\n       rtdb native-dependent-custody --help\n       rtdb node --multi [-f FILE | --config-env NAME] [--native-follower FILE] [--memory-limit BYTES]\n       rtdb [node|ingest|playground|compactor] [-f FILE] [--memory-limit BYTES]\n       rtdb [export-snapshot|reset-compactor] DATABASE [-f FILE] [--dry-run] [--memory-limit BYTES]\n       rtdb reset-compactor DATABASE --retained-base PATH [-f FILE] [--dry-run]\n       rtdb repair-checkpoint STORAGE REPLICA_LOG OUTPUT_PARENT BASE@SHA256 THROUGH@SHA256 [--base-storage PATH] [--checkpoint-key-vault PATH] [--memory-limit BYTES]\n       rtdb repair-checkpoint STORAGE REPLICA_LOG OUTPUT_PARENT THROUGH@SHA256 --retained-base --base-storage PATH [--checkpoint-key-vault PATH] [--memory-limit BYTES]\n       rtdb retain-repair-base STORAGE REPLICA_LOG EXPORTED_STORAGE BASE@SHA256 [--reclaim-receipts] [--memory-limit BYTES]\n       rtdb hash-password [--argon2id|--bcrypt] [PASSWORD]\n\nNode defaults to xtdb.yaml, xtdb.yml or xtdb.edn in the working directory.\nIngest configuration uses YAML.\nDev stores data in .rtdb by default and binds to loopback.\nPlayground accepts --port PORT and --flight-sql-port PORT.\nStartup accepts -Djava.util.Arrays.useLegacyMergeSort=true before or after the command.\nPasswords may be read from standard input.\nFile inspection: read-arrow-file, read-arrow-stream-file, read-hash-trie-file,\n                 read-table-block-file, read-block-file PATH [--memory-limit BYTES].\nClassic relation OID preflight: read-block-file PATH --classic-oid-preflight [--allocate SCHEMA/TABLE]...\nInspection output is typed JSON.\nMemory defaults to RTDB_MEMORY_LIMIT_BYTES, else half the available physical or cgroup memory. If both are unknown, it defaults to 1073741824 bytes.\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeMode { Node, Ingest, Playground, Compactor }
#[derive(Clone, Debug)]
pub struct StartOptions { pub mode: NodeMode, pub file: Option<PathBuf>, pub allocation_limit_bytes: usize, pub pgwire_port: i32, pub flight_sql_port: i32, pub object_sort: rtdb_types::ObjectSort }
#[derive(Clone, Debug)]
pub struct DevOptions {
    pub data: PathBuf,
    pub multi: bool,
    immutable_streams: bool,
    pub allocation_limit_bytes: usize,
    pub multi_tls: Option<MultiDevTls>,
    pgwire_port: i32,
    flight_sql_port: i32,
    object_sort: rtdb_types::ObjectSort,
}

/// The journal a Multi development process writes to.
#[derive(Clone, Debug)]
enum DevJournal {
    /// The writer-driven journal named by a binding file, as `logkeeper dev` writes it.
    Binding(PathBuf),
    /// P0 shim: removed by P3 and P8. A consensus journal URL.
    Consensus(String),
}

#[derive(Clone, Debug)]
pub struct MultiDevTls {
    pub incarnation: uuid::Uuid,
    directory: PathBuf,
    authn: Option<PathBuf>,
    journal: Option<DevJournal>,
    receiver_clock: Option<PathBuf>,
    custody_provider_config: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub enum Command { Help, Version, BuildInfo, Start(StartOptions), StartMulti { options: StartOptions, config_env: Option<String>, native_follower: Option<PathBuf> }, Dev(DevOptions), Inspect { kind: crate::inspect::FileKind, path: PathBuf, allocation_limit_bytes: usize }, SnapshotExport { options: StartOptions, database: String, dry_run: bool }, CompactorReset { options: StartOptions, database: String, dry_run: bool, retained_base: Option<PathBuf> }, RepairCheckpoint { request: rtdb_node::LocalRepair, memory_bytes: usize, checkpoint_key_vault: Option<PathBuf> },
    InspectClassicOid { path: PathBuf, allocation_limit_bytes: usize, allocation_batch: Vec<TableRef> },
    InitializeStandalone(crate::standalone::Target),
    Standalone(crate::standalone::Launch),
    #[cfg(feature = "multi")]
    ActivationHelp,
    #[cfg(feature = "multi")]
    Activation(ActivationOptions),
    AdminHelp,
    #[cfg(feature = "multi")]
    Admin(AdminOptions),
    ClassicOpeningHelp,
    #[cfg(feature = "multi")]
    ClassicOpening(ClassicOpeningOptions),
    NativeDependentCustodyHelp,
    #[cfg(feature = "multi")]
    NativeDependentCustody(NativeDependentCustodyOptions),
    #[cfg(feature = "multi")]
    MultiBackup(crate::multi::MultiBackupOptions),
    #[cfg(feature = "multi")]
    MultiBackupHelp,
    /// `rtdb multi-journal init --journal FILE`: creates the deployment's root stream.
    #[cfg(feature = "multi")]
    MultiJournalInit { file: PathBuf },
    RepairRetainedCheckpoint { request: rtdb_node::RetainedLocalRepair, memory_bytes: usize, checkpoint_key_vault: Option<PathBuf> },
    RetainRepairBase { request: rtdb_node::RetainRepairBase, memory_bytes: usize, reclaim_receipts: bool }, HashPassword { bcrypt: bool, password: Option<Secret> } }

pub fn parse(arguments: impl IntoIterator<Item = String>, environment: &impl Fn(&str) -> Option<String>) -> Result<Command> {
    let mut arguments = arguments.into_iter().peekable();
    let mut object_sort = rtdb_types::ObjectSort::default();
    while arguments.peek().is_some_and(|argument|argument.starts_with("-D")) {
        object_sort = crate::config::properties::command_property(&arguments.next().expect("peeked property"))?;
    }
    if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::Help); }
    if matches!(arguments.peek().map(String::as_str), Some("--version" | "-V")) { return Ok(Command::Version); }
    if arguments.peek().is_some_and(|argument| argument == "multi-activation") {
        arguments.next();
        #[cfg(feature = "multi")]
        if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) {
            return Ok(Command::ActivationHelp);
        }
        #[cfg(feature = "multi")]
        return Ok(Command::Activation(ActivationOptions::parse(arguments)?));
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb/activation-cli", "This command requires a Multi-enabled binary"));
    }
    if arguments.peek().is_some_and(|argument| argument == "admin") {
        arguments.next();
        if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::AdminHelp); }
        #[cfg(feature = "multi")]
        return Ok(Command::Admin(AdminOptions::parse(arguments, environment)?));
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb.admin/cli", "This binary was built without Multi administration"));
    }
    if arguments.peek().is_some_and(|argument| argument == "classic-opening") {
        arguments.next();
        if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::ClassicOpeningHelp); }
        #[cfg(feature = "multi")]
        return Ok(Command::ClassicOpening(ClassicOpeningOptions::parse(arguments)?));
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb/classic-opening-cli", "This command requires a Multi-enabled binary"));
    }
    if arguments.peek().is_some_and(|argument| argument == "native-dependent-custody") {
        arguments.next();
        if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::NativeDependentCustodyHelp); }
        #[cfg(feature = "multi")]
        return Ok(Command::NativeDependentCustody(NativeDependentCustodyOptions::parse(arguments)?));
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb/native-dependent-custody-cli", "This command requires a Multi-enabled binary"));
    }
    if arguments.peek().is_some_and(|argument| argument == "multi-backup") {
        arguments.next();
        #[cfg(feature = "multi")]
        {
            if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) {
                return Ok(Command::MultiBackupHelp);
            }
            return Ok(Command::MultiBackup(crate::multi::MultiBackupOptions::parse(arguments)?));
        }
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb/backup-cli", "This command requires a Multi-enabled binary"));
    }
    if arguments.peek().is_some_and(|argument| argument == "multi-journal") {
        arguments.next();
        if matches!(arguments.peek().map(String::as_str), Some("help" | "--help" | "-h")) { return Ok(Command::Help); }
        #[cfg(feature = "multi")]
        {
            let file = match (arguments.next().as_deref(), arguments.next().as_deref(), arguments.next(), arguments.next()) {
                (Some("init"), Some("--journal"), Some(file), None) if !file.starts_with('-') => PathBuf::from(file),
                _ => return Err(invalid("multi-journal init requires --journal FILE")),
            };
            return Ok(Command::MultiJournalInit { file });
        }
        #[cfg(not(feature = "multi"))]
        return Err(Anomaly::unsupported("rtdb/journal-cli", "This command requires a Multi-enabled binary"));
    }
    if arguments.peek().is_some_and(|argument| argument == "--build-info") {
        arguments.next();
        if arguments.next().is_some() { return Err(invalid("--build-info accepts no arguments")); }
        return Ok(Command::BuildInfo);
    }
    if matches!(arguments.peek().map(String::as_str), Some("initialize-standalone" | "standalone")) {
        let initialize = arguments.next().expect("peeked standalone command") == "initialize-standalone";
        if matches!(arguments.peek().map(String::as_str), Some("-h" | "--help")) { return Ok(Command::Help); }
        return standalone(initialize, arguments);
    }
    if matches!(arguments.peek().map(String::as_str), Some("repair-checkpoint" | "retain-repair-base")) {
        let command = arguments.next().expect("peeked repair command");
        let retaining = command == "retain-repair-base";
        if matches!(arguments.peek().map(String::as_str), Some("-h" | "--help")) { return Ok(Command::Help); }
        let mut positional = Vec::new();
        let mut base_storage = None;
        let mut checkpoint_key_vault = None;
        let mut retained_base = false;
        let mut reclaim_receipts = false;
        let mut memory_bytes = memory_limit(environment)?;
        while let Some(argument) = arguments.next() {
            if argument == "--memory-limit" {
                memory_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?;
            } else if argument == "--reclaim-receipts" && retaining {
                reclaim_receipts = true;
            } else if argument == "--retained-base" && !retaining {
                retained_base = true;
            } else if argument == "--base-storage" && !retaining {
                base_storage = Some(PathBuf::from(arguments.next().ok_or_else(|| invalid("--base-storage requires a path"))?));
            } else if argument == "--checkpoint-key-vault" && !retaining {
                checkpoint_key_vault = Some(PathBuf::from(arguments.next().ok_or_else(|| invalid("--checkpoint-key-vault requires a path"))?));
            } else if argument.starts_with('-') {
                return Err(invalid(format!("Unknown repair option '{argument}'")));
            } else {
                positional.push(argument);
            }
        }
        if retaining {
            let [source, replica, exported, base]: [String; 4] = positional.try_into()
                .map_err(|_| invalid("retain-repair-base requires storage, a replica log, an exported store, and one checkpoint receipt"))?;
            let request = rtdb_node::RetainRepairBase {
                source_storage: source.into(), replica_log: replica.into(), base_storage: exported.into(), base: repair_checkpoint(&base)?,
                classic_key_vault: environment("RTDB_CLASSIC_KEY_VAULT").map(PathBuf::from),
            };
            return Ok(Command::RetainRepairBase { request, memory_bytes, reclaim_receipts });
        }
        if retained_base {
            let [source, replica, output, through]: [String; 4] = positional.try_into()
                .map_err(|_| invalid("Repair from the retained base requires storage, a replica log, an output parent, and one target receipt"))?;
            let request = rtdb_node::RetainedLocalRepair {
                source_storage: source.into(), replica_log: replica.into(), output_parent: output.into(),
                base_storage: base_storage.ok_or_else(|| invalid("--retained-base requires --base-storage"))?,
                through: repair_checkpoint(&through)?,
            };
            return Ok(Command::RepairRetainedCheckpoint { request, memory_bytes, checkpoint_key_vault });
        }
        let [source, replica, output, base, through]: [String; 5] = positional.try_into()
            .map_err(|_| invalid("repair-checkpoint requires storage, a replica log, an output parent, and two checkpoint receipts"))?;
        let request = rtdb_node::LocalRepair {
            source_storage: source.into(), base_storage, replica_log: replica.into(), output_parent: output.into(),
            base: repair_checkpoint(&base)?, through: repair_checkpoint(&through)?,
        };
        return Ok(Command::RepairCheckpoint { request, memory_bytes, checkpoint_key_vault });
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
        let mut classic_oid = false;
        let mut allocation_batch = Vec::new();
        while let Some(argument) = arguments.next() {
            match argument.as_str() {
                "-h" | "--help" => return Ok(Command::Help),
                "--memory-limit" => allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
                "--classic-oid-preflight" if kind == crate::inspect::FileKind::Block => classic_oid = true,
                "--allocate" if kind == crate::inspect::FileKind::Block => {
                    let name = arguments.next().filter(|name| name.contains('/'))
                        .ok_or_else(|| invalid("--allocate requires a relation name in SCHEMA/TABLE form"))?;
                    allocation_batch.push(rtdb_format::catalog::legacy_table_ref(&name).map_err(invalid)?);
                }
                name if !name.starts_with('-') && path.is_none() => path = Some(PathBuf::from(argument)),
                _ => return Err(invalid("File inspection accepts one path and --memory-limit")),
            }
        }
        let path = path.ok_or_else(|| invalid("File inspection requires a path"))?;
        if classic_oid {
            return Ok(Command::InspectClassicOid { path, allocation_limit_bytes, allocation_batch });
        }
        if !allocation_batch.is_empty() { return Err(invalid("--allocate requires --classic-oid-preflight")); }
        return Ok(Command::Inspect { kind, path, allocation_limit_bytes });
    }
    if arguments.peek().is_some_and(|argument| matches!(argument.as_str(), "export-snapshot" | "reset-compactor")) {
        let command = arguments.next().expect("matched maintenance command");
        let mut options = StartOptions { mode: NodeMode::Node, file: None, allocation_limit_bytes: memory_limit(environment)?, pgwire_port: 5432, flight_sql_port: 3000, object_sort };
        let mut database = None;
        let mut dry_run = false;
        let mut retained_base = None;
        while let Some(argument) = arguments.next() {
            match argument.as_str() {
                "-h" | "--help" => return Ok(Command::Help),
                "-f" | "--file" => options.file = Some(PathBuf::from(arguments.next().ok_or_else(|| invalid("--file requires a path"))?)),
                "--memory-limit" => options.allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
                "--dry-run" => dry_run = true,
                "--retained-base" if command == "reset-compactor" && retained_base.is_none() => {
                    let path = arguments.next().filter(|path| !path.starts_with('-'))
                        .ok_or_else(|| invalid("--retained-base requires the detached export path"))?;
                    retained_base = Some(PathBuf::from(path));
                }
                name if name.starts_with("-D") => options.object_sort = crate::config::properties::command_property(name)?,
                name if !name.starts_with('-') && database.is_none() => database = Some(argument),
                _ => return Err(invalid(format!("{command} received an unknown or repeated option"))),
            }
        }
        let database = database.ok_or_else(|| invalid(format!("{command} requires a database name")))?;
        return Ok(if command == "export-snapshot" { Command::SnapshotExport { options, database, dry_run } } else { Command::CompactorReset { options, database, dry_run, retained_base } });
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
            multi: false,
            immutable_streams: false,
            allocation_limit_bytes: memory_limit(environment)?,
            multi_tls: None,
            pgwire_port: 5432,
            flight_sql_port: 3000,
            object_sort,
        };
        let mut pgwire_requested = false;
        let mut data_requested = false;
        let mut tls_directory = None;
        let mut authn = None;
        let mut journal = None;
        let mut receiver_clock = None;
        let mut custody_provider_config = None;
        let mut incarnation = None;
        while let Some(argument) = arguments.next() {
            match argument.as_str() {
                "-h" | "--help" => return Ok(Command::Help),
                "--data" => {
                    let path = arguments.next().filter(|path| !path.is_empty() && !path.starts_with('-'))
                        .ok_or_else(|| invalid("--data requires a path"))?;
                    options.data = path.into();
                    data_requested = true;
                }
                "--multi" => options.multi = true,
                "--multi-immutable-streams" if !options.immutable_streams => {
                    options.immutable_streams = true;
                }
                "--multi-tls-dir" if tls_directory.is_none() => {
                    let directory = arguments.next().filter(|path| !path.is_empty() && !path.starts_with('-'))
                        .ok_or_else(|| invalid("--multi-tls-dir requires a directory"))?;
                    tls_directory = Some(PathBuf::from(directory));
                }
                "--multi-authn" if authn.is_none() => {
                    let path = arguments.next().filter(|path| !path.is_empty() && !path.starts_with('-'))
                        .ok_or_else(|| invalid("--multi-authn requires a YAML file"))?;
                    authn = Some(PathBuf::from(path));
                }
                "--multi-journal" if journal.is_none() => {
                    let file = arguments.next().filter(|file| !file.is_empty() && !file.starts_with('-'))
                        .ok_or_else(|| invalid("--multi-journal requires a journal binding file"))?;
                    journal = Some(DevJournal::Binding(PathBuf::from(file)));
                }
                "--multi-journal-url" if journal.is_none() => {
                    let url = arguments.next().filter(|url| !url.is_empty() && !url.starts_with('-'))
                        .ok_or_else(|| invalid("--multi-journal-url requires a Logkeeper TLS URL"))?;
                    journal = Some(DevJournal::Consensus(url));
                }
                "--multi-receiver-clock" if receiver_clock.is_none() => {
                    let file = arguments.next().filter(|file| !file.is_empty() && !file.starts_with('-'))
                        .ok_or_else(|| invalid("--multi-receiver-clock requires a YAML file"))?;
                    receiver_clock = Some(PathBuf::from(file));
                }
                "--custody-provider-config" if custody_provider_config.is_none() => {
                    let path = arguments.next().filter(|path| !path.is_empty() && !path.starts_with('-'))
                        .ok_or_else(|| invalid("--custody-provider-config requires a YAML file"))?;
                    custody_provider_config = Some(PathBuf::from(path));
                }
                "--incarnation" if incarnation.is_none() => {
                    let raw = arguments.next().ok_or_else(|| invalid("--incarnation requires a UUID"))?;
                    incarnation = Some(uuid::Uuid::parse_str(&raw).ok()
                        .filter(|id| !id.is_nil() && id.to_string() == raw)
                        .ok_or_else(|| invalid("--incarnation must be a canonical, nonzero UUID"))?);
                }
                "--port" => {
                    pgwire_requested = true;
                    options.pgwire_port = port(arguments.next())?;
                }
                "--flight-sql-port" => options.flight_sql_port = port(arguments.next())?,
                "--memory-limit" => options.allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
                name if name.starts_with("-D") => options.object_sort = crate::config::properties::command_property(name)?,
                _ => return Err(invalid(format!("Unknown dev option '{argument}'"))),
            }
        }
        if options.multi && pgwire_requested { return Err(invalid("Multi development serves Flight SQL; use --flight-sql-port")); }
        options.multi_tls = match (tls_directory, incarnation, authn, journal, receiver_clock, custody_provider_config) {
            (None, None, None, None, None, None) => None,
            (_, _, Some(_), _, _, Some(_)) => {
                return Err(invalid("Development custody uses the loopback xtdb password profile"));
            }
            (Some(directory), Some(incarnation), authn, journal, receiver_clock, custody_provider_config)
                if options.multi && data_requested && options.flight_sql_port >= 0 =>
            {
                Some(MultiDevTls { directory, incarnation, authn, journal, receiver_clock, custody_provider_config })
            }
            (_, _, Some(_), _, _, _) | (_, _, _, Some(_), _, _) | (_, _, _, _, Some(_), _) | (_, _, _, _, _, Some(_)) => {
                return Err(invalid("Authentication, journal, receiver clock and custody options require the complete Multi TLS development profile"));
            }
            _ => return Err(invalid("--multi-tls-dir and --incarnation require --multi, explicit --data and an enabled Flight SQL listener")),
        };
        if options.immutable_streams && !options.multi_tls.as_ref()
            .and_then(|tls| tls.journal.as_ref())
            .is_some_and(|journal| matches!(journal, DevJournal::Consensus(url) if url.starts_with("logkeeper-consensus://")))
        {
            return Err(invalid("--multi-immutable-streams requires a Multi consensus journal"));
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
    let mut multi = false;
    let mut config_env = None;
    let mut native_follower = None;
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--multi" if mode == NodeMode::Node => multi = true,
            "-h" | "--help" => return Ok(Command::Help),
            "-f" | "--file" if mode != NodeMode::Playground => options.file = Some(PathBuf::from(arguments.next().ok_or_else(|| invalid("--file requires a path"))?)),
            "--native-follower" if mode == NodeMode::Node => {
                let path = arguments.next().filter(|path| !path.is_empty() && !path.starts_with('-'))
                    .ok_or_else(|| invalid("--native-follower requires a path"))?;
                if native_follower.replace(PathBuf::from(path)).is_some() {
                    return Err(invalid("--native-follower may be specified only once"));
                }
            }
            "--config-env" if mode == NodeMode::Node => {
                let name = arguments.next().ok_or_else(|| invalid("--config-env requires a variable name"))?;
                let mut chars = name.chars();
                if !chars.next().is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
                    || !chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
                {
                    return Err(invalid("--config-env requires a variable name"));
                }
                if config_env.replace(name).is_some() {
                    return Err(invalid("--config-env may be specified only once"));
                }
            }
            "--memory-limit" => options.allocation_limit_bytes = bytes(&arguments.next().ok_or_else(|| invalid("--memory-limit requires bytes"))?)?,
            "-p" | "--port" if mode == NodeMode::Playground => options.pgwire_port = port(arguments.next())?,
            "--flight-sql-port" if mode == NodeMode::Playground => options.flight_sql_port = port(arguments.next())?,
            name if name.starts_with("-D") => options.object_sort = crate::config::properties::command_property(name)?,
            _ => return Err(invalid(format!("Unknown option '{argument}'"))),
        }
    }
    if config_env.is_some() && (!multi || options.file.is_some()) {
        return Err(invalid("--config-env requires --multi and cannot be combined with --file"));
    }
    if native_follower.is_some() && !multi {
        return Err(invalid("--native-follower requires --multi"));
    }
    Ok(if multi {
        Command::StartMulti { options, config_env, native_follower }
    } else {
        Command::Start(options)
    })
}

fn standalone(initialize: bool, mut arguments: impl Iterator<Item = String>) -> Result<Command> {
    use crate::standalone::{Launch, Target};

    let mut values = std::collections::BTreeMap::new();
    let mut parent_stdin = false;
    while let Some(option) = arguments.next() {
        match option.as_str() {
            "--parent-stdin" if !initialize && !parent_stdin => { parent_stdin = true; continue; }
            "--state" | "--name" | "--id" => (),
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
    let mut required = |key| values.remove(key).ok_or_else(|| invalid(format!("Standalone requires {key}")));
    let raw_id = required("--id")?;
    let id = uuid::Uuid::parse_str(&raw_id).ok().filter(|id| !id.is_nil() && id.to_string() == raw_id)
        .ok_or_else(|| invalid("--id must be a canonical, nonzero UUID"))?;
    let target = Target { state: required("--state")?.into(), name: required("--name")?, id };
    target.validate().map_err(|error| invalid(error.message.unwrap_or_default()))?;
    if initialize {
        return Ok(Command::InitializeStandalone(target));
    }
    if !parent_stdin {
        return Err(invalid("Standalone requires --parent-stdin"));
    }
    Ok(Command::Standalone(Launch {
        target,
        certificate: required("--certificate")?.into(),
        private_key: required("--private-key")?.into(),
        password_file: required("--password-file")?.into(),
        ready_file: required("--ready-file")?.into(),
        custody_provider_config: values.remove("--custody-provider-config").map(PathBuf::from),
    }))
}

impl DevOptions {
    /// The journal `--multi-journal` or `--multi-journal-url` names, if any.
    #[cfg(feature = "multi")]
    pub fn stream_journal(&self) -> Result<Option<crate::multi::DevelopmentStreamJournal>> {
        match &self.multi_tls {
            Some(tls) => tls.stream_journal(self.immutable_streams),
            None => Ok(None),
        }
    }

    pub fn load_reserved(&self) -> Result<ParsedConfiguration> {
        #[cfg(not(feature = "multi"))]
        if self.multi_tls.as_ref().is_some_and(|tls| tls.journal.is_some()) {
            return Err(Anomaly::unsupported("rtdb.multi/backend", "A development StreamJournal requires the multi feature"));
        }
        let memory = MemoryBudget::new(self.allocation_limit_bytes);
        let authn = self.multi_tls.as_ref().and_then(|tls| tls.authn.as_deref());
        let mut parsed = match authn {
            Some(path) => load_multi_dev_authn(path, &memory)?,
            None => ParsedConfiguration::from_yaml("", &ProcessEnvironment, &memory, false)?,
        };
        let config = parsed.configuration_mut();
        if let Some(file) = self.multi_tls.as_ref().and_then(|tls| tls.receiver_clock.as_deref()) {
            install_multi_dev_receiver_clock(config, file, &memory)?;
        }
        let log = self.data.join("log");
        let storage = self.data.join("storage");
        let path = |path: PathBuf| path.into_os_string().into_string().map_err(|_| invalid("--data must be a UTF-8 path"));
        config.primary.log = Some(Log::LocalLog(LocalLog { path: Some(path(log)?), epoch: Some(0) }));
        config.primary.storage = Some(Storage::LocalStorage(LocalStorage { path: Some(path(storage)?), epoch: Some(0) }));
        config.default_v1_serving = !self.multi;
        if authn.is_none() {
            config.auth = rtdb_auth::AuthConfig::SingleRootUser {
                password: self.multi_tls.as_ref().map(MultiDevTls::password).transpose()?,
            };
        }
        config.server = Some(PgwireSettings { port: self.pgwire_port, ..Default::default() });
        let custody_providers = match &self.multi_tls {
            Some(tls) => tls.custody_providers()?,
            None => Vec::new(),
        };
        config.flight_sql = Some(FlightSettings { port: self.flight_sql_port, custody_providers, ..Default::default() });
        Ok(parsed.with_object_sort(self.object_sort))
    }
}

fn install_multi_dev_receiver_clock(config: &mut NodeConfiguration, file: &Path, memory: &std::sync::Arc<MemoryBudget>) -> Result<()> {
    use rtdb_format::config::Yaml;

    let bytes = read_private_multi_input(file, 16 * 1024)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid("Multi development receiver clock requires UTF-8 YAML"))?;
    let document = ParsedYamlDocument::from_yaml(text, &ProcessEnvironment, memory)?;
    let Yaml::Mapping(fields) = document.value() else {
        return Err(invalid("Multi development receiver clock requires a YAML mapping"));
    };
    if fields.len() != 1 || !fields.contains_key(Yaml::String("fundedReceiverClock".into())) {
        return Err(invalid("Multi development receiver clock accepts only fundedReceiverClock"));
    }
    let mut parsed = document.into_node_configuration(&ProcessEnvironment, false)?;
    config.funded_receiver_clock = parsed.configuration_mut().funded_receiver_clock.take();
    Ok(())
}

fn load_multi_dev_authn(path: &Path, memory: &std::sync::Arc<MemoryBudget>) -> Result<ParsedConfiguration> {
    use rtdb_auth::{AuthConfig, Method};
    use rtdb_format::config::Yaml;

    let bytes = Zeroizing::new(read_private_multi_input(path, 128 * 1024)?);
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid("Multi development authn requires UTF-8 YAML"))?;
    let scrub = |error: Anomaly| Anomaly::new(error.category, error.code, "Invalid Multi development authn configuration");
    let document = ParsedYamlDocument::from_yaml(text, &ProcessEnvironment, memory).map_err(scrub)?;
    let Yaml::Mapping(fields) = document.value() else {
        return Err(invalid("Multi development authn requires a YAML mapping"));
    };
    if !fields.contains_key(Yaml::String("authn".into()))
        || !fields.keys().all(|key| matches!(key.as_str(), Some("authn" | "deploymentCreatePrincipals")))
    {
        return Err(invalid("Multi development authn accepts authn and optional deploymentCreatePrincipals"));
    }
    let create_principals = fields.contains_key(Yaml::String("deploymentCreatePrincipals".into()));
    let parsed = document.into_node_configuration(&ProcessEnvironment, false).map_err(scrub)?;
    match &parsed.configuration().auth {
        AuthConfig::OpenIdConnect(oidc)
            if !create_principals && oidc.issuer_url.scheme() == "https"
                && oidc.workload_grants.as_ref().is_some_and(|grant| grant.assignment().is_none())
                && !oidc.rules.is_empty()
                && oidc.rules.iter().all(|rule| rule.method == Method::ClientCredentials) => Ok(parsed),
        AuthConfig::ManagedWorkloadOidc(profile)
            if !create_principals && [
                Some(profile.create().issuer_url()), Some(profile.assignment().issuer_url()),
                profile.scoped_audience().map(|scope| scope.issuer_url()),
                profile.original_family().map(|issuer| issuer.issuer_url()),
                profile.original_family_readback().map(|issuer| issuer.issuer_url()),
            ].into_iter().flatten().all(|issuer| match issuer.host() {
                Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                _ => false,
            }) => Ok(parsed),
        AuthConfig::UserList { users, rules, grants }
            if !users.is_empty() && !rules.is_empty()
                && rules.iter().all(|rule| rule.method == Method::Password)
                && users.keys().all(|user| grants.get(user).is_some_and(|granted| !granted.contains_key("*"))) => Ok(parsed),
        _ => Err(invalid("Multi development requires HTTPS OIDC Create grants, ManagedWorkloadOidc with loopback HTTPS issuers, or a password-only UserList with explicit per-database grants")),
    }
}

impl MultiDevTls {
    pub fn server_tls(&self) -> Result<tokio_rustls::rustls::ServerConfig> {
        private_flight_tls(&self.directory)
    }

    #[cfg(feature = "multi")]
    fn stream_journal(&self, immutable_streams: bool) -> Result<Option<crate::multi::DevelopmentStreamJournal>> {
        Ok(match &self.journal {
            None => None,
            Some(DevJournal::Binding(file)) => {
                Some(crate::multi::DevelopmentStreamJournal::bound(crate::config::JournalFile::read(file)?))
            }
            Some(DevJournal::Consensus(url)) => Some(development_stream_journal(url, &self.directory, immutable_streams)?),
        })
    }

    fn password(&self) -> Result<Secret> {
        let bytes = Zeroizing::new(self.read("password", 64)?);
        if bytes.len() != 64 || !bytes.iter().all(u8::is_ascii_hexdigit) {
            return Err(invalid("Multi development password must contain 64 hexadecimal digits"));
        }
        Ok(Secret::new(std::str::from_utf8(&bytes).expect("validated ASCII")))
    }

    fn custody_providers(&self) -> Result<Vec<CustodyProviderSettings>> {
        let Some(path) = &self.custody_provider_config else { return Ok(Vec::new()); };
        let bytes = Zeroizing::new(read_private_multi_input(path, 64 * 1024)?);
        let config = std::str::from_utf8(&bytes)
            .map_err(|_| invalid("Invalid development custody provider configuration"))?;
        let mut providers = parse_custody_provider_config(config).map_err(|error| {
            Anomaly::new(error.category, error.code, "Invalid development custody provider configuration")
        })?;
        let [provider] = providers.as_mut_slice() else {
            return Err(invalid("Development custody requires one provider for the exact xtdb installation"));
        };
        if !provider.matches_installation("xtdb", self.incarnation)
            || provider.owner.as_deref().is_some_and(|owner| owner != "xtdb")
        {
            return Err(invalid("Development custody requires the exact xtdb installation and owner"));
        }
        provider.owner = Some("xtdb".into());
        Ok(providers)
    }

    fn read(&self, name: &str, limit: usize) -> Result<Vec<u8>> {
        read_private_multi_input(&self.directory.join(name), limit)
    }
}

#[cfg(feature = "multi")]
/// P0 shim: removed by P3 and P8. A consensus journal of the credentials in `directory`.
pub(crate) fn development_stream_journal(url: &str, directory: &Path, immutable_streams: bool) -> Result<crate::multi::DevelopmentStreamJournal> {
    Ok(crate::multi::DevelopmentStreamJournal::new(url, journal_credentials(directory)?)?.with_immutable_streams(immutable_streams))
}

#[cfg(feature = "multi")]
pub(crate) fn journal_credentials(directory: &Path) -> Result<rtdb_stream_journal::Credentials> {
    let credential = |name| {
        let path = directory.join(name);
        let file = open_private_multi_input(&path)?;
        if file.metadata().map_err(invalid)?.len() > 64 * 1024 {
            return Err(invalid("A Multi development journal credential exceeds 64 KiB"));
        }
        Ok(path)
    };
    Ok(rtdb_stream_journal::Credentials {
        certificate: credential("journal-certificate.pem")?,
        private_key: credential("journal-key.pem")?,
        ca: credential("journal-ca.pem")?,
    })
}

fn open_private_multi_input(path: &Path) -> Result<File> {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or("file");
    let io_error = |error| invalid(format!("Read Multi development input {name}: {error}"));
    let metadata = std::fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_file() {
        return Err(invalid(format!("Multi development input {name} must be a regular file")));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(invalid(format!("Multi development input {name} must be private")));
        }
    }
    File::open(path).map_err(io_error)
}

pub(crate) fn private_flight_tls(directory: &Path) -> Result<tokio_rustls::rustls::ServerConfig> {
    let certificate = read_private_multi_input(&directory.join("certificate.pem"), 64 * 1024)?;
    let key = Zeroizing::new(read_private_multi_input(&directory.join("key.pem"), 64 * 1024)?);
    crate::tls::from_pem_identity(&certificate, &key)
}

fn read_private_multi_input(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    open_private_multi_input(path)?.take(limit as u64 + 1)
        .read_to_end(&mut bytes).map_err(|error| invalid(format!("Read Multi development input: {error}")))?;
    if bytes.len() > limit {
        return Err(invalid(format!("Multi development input {} exceeds its size limit", path.display())));
    }
    Ok(bytes)
}

fn repair_checkpoint(value: &str) -> Result<rtdb_node::RepairCheckpoint> {
    let (index, sha256) = value.split_once('@').ok_or_else(|| invalid("A repair checkpoint has the form BLOCK@SHA256"))?;
    let block = index.parse::<i64>().ok().filter(|index| *index >= 0).ok_or_else(|| invalid("Checkpoint block must be nonnegative"))?;
    if sha256.len() != 64 || !sha256.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid("Checkpoint SHA-256 must have 64 hexadecimal digits"));
    }
    let mut digest = [0; 32];
    for (offset, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&sha256[2 * offset..2 * offset + 2], 16).map_err(|_| invalid("Invalid checkpoint SHA-256"))?;
    }
    Ok(rtdb_node::RepairCheckpoint { block: rtdb_types::BlockIndex(block), sha256: digest })
}

impl StartOptions {
    pub fn load_multi_reserved(&self, config_env: Option<&str>) -> Result<ParsedConfiguration> {
        let Some(name) = config_env else {
            return self.load_reserved();
        };
        let memory = MemoryBudget::new(self.allocation_limit_bytes);
        Ok(ParsedConfiguration::from_yaml_environment(name, &ProcessEnvironment, &memory)?
            .with_object_sort(self.object_sort))
    }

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

fn memory_limit(environment: &impl Fn(&str) -> Option<String>) -> Result<usize> {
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
