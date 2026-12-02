#![recursion_limit = "256"]

//! The RTDB multi cell processes.

use std::collections::BTreeMap;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rtdb_directory::{Directory, MemoryDirectory, RemoteDirectory};
use rtdb_multi::{admin, agent::AgentOptions, deployment::CellStorage, gateway, lease::LeaseOptions, process};
use rtdb_server::config::NodeConfiguration;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio_util::sync::CancellationToken;

const HELP: &str = "RTDB multi\n\n\
Usage: rtdb-multi --build-info\n\
       rtdb-multi serving-resolver --activation-profile FILE --activation-authority UUID --listen ADDR --certificate FILE --private-key FILE --client-ca FILE\n\
       rtdb-multi initialize-directory --state PATH\n\
       rtdb-multi directory --state PATH --listen ADDR\n\
\
       rtdb-multi node --directory DIR --storage-root PATH --cache PATH --config FILE [--control ADDR] [--advertise-host HOST] [--zone ZONE] [--writer-assignment FILE] [--engine-version VERSION] [--park-after SECONDS] [--resident-idle-after SECONDS] [--min-residency SECONDS] [--max-active N] [--placement-capacity-plan FILE | --placement-capacity FILE] [--warm-replica-bytes BYTES] [--application-grants] [--activations-per-second N] [--isolation] [--no-local-compaction] [--memory-limit BYTES] --cell-secret FILE\n\
       rtdb-multi maintain-application --deployment NAME --node-control ADDR --cell-secret FILE\n\
       rtdb-multi commission-application-funding --name NAME --directory DIR --journal FILE --funding-journal FILE --cell-secret FILE\n\
       rtdb-multi recover-alias --directory DIR --capacity N --database NEW-NAME --installation UUID --organization ORG --install-attempt N\n\
                               --operation-id UUID --incarnation SOURCE-UUID --application-anchor FILE --application-stream HEX\n\
                               --archive FILE --archive-key-vault DIR --journal FILE --key-vault DIR --bucket BUCKET [--region REGION] [--s3-endpoint URL]\n\
       rtdb-multi gateway --directory DIR --listen ADDR --config FILE [--flight-listen ADDR] [--load-listen LOOPBACK:PORT] --cell-secret FILE [--max-connections N] [--max-connections-per-deployment N] [--max-buffered-bytes BYTES] [--shutdown-grace SECONDS]\n\
                          [--install-listen ADDR --install-token-file FILE --install-org ORG --storage-root STORAGE [--install-capacity N]]\n\
                          [--disposal-token-file FILE]\n\
       rtdb-multi controller --directory DIR [--protected-placement FILE] [--rebalance MOVES] [--rebalance-write-bytes-per-second BYTES] [--rebalance-tail-bytes BYTES] [--rebalance-cache-bytes BYTES] [--rebalance-query-cpu-ms-per-second MS] --cell-secret FILE\n\
       rtdb-multi reaper --directory DIR --storage-root PATH --config FILE --cell-secret FILE [--application-recovery-config FILE]\n\
       rtdb-multi settle-pool-predecessor --request FILE --activation-profile FILE --journal FILE --key-vault DIR --storage-root PATH\n\
       rtdb-multi commission-replay-replicas --binding FILE --journal FILE\n\
       rtdb-multi check-replay-replicas --binding FILE --journal FILE\n\
       rtdb-multi list --directory DIR\n\
       rtdb-multi drain --directory DIR --member ID\n\
       rtdb-multi resolve-writer-assignment --directory DIR --request FILE\n\
       rtdb-multi seal-unused-writer --directory DIR --request FILE\n\
       rtdb-multi commission-writer-retirement --binding FILE --activation-profile FILE --application-journal FILE\n\
       rtdb-multi writer-retirement-authority --binding FILE --activation-profile FILE --application-journal FILE --directory DIR --socket FILE --cell-secret FILE\n\
       rtdb-multi roll-engine --directory DIR --version VERSION\n\
       rtdb-multi status --directory DIR [--target-per-node N] [--placements-only]\n\
       rtdb-multi enable-admission-slots --directory dynamodb:TABLE_PREFIX --capacity N\n\
       rtdb-multi capacity-status --directory DIR --cell-secret FILE --zones N [--write-bytes-per-second N] [--query-cpu-ms-per-second N] [--tail-bytes N] [--cache-bytes N]\n\
       rtdb-multi observe-holder --directory DIR --id UUID --incarnation N\n\
       rtdb-multi move-observed-holder --directory DIR --observation FILE --to MEMBER --cell-secret FILE\n\
       rtdb-multi move-owned-holding --directory DIR --request FILE --cell-secret FILE\n\
       rtdb-multi quiesce-owned-writer --directory DIR --request FILE --cell-secret FILE\n\
       rtdb-multi settle-owned-holding --directory DIR --id UUID --request FILE --cell-secret FILE\n\
       rtdb-multi move --directory DIR --name NAME --to MEMBER --cell-secret FILE\n\
       rtdb-multi pin-engine --directory DIR --name NAME (--version VERSION | --clear)\n\
       rtdb-multi unquarantine --directory DIR --name NAME\n\
       rtdb-multi disposal --directory DIR --id UUID\n\
DIR is HOST:PORT of a directory server, or dynamodb:PREFIX for DynamoDB tables named PREFIX-deployments, PREFIX-deployment-names and PREFIX-members\n\
DynamoDB requires the `dynamodb` feature. RTDB_DYNAMODB_ENDPOINT points at DynamoDB Local.\n\
";

fn main() -> std::process::ExitCode {
    use std::process::ExitCode;
    let point_trace = match rtdb_types::point_trace::Output::from_environment() {
        Ok(trace) => trace,
        Err(error) => {
            eprintln!("Could not open point timings: {error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_node::WORKER_STACK_BYTES).enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => { eprintln!("{error}"); return ExitCode::FAILURE; }
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let result = runtime.block_on(run(arguments));
    runtime.shutdown_timeout(Duration::ZERO);
    let exported = point_trace.map(rtdb_types::point_trace::Output::finish).transpose();
    if let Err(error) = result {
        eprintln!("{}: {}", error.code, error.message.as_deref().unwrap_or(""));
        return ExitCode::FAILURE;
    }
    if let Err(error) = exported {
        eprintln!("Could not export point timings: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

struct Arguments { flags: BTreeMap<String, Option<String>> }

impl Arguments {
    fn parse(command: &str, arguments: &[String]) -> Result<Self> {
        let allowed: &[&str] = match command {
            "help" | "--help" | "-h" => &[],
            "serving-resolver" => &["activation-profile", "activation-authority", "listen", "certificate", "private-key", "client-ca"],
            "initialize-directory" => &["state"],
            "enable-admission-slots" => &["directory", "capacity"],
            "directory" => &["state", "listen"],
            "node" => &[
                "directory", "storage-root", "cache", "config", "control", "advertise-host",
                "zone", "writer-assignment", "engine-version", "park-after", "resident-idle-after",
                "min-residency", "max-active", "placement-capacity-plan", "placement-capacity", "warm-replica-bytes", "activations-per-second", "isolation",
                "no-local-compaction", "memory-limit", "cell-secret", "application-grants",
            ],
            "maintain-application" => &["deployment", "node-control", "cell-secret"],
            "gateway" => &[
                "directory", "listen", "config", "flight-listen", "load-listen", "cell-secret",
                "max-connections", "max-connections-per-deployment", "max-buffered-bytes",
                "shutdown-grace", "install-listen", "install-token-file", "install-org",
                "storage-root", "install-capacity", "disposal-token-file", "flight-proxy-ca-file",
            ],
            "controller" => &[
                "directory", "rebalance", "protected-placement", "rebalance-write-bytes-per-second", "rebalance-tail-bytes",
                "rebalance-cache-bytes", "rebalance-query-cpu-ms-per-second", "cell-secret",
            ],
            "reaper" => &["directory", "storage-root", "config", "cell-secret", "application-recovery-config"],
            "settle-pool-predecessor" => &["request", "activation-profile", "journal", "key-vault", "storage-root"],
            "commission-replay-replicas" | "check-replay-replicas" => &["binding", "journal"],
            "recover-alias" => &[
                "directory", "capacity", "database", "installation", "organization", "install-attempt", "operation-id",
                "incarnation", "application-anchor", "application-stream", "archive", "archive-key-vault", "journal",
                "key-vault", "bucket", "region", "s3-endpoint",
            ],
            "commission-application-funding" => &["directory", "journal", "funding-journal", "name", "cell-secret"],
            "list" => &["directory"],
            "drain" => &["directory", "member"],
            "resolve-writer-assignment" | "seal-unused-writer" => &["directory", "request"],
            #[cfg(unix)]
            "commission-writer-retirement" => &["binding", "activation-profile", "application-journal"],
            #[cfg(unix)]
            "writer-retirement-authority" => &[
                "binding", "activation-profile", "application-journal", "directory", "socket", "cell-secret",
            ],
            "roll-engine" => &["directory", "version"],
            "status" => &["directory", "target-per-node", "placements-only"],
            "capacity-status" => &["directory", "cell-secret", "zones", "write-bytes-per-second", "query-cpu-ms-per-second", "tail-bytes", "cache-bytes"],
            "observe-holder" => &["directory", "id", "incarnation"],
            "move-observed-holder" => &["directory", "observation", "to", "cell-secret"],
            "move-owned-holding" | "quiesce-owned-writer" => &["directory", "request", "cell-secret"],
            "settle-owned-holding" => &["directory", "id", "request", "cell-secret"],
            "move" => &["directory", "name", "to", "cell-secret"],
            "pin-engine" => &["directory", "name", "version", "clear"],
            "unquarantine" => &["directory", "name"],
            "disposal" => &["directory", "id"],
            _ => return Err(usage(format!("Unknown command {command}"))),
        };
        let mut flags = BTreeMap::new();
        let mut iterator = arguments.iter().peekable();
        while let Some(flag) = iterator.next() {
            let name = flag.strip_prefix("--").ok_or_else(|| usage(format!("Unexpected argument {flag}")))?;
            if !allowed.contains(&name) {
                return Err(usage(format!("Unknown {command} option {flag}")));
            }
            let value = if iterator.peek().is_some_and(|next| !next.starts_with("--")) { iterator.next().cloned() } else { None };
            flags.insert(name.to_owned(), value);
        }
        Ok(Self { flags })
    }
    fn optional(&self, name: &str) -> Option<&str> { self.flags.get(name).and_then(|value| value.as_deref()) }
    fn required(&self, name: &str) -> Result<&str> { self.optional(name).ok_or_else(|| usage(format!("--{name} is required"))) }
    fn present(&self, name: &str) -> bool { self.flags.contains_key(name) }
    fn address(&self, name: &str, default: &str) -> Result<SocketAddr> {
        self.optional(name).unwrap_or(default).parse().map_err(|_| usage(format!("--{name} must be HOST:PORT")))
    }
    fn number<T: std::str::FromStr>(&self, name: &str, default: T) -> Result<T> {
        self.optional(name).map(|value| value.parse().map_err(|_| usage(format!("--{name} must be a number")))).transpose().map(|value| value.unwrap_or(default))
    }
}

fn application_configuration(arguments: &Arguments) -> Result<NodeConfiguration> {
    let yaml = std::fs::read_to_string(arguments.required("config")?).map_err(io)?;
    let configuration = NodeConfiguration::from_hosted_yaml(&yaml)?;
    if configuration.journal.is_none() {
        return Err(usage("Configure a signed application journal through --config".into()));
    }
    Ok(configuration)
}

fn installation_id(arguments: &Arguments) -> Result<uuid::Uuid> {
    required_uuid(arguments, "id")
}

fn required_uuid(arguments: &Arguments, name: &str) -> Result<uuid::Uuid> {
    let raw_id = arguments.required(name)?;
    uuid::Uuid::parse_str(raw_id).ok().filter(|id| !id.is_nil() && id.to_string() == raw_id)
        .ok_or_else(|| usage(format!("--{name} must be a canonical, nonzero UUID")))
}

async fn run(arguments: Vec<String>) -> Result<()> {
    rtdb_server::config::apple_sync(&|key| std::env::var(key).ok())?;
    rtdb_server::config::install_process_settings(&|key| std::env::var(key).ok())?;
    rtdb_server::logging::install(rtdb_server::logging::LogConfig::from_environment(rtdb_server::logging::process_environment())?, rtdb_server::logging::LogOutput::Stderr)?;
    let Some((command, rest)) = arguments.split_first() else { print!("{HELP}"); return Ok(()); };
    if command == "--build-info" {
        if !rest.is_empty() {
            return Err(usage("--build-info accepts no arguments".into()));
        }
        #[derive(serde::Serialize)]
        struct HostedCapabilities {
            api: &'static str,
            features: [&'static str; 5],
        }
        #[derive(serde::Serialize)]
        struct MultiBuildInfo {
            #[serde(flatten)]
            provenance: rtdb_types::BuildInfo,
            hosted_protocol: u32,
            hosted_configuration_fields: serde_json::Value,
            #[serde(skip_serializing_if = "Option::is_none")]
            capabilities: Option<HostedCapabilities>,
            pgwire_arrow_copy_out: bool,
        }
        let report = MultiBuildInfo {
            provenance: rtdb_types::compiled_build_info(),
            hosted_protocol: if cfg!(feature = "dynamodb") { 231 } else { 60 },
            hosted_configuration_fields: serde_json::from_str(rtdb_server::config::HOSTED_CONFIGURATION_FIELDS)
                .expect("the embedded hosted configuration contract is valid JSON"),
            // Bijection speaks only the ordered-bytes store; scoped store
            // grants admit its workload issuer's fence and provisioning
            // sessions inside their key scopes.
            capabilities: cfg!(feature = "dynamodb").then_some(HostedCapabilities {
                api: rtdb_flight_sql::STORE_API,
                features: [
                    rtdb_flight_sql::STORE_SCOPED_GRANTS_FEATURE,
                    "store.funded-journal-v1",
                    "store.signed-application-v1",
                    "store.hosted-recovery-v1",
                    "store.writer-handoff-v1",
                ],
            }),
            pgwire_arrow_copy_out: true,
        };
        let mut output = std::io::stdout().lock();
        serde_json::to_writer(&mut output, &report).map_err(|error| io(std::io::Error::other(error)))?;
        use std::io::Write as _;
        return writeln!(output).map_err(io);
    }
    let arguments = Arguments::parse(command, rest)?;
    let cancellation = CancellationToken::new();
    { let cancellation = cancellation.clone(); tokio::spawn(async move { shutdown_signal().await; cancellation.cancel(); }); }
    match command.as_str() {
        "help" | "--help" | "-h" => { print!("{HELP}"); Ok(()) }
        "serving-resolver" => {
            let authority = rtdb_server::multi::activation::ActivationAuthority::regional_reader(
                Path::new(arguments.required("activation-profile")?), required_uuid(&arguments, "activation-authority")?,
            )?;
            let tls = rtdb_server::tls::from_pem_identity_with_clients(
                &std::fs::read(arguments.required("certificate")?).map_err(io)?,
                &std::fs::read(arguments.required("private-key")?).map_err(io)?,
                &std::fs::read(arguments.required("client-ca")?).map_err(io)?,
            )?;
            let listener = tokio::net::TcpListener::bind(arguments.address("listen", "127.0.0.1:7010")?).await.map_err(io)?;
            rtdb_multi::serving_resolver::serve(listener, tls, authority, cancellation).await
        }
        "initialize-directory" => MemoryDirectory::initialize(std::path::Path::new(arguments.required("state")?)),
        "commission-replay-replicas" | "check-replay-replicas" => {
            let binding = rtdb_multi::deployment::ProtectedStorage::read(Path::new(arguments.required("binding")?))?;
            let journal_path = arguments.required("journal")?;
            let journal_binding = rtdb_server::config::JournalFile::read(Path::new(journal_path))?;
            let journal = rtdb_server::multi::root_stream::connect_journal(&journal_binding)?;
            let domains = journal.verified_failure_domains(journal_binding.root).await.map_err(|error| Anomaly::new(
                AnomalyCategory::Unavailable, "rtdb.multi/journal-replicas", format!("The bound journal has no verified three-domain ensemble: {error:?}"),
            ))?;
            if command == "commission-replay-replicas" { binding.commission().await?; }
            let (replay, vault) = binding.inspect().await?;
            println!("{}", serde_json::json!({"replay_namespace": replay, "vault_namespace": vault, "journal_domains": domains}));
            Ok(())
        }
        "commission-application-funding" => {
            use rtdb_server::{config::JournalFile, multi::{activation::ActivationAuthority, root_stream::connect_journal}};
            let binding = JournalFile::read(Path::new(arguments.required("journal")?))?;
            let funding_binding = JournalFile::read(Path::new(arguments.required("funding-journal")?))?;
            let authority = ActivationAuthority::for_bound_cell_operator(&binding).await?;
            let application = connect_journal(&binding)?;
            let funding = connect_journal(&funding_binding)?;
            let directory = directory(arguments.required("directory")?).await?;
            let key = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let placement = admin::commission_application_funding(
                directory.as_ref(), authority.as_ref(), application.as_ref(), funding.as_ref(), arguments.required("name")?, &key,
            ).await?;
            println!("{}", serde_json::to_string(&placement).map_err(|error| io(std::io::Error::other(error)))?);
            Ok(())
        }
        "recover-alias" => {
            let directory = directory(arguments.required("directory")?).await?;
            let capacity = arguments.required("capacity")?.parse().map_err(|_| usage("--capacity requires a nonnegative deployment limit".into()))?;
            let fields = arguments.flags.into_iter().filter(|(name, _)| !matches!(name.as_str(), "directory" | "capacity"))
                .map(|(name, value)| {
                    let value = value.ok_or_else(|| usage(format!("--{name} requires a value")))?;
                    Ok((format!("--{name}"), value))
                }).collect::<Result<_>>()?;
            let placement = rtdb_multi::ArchiveAliasAdmission { directory: directory.as_ref(), capacity };
            let installed = rtdb_server::multi::RecoverAlias::parse(fields)?.run(&placement).await?;
            println!("{installed}");
            Ok(())
        }
        "enable-admission-slots" => {
            let prefix = arguments.required("directory")?.strip_prefix("dynamodb:")
                .filter(|prefix| !prefix.is_empty()).ok_or_else(|| usage("Expected --directory dynamodb:TABLE_PREFIX".into()))?;
            let capacity = arguments.required("capacity")?.parse::<u64>()
                .map_err(|_| usage("--capacity requires a nonnegative deployment limit".into()))?;
            enable_admission_slots(prefix, capacity).await
        }
        "directory" => {
            let directory = MemoryDirectory::open(std::path::Path::new(arguments.required("state")?))?;
            let listener = tokio::net::TcpListener::bind(arguments.address("listen", "127.0.0.1:7001")?).await.map_err(io)?;
            tracing::info!("directory listening on {}", listener.local_addr().map_err(io)?);
            rtdb_directory::serve(listener, directory, cancellation).await
        }
        "node" => {
            let capacity_plan = if arguments.present("placement-capacity-plan") {
                let path = arguments.required("placement-capacity-plan")?;
                Some(Arc::new(read_private_json(path, 16 * 1024 * 1024)?))
            } else {
                None
            };
            let capabilities = cell_secret(&arguments)?;
            let configuration = application_configuration(&arguments)?;
            let directory = directory(arguments.required("directory")?).await?;
            let mut agent = AgentOptions::new(CellStorage::parse(arguments.required("storage-root")?)?);
            agent.application_grants = arguments.present("application-grants");
            agent.placement_capacity_plan = capacity_plan;
            if arguments.present("placement-capacity") {
                agent.placement_capacity = Some(read_private_json(arguments.required("placement-capacity")?, 16 * 1024)?);
            }
            if arguments.present("warm-replica-bytes") {
                agent.warm_replica_bytes = Some(arguments.required("warm-replica-bytes")?.parse()
                    .map_err(|_| usage("--warm-replica-bytes must be a positive number of bytes".into()))?);
            }
            agent.activations_per_second = arguments.number("activations-per-second", agent.activations_per_second)?;
            agent.max_active = arguments.optional("max-active").map(|count| count.parse()).transpose().map_err(|_| usage("--max-active must be a number".into()))?;
            agent.park_after = arguments.optional("park-after").map(|seconds| seconds.parse().map(Duration::from_secs)).transpose().map_err(|_| usage("--park-after must be a number of seconds".into()))?;
            if arguments.present("resident-idle-after") {
                let seconds: u64 = arguments.required("resident-idle-after")?.parse().ok().filter(|seconds| *seconds > 0)
                    .ok_or_else(|| usage("--resident-idle-after must be a positive number of seconds".into()))?;
                agent.resident_idle_after = Some(Duration::from_secs(seconds));
            }
            agent.min_residency = Duration::from_secs(arguments.number("min-residency", 0)?);
            let writer_assignment = arguments.optional("writer-assignment").map(read_writer_input::<rtdb_directory::WriterAssignment>).transpose()?;
            let availability_zone = match &writer_assignment {
                Some(assignment) => assignment.zone.clone(),
                None => arguments.optional("zone").unwrap_or("local").into(),
            };
            if arguments.optional("zone").is_some_and(|zone| zone != availability_zone) {
                return Err(usage("--zone differs from the writer assignment".into()));
            }
            let node = process::start_node(directory, process::NodeSettings {
                writer_assignment, advertise_host: arguments.optional("advertise-host").map(str::to_owned),
                configuration, allocation_limit_bytes: arguments.number("memory-limit", 1usize << 30)?, control: arguments.address("control", "127.0.0.1:0")?,
                availability_zone,
                engine_version: if arguments.present("engine-version") { Some(arguments.required("engine-version")?.to_owned()) } else { None },
                agent, lease: LeaseOptions::default(),
                pool: if arguments.present("isolation") { rtdb_directory::MemberPool::Isolation } else { rtdb_directory::MemberPool::General },
                local_compaction: !arguments.present("no-local-compaction"), capabilities,
                cache_dir: PathBuf::from(arguments.required("cache")?),
            }).await?;
            tracing::info!("node {} serving pgwire on {}, control on {}", node.lease.id(), node.pgwire_address, node.control_address);
            cancellation.cancelled().await;
            node.shutdown().await
        }
        "maintain-application" => {
            let name = arguments.required("deployment")?.to_owned();
            let node = arguments.required("node-control")?;
            let key = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let request = rtdb_multi::control::Request::MaintainApplication { name, parked: None };
            let response = rtdb_multi::control::call(node, &request, Duration::from_secs(30), &key).await?;
            match response {
                rtdb_multi::control::Response::ApplicationMaintained { manifest } => {
                    println!("{}", serde_json::json!({ "manifest": manifest }));
                    Ok(())
                }
                rtdb_multi::control::Response::Refused { code, message } => {
                    Err(Anomaly::new(AnomalyCategory::Unavailable, code, message))
                }
                _ => Err(usage("The node did not acknowledge application maintenance".into())),
            }
        }
        "gateway" => {
            let capabilities = cell_secret(&arguments)?;
            let configuration = application_configuration(&arguments)?;
            let settings = configuration.server.as_ref().and_then(|server| server.ssl.as_ref())
                .ok_or_else(|| usage("The gateway configuration must provide server.ssl".into()))?;
            let tls = rtdb_server::tls::load(settings, &rtdb_columnar::MemoryBudget::new(16 << 20))?;
            let directory = directory(arguments.required("directory")?).await?;
            let listener = tokio::net::TcpListener::bind(arguments.address("listen", "127.0.0.1:5432")?).await.map_err(io)?;
            tracing::info!("gateway listening on {}", listener.local_addr().map_err(io)?);
            let mut options = gateway::GatewayOptions {
                tls: Some(tls.clone()),
                ..gateway::GatewayOptions::new(capabilities)
            };
            options.maximum_connections = arguments.number("max-connections", options.maximum_connections)?;
            options.maximum_connections_per_deployment = arguments.number("max-connections-per-deployment", options.maximum_connections_per_deployment)?;
            options.maximum_buffered_bytes = arguments.number("max-buffered-bytes", options.maximum_buffered_bytes)?;
            options.shutdown_grace = Duration::from_secs(arguments.number("shutdown-grace", 0u64)?);
            let flight = if arguments.present("flight-listen") {
                let endpoint = arguments.required("flight-listen")?.parse::<SocketAddr>()
                    .map_err(|_| usage("--flight-listen must be HOST:PORT".into()))?;
                let flight = tokio::net::TcpListener::bind(endpoint).await.map_err(io)?;
                tracing::info!("Flight SQL gateway listening on {}", flight.local_addr().map_err(io)?);
                Some(flight)
            } else { None };
            let has_flight = flight.is_some();
            let load_listener = arguments.present("load-listen")
                .then(|| arguments.address("load-listen", "127.0.0.1:0")).transpose()?;
            let load = (load_listener.is_some() || arguments.present("install-capacity")).then(|| {
                let observer = Arc::new(gateway::GatewayLoad::default());
                options.load = Some(observer.clone());
                observer
            });
            let local_load = load_listener.zip(load.clone());
            let serving_load = async {
                match local_load {
                    Some((address, observer)) => observer.serve(address, has_flight, cancellation.clone()).await,
                    None => Ok(()),
                }
            };
            let flight = async {
                match flight {
                    Some(flight) => {
                        let mut options = options.clone();
                        if let Some(path) = arguments.optional("flight-proxy-ca-file") {
                            options.tls = Some(Arc::new(rtdb_server::tls::with_optional_client_ca(
                                &tls, &std::fs::read(path).map_err(io)?,
                            )?));
                        }
                        rtdb_multi::flight_gateway::serve(flight, Arc::clone(&directory), options, cancellation.clone()).await
                    },
                    None => Ok(()),
                }
            };
            let serving = gateway::serve(listener, directory.clone(), options.clone(), cancellation.clone());
            let install_capacity = if arguments.present("install-capacity") {
                if !arguments.present("install-listen") {
                    return Err(usage("--install-capacity requires --install-listen".into()));
                }
                Some(arguments.required("install-capacity")?.parse().map_err(|_| usage("--install-capacity must be a nonnegative integer".into()))?)
            } else {
                None
            };
            if arguments.present("install-listen") {
                let storage = CellStorage::parse(arguments.required("storage-root")?)?;
                let mut installer = Box::pin(rtdb_multi::install::Installer::from_file(
                    std::path::Path::new(arguments.required("install-token-file")?),
                    arguments.optional("disposal-token-file").map(std::path::Path::new),
                    arguments.required("install-org")?.to_owned(),
                    &configuration,
                    storage,
                    install_capacity,
                    rtdb_multi::control::ControlKey(options.capabilities.clone()),
                )).await?;
                if let Some(load) = load { installer = installer.with_gateway_load(load, has_flight); }
                let installs = tokio::net::TcpListener::bind(arguments.address("install-listen", "127.0.0.1:0")?).await.map_err(io)?;
                let installation = rtdb_multi::install::serve(installs, tls.clone(), directory.clone(), Arc::new(installer), cancellation.clone());
                tokio::try_join!(serving, flight, installation, serving_load)?;
            } else {
                tokio::try_join!(serving, flight, serving_load)?;
            }
            Ok(())
        }
        "controller" => {
            let control = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let directory = directory(arguments.required("directory")?).await?;
            let load_limits = load_limits(&arguments, "rebalance-")?;
            let protected_placement = arguments.present("protected-placement");
            if protected_placement {
                let demand = read_private_json(arguments.required("protected-placement")?, 16 * 1024)?;
                directory.change_capacity(rtdb_directory::CapacityChange::Initialize { demand }).await?;
            }
            let default_moves = if load_limits.enabled() || protected_placement { 8 } else { 0 };
            let options = admin::ControllerOptions { rebalance_moves: arguments.number("rebalance", default_moves)?,
                load_limits, protected_placement, ..admin::ControllerOptions::new(control) };
            admin::run_controller(directory, options, cancellation).await;
            Ok(())
        }
        "reaper" => {
            let configuration = application_configuration(&arguments)?;
            let storage = CellStorage::parse(arguments.required("storage-root")?)?;
            let control = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let directory = directory(arguments.required("directory")?).await?;
            let recovery = arguments.optional("application-recovery-config").map(PathBuf::from);
            tokio::spawn(async move {
                Box::pin(rtdb_multi::process::run_application_reaper(
                    directory, configuration, storage, control, recovery.as_deref(), cancellation,
                )).await
            }).await.map_err(|error| Anomaly::fault("rtdb.multi/reaper-worker", error.to_string()))?
        }
        "settle-pool-predecessor" => {
            let file = std::fs::File::open(arguments.required("request")?).map_err(io)?;
            let mut bytes = Vec::new();
            file.take(16_385).read_to_end(&mut bytes).map_err(io)?;
            if bytes.len() > 16_384 { return Err(usage("Pool settlement request exceeds 16 KiB".into())); }
            let request = serde_json::from_slice::<process::PoolSettlementRequest>(&bytes)
                .map_err(|_| usage("Invalid pool settlement request".into()))?;
            let binding = rtdb_server::config::JournalFile::read(Path::new(arguments.required("journal")?))?;
            let profile = PathBuf::from(arguments.required("activation-profile")?);
            let vault = PathBuf::from(arguments.required("key-vault")?);
            let storage = CellStorage::parse(arguments.required("storage-root")?)?;
            let receipt = Box::pin(process::settle_pool_predecessor(request, &profile, &binding, &vault, storage)).await?;
            println!("{}", serde_json::to_string(&receipt).expect("a pool receipt serializes"));
            Ok(())
        }
        "move" => {
            let control = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let directory = directory(arguments.required("directory")?).await?;
            admin::move_deployment(directory.as_ref(), arguments.required("name")?, &rtdb_directory::MemberId(arguments.required("to")?.into()), &control).await
        }
        "move-observed-holder" => {
            let file = std::fs::File::open(arguments.required("observation")?).map_err(io)?;
            let mut bytes = Vec::new();
            file.take(16_385).read_to_end(&mut bytes).map_err(io)?;
            if bytes.len() > 16_384 {
                return Err(usage("Holder observation exceeds 16 KiB".into()));
            }
            let original = serde_json::from_slice::<admin::HolderObservation>(&bytes)
                .map_err(|_| usage("Invalid holder observation".into()))?;
            let directory = directory(arguments.required("directory")?).await?;
            let target = rtdb_directory::MemberId(arguments.required("to")?.into());
            let control = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let successor = admin::move_observed_holder(directory.as_ref(), &original, &target, &control).await?;
            println!("{}", serde_json::to_string(&successor).expect("a holder observation serializes"));
            Ok(())
        }
        "pin-engine" => {
            let version = match (arguments.present("clear"), arguments.present("version")) {
                (false, true) => Some(arguments.required("version")?),
                (true, false) if arguments.optional("clear").is_none() => None,
                _ => return Err(usage("Specify exactly one of --version VERSION or --clear".into())),
            };
            let directory = directory(arguments.required("directory")?).await?;
            admin::pin_engine(directory.as_ref(), arguments.required("name")?, version).await.map(|_| ())
        }
        "roll-engine" => {
            let directory = directory(arguments.required("directory")?).await?;
            for member in admin::roll_engine(directory.as_ref(), arguments.required("version")?).await? { println!("{member}"); }
            Ok(())
        }
        "unquarantine" => {
            let directory = directory(arguments.required("directory")?).await?;
            admin::unquarantine(directory.as_ref(), arguments.required("name")?).await.map(|_| ())
        }
        "disposal" => {
            let directory = directory(arguments.required("directory")?).await?;
            let id = installation_id(&arguments)?;
            let receipt = directory.deployment(&id.to_string()).await?.and_then(|record| record.disposal);
            println!("{}", serde_json::to_string_pretty(&receipt).expect("a receipt serializes"));
            Ok(())
        }
        "capacity-status" => {
            let key = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let directory = directory(arguments.required("directory")?).await?;
            let zones = arguments.required("zones")?.parse().map_err(|_| usage("--zones requires a count of availability zones".into()))?;
            let status = rtdb_multi::load::capacity_status(directory.as_ref(), load_limits(&arguments, "")?, zones, &key).await?;
            println!("{}", serde_json::to_string_pretty(&status).expect("capacity status serializes"));
            Ok(())
        }
        "status" => {
            let directory = directory(arguments.required("directory")?).await?;
            let target = arguments.number("target-per-node", 1000usize)?;
            let json = if arguments.present("placements-only") {
                serde_json::to_string_pretty(&admin::placement_status(directory.as_ref(), target).await?)
            } else {
                serde_json::to_string_pretty(&admin::cell_status(directory.as_ref(), target).await?)
            };
            println!("{}", json.expect("a status serializes"));
            Ok(())
        }
        "observe-holder" => {
            let directory = directory(arguments.required("directory")?).await?;
            let authority = installation_id(&arguments)?;
            let incarnation = arguments.number("incarnation", 0u64)?;
            if incarnation == 0 {
                return Err(usage("--incarnation must select the original nonzero incarnation".into()));
            }
            let observation = admin::observe_holder(directory.as_ref(), authority, incarnation).await?;
            println!("{}", serde_json::to_string(&observation).expect("a holder observation serializes"));
            Ok(())
        }
        "drain" => {
            let directory = directory(arguments.required("directory")?).await?;
            admin::drain(directory.as_ref(), &rtdb_directory::MemberId(arguments.required("member")?.into())).await?;
            Ok(())
        }
        "settle-owned-holding" => {
            let installation = arguments.required("id")?.parse().map_err(|_| usage("--id must be an installation UUID".into()))?;
            let proof = read_private_json(arguments.required("request")?, 512 * 1024)?;
            let directory = directory(arguments.required("directory")?).await?;
            let key = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            admin::settle_owned_holding(directory.as_ref(), installation, &proof, &key).await
        }
        "quiesce-owned-writer" => {
            let request = read_writer_input(arguments.required("request")?)?;
            let directory = directory(arguments.required("directory")?).await?;
            let key = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let census = rtdb_multi::writer_quiescence::quiesce_owned_writer(directory.as_ref(), &request, &key).await?;
            println!("{}", serde_json::to_string(&census).expect("the owned writer census serializes"));
            Ok(())
        }
        "move-owned-holding" => {
            let request = read_writer_input(arguments.required("request")?)?;
            let directory = directory(arguments.required("directory")?).await?;
            let key = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
            let handoff = admin::move_owned_holding(directory.as_ref(), &request, &key).await?;
            println!("{}", serde_json::to_string(&handoff).expect("the holding handoff serializes"));
            Ok(())
        }
        "resolve-writer-assignment" => {
            let request = read_writer_input(arguments.required("request")?)?;
            let directory = directory(arguments.required("directory")?).await?;
            let member = rtdb_multi::writer_retirement::resolve_writer_assignment(directory.as_ref(), &request).await?;
            println!("{}", serde_json::to_string(&member).expect("the member serializes"));
            Ok(())
        }
        "seal-unused-writer" => {
            let request = read_writer_input(arguments.required("request")?)?;
            let directory = directory(arguments.required("directory")?).await?;
            let sealed = rtdb_multi::writer_retirement::seal_unused_writer(directory.as_ref(), request).await?;
            println!("{}", serde_json::to_string(&sealed).expect("a writer seal serializes"));
            Ok(())
        }
        #[cfg(unix)]
        "commission-writer-retirement" | "writer-retirement-authority" => {
            use rtdb_multi::writer_retirement;
            use rtdb_server::config::JournalFile;

            let owner = read_writer_input(arguments.required("binding")?)?;
            let profile = Path::new(arguments.required("activation-profile")?);
            let application = JournalFile::read(Path::new(arguments.required("application-journal")?))?;
            if command == "commission-writer-retirement" {
                writer_retirement::commission(owner, profile, &application).await
            } else {
                let directory = directory(arguments.required("directory")?).await?;
                let secret = rtdb_multi::control::ControlKey(cell_secret(&arguments)?);
                let socket = Path::new(arguments.required("socket")?);
                writer_retirement::serve(owner, profile, &application, directory, secret, socket, cancellation).await
            }
        }
        "list" => {
            let directory = directory(arguments.required("directory")?).await?;
            let listing = serde_json::json!({ "deployments": directory.deployments().await?, "members": directory.members().await? });
            println!("{}", serde_json::to_string_pretty(&listing).expect("a listing serializes"));
            Ok(())
        }
        other => Err(usage(format!("Unknown command {other}"))),
    }
}

fn read_writer_input<T: serde::de::DeserializeOwned>(path: &str) -> Result<T> {
    read_private_json(path, 16 * 1024)
}

fn read_private_json<T: serde::de::DeserializeOwned>(path: &str, maximum: u64) -> Result<T> {
    let invalid = || usage("Expected a bounded private JSON file".into());
    let metadata = std::fs::symlink_metadata(path).map_err(io)?;
    if !metadata.is_file() || metadata.len() > maximum { return Err(invalid()); }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 { return Err(invalid()); }
    }
    let file = std::fs::File::open(path).map_err(io)?;
    let mut bytes = Vec::new();
    file.take(maximum + 1).read_to_end(&mut bytes).map_err(io)?;
    if bytes.len() as u64 > maximum { return Err(invalid()); }
    serde_json::from_slice(&bytes).map_err(|_| invalid())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn cell_secret(arguments: &Arguments) -> Result<Arc<rtdb_multi::capability::CellSecret>> {
    let path = Path::new(arguments.required("cell-secret")?);
    rtdb_multi::capability::CellSecret::from_file(path).map(Arc::new)
}

async fn directory(spec: &str) -> Result<Arc<dyn Directory>> {
    if let Some(prefix) = spec.strip_prefix("dynamodb:") { return dynamodb(prefix).await; }
    let mut attempts = 0;
    loop {
        match RemoteDirectory::connect(spec).await {
            Ok(directory) => return Ok(directory),
            Err(error) if attempts < 50 => { attempts += 1; let _ = error; tokio::time::sleep(Duration::from_millis(200)).await; }
            Err(error) => return Err(error),
        }
    }
}

#[cfg(feature = "dynamodb")]
async fn dynamodb(prefix: &str) -> Result<Arc<dyn Directory>> {
    let directory = dynamodb_backend(prefix).await?.follow_admission_slots().await?;
    Ok(Arc::new(directory))
}

#[cfg(feature = "dynamodb")]
async fn enable_admission_slots(prefix: &str, capacity: u64) -> Result<()> {
    dynamodb_backend(prefix).await?.enable_admission_slots(capacity).await
}

#[cfg(feature = "dynamodb")]
async fn dynamodb_backend(prefix: &str) -> Result<rtdb_directory::DynamoDirectory> {
    let tables = rtdb_directory::DynamoTables::with_prefix(prefix);
    let directory = match std::env::var("RTDB_DYNAMODB_ENDPOINT") {
        Ok(endpoint) => {
            let directory = rtdb_directory::DynamoDirectory::local(&endpoint, tables);
            directory.create_tables().await?;
            directory
        }
        Err(_) => rtdb_directory::DynamoDirectory::from_sdk_config(
            &aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await, tables,
        ),
    };
    Ok(directory)
}

#[cfg(not(feature = "dynamodb"))]
async fn dynamodb(_: &str) -> Result<Arc<dyn Directory>> {
    Err(Anomaly::unsupported("rtdb.multi/dynamodb", "This binary was built without the dynamodb feature"))
}

#[cfg(not(feature = "dynamodb"))]
async fn enable_admission_slots(_: &str, _: u64) -> Result<()> {
    Err(Anomaly::unsupported("rtdb.multi/dynamodb", "This binary was built without the dynamodb feature"))
}

fn usage(message: String) -> Anomaly { Anomaly::incorrect("rtdb.multi/usage", format!("{message}\n\n{HELP}")) }
fn io(error: std::io::Error) -> Anomaly { Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.multi/io", error.to_string()) }

fn load_limits(arguments: &Arguments, prefix: &str) -> Result<rtdb_multi::load::LoadLimits> {
    let limit = |name| -> Result<Option<std::num::NonZeroU64>> {
        let flag = format!("{prefix}{name}");
        if !arguments.present(&flag) { return Ok(None); }
        arguments.required(&flag)?.parse().map(Some)
            .map_err(|_| usage(format!("--{flag} must be a positive integer")))
    };
    Ok(rtdb_multi::load::LoadLimits {
        write_bytes_per_second: limit("write-bytes-per-second")?,
        query_cpu_millis_per_second: limit("query-cpu-ms-per-second")?,
        tail_bytes: limit("tail-bytes")?,
        cache_bytes: limit("cache-bytes")?,
    })
}
