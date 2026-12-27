#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![recursion_limit = "256"]

//! The RTDB cell processes (SPEC §6.1, SPEC r4 §3.3): `rtdb run --config FILE` runs the node, worker, read follower,
//! ingress (the edge) or control process its configuration document names.
//! Operator commands use Control’s dedicated `rtdb.operator.v1` listener.
//! The operator certificate binds the caller to a name within that cell.
//!
//! The edge splices pgwire and terminates HTTP/2 with its ingress certificate.
//! No process keeps durable state (R2).

mod errors;
mod arguments;
mod provenance;
mod grant_root;
mod store_admission;
mod members;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arguments::{Arguments, help, io, usage};
use rtdb_cell::peer::parse_db_id;
use rtdb_adapter_server::admin::root_admin::OperatorDialer;
use rtdb_deploy::config::{Config, LocalProcess, Process};
use rtdb_deploy::deployment::Deployment;
use rtdb_deploy::providers;
use rtdb_host::driver::Addresses;
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

const LOCAL_PROCESS_PROTOCOL: u32 = 3;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> std::process::ExitCode {
    rtdb_effects::panics::withhold_panic_values();
    use std::process::ExitCode;
    // Every command, because an operator's holds a private key or credentials too (X-6).
    if let Err(error) = rtdb_effects::core_dumps::disable() {
        eprintln!("Could not turn off core dumps: {error}");
        return ExitCode::FAILURE;
    }
    let runtime = match tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_engine::process_runtime::WORKER_STACK_BYTES).enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => { eprintln!("{error}"); return ExitCode::FAILURE; }
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let result = runtime.block_on(execute(arguments));
    runtime.shutdown_timeout(Duration::ZERO);
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{}: {}", error.code, error.message.as_deref().unwrap_or(""));
            ExitCode::FAILURE
        }
    }
}

/// `head-look` and `birth-look` answer by their exit codes. Every other command succeeds or fails.
async fn execute(arguments: Vec<String>) -> Result<std::process::ExitCode> {
    match arguments.split_first() {
        Some((command, arguments)) if command == "head-look" =>
            head_look(&Arguments::parse(command, arguments)?, &rtdb_effects::system::effects()).await,
        Some((command, arguments)) if command == "birth-look" =>
            birth_look(&Arguments::parse(command, arguments)?, &rtdb_effects::system::effects()).await,
        _ => run(arguments).await.map(|()| std::process::ExitCode::SUCCESS),
    }
}

fn asked_head(arguments: &Arguments) -> Result<rtdb_head_look::AskedHead> {
    rtdb_head_look::AskedHead::new(
        arguments.required("cell")?, arguments.required("domain")?, parse_db_id(arguments.required("db-id")?)?,
    )
}

/// `birth-look`: prints the birth of one database as its first writer signed it, with the caller's own AWS credentials. It prints
/// nothing else of the head, and asks no pool and no node.
async fn birth_look(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<std::process::ExitCode> {
    use rtdb_head_look::BirthLook;
    let asked = asked_head(arguments)?;
    let looked = providers::look_at_signed_birth(
        arguments.required("bucket")?, arguments.required("region")?, &asked,
        &rtdb_deploy::secret::Environment::from_process(), effects,
    ).await?;
    print(&match &looked {
        BirthLook::Signed(birth) => serde_json::json!({
            "answer": "signed", "database_id": arguments.required("db-id")?,
            "birth_evidence": rtdb_value::ordered_hex::hex_bytes(
                &rtdb_adapter_server::protocol::seal_evidence::birth_evidence_bytes(birth)?,
            ),
        }),
        BirthLook::Unsigned => serde_json::json!({ "answer": "unsigned" }),
        BirthLook::NeverBorn => serde_json::json!({ "answer": "never_born" }),
        BirthLook::Unreadable { because } => serde_json::json!({ "answer": "unreadable", "because": because }),
    })?;
    Ok(std::process::ExitCode::from(looked.exit_code()))
}

/// `head-look`: reads the head of one database with the caller's own AWS credentials, and asks no pool and no node.
async fn head_look(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<std::process::ExitCode> {
    let number = |name: &str| if arguments.present(name) { arguments.required_number::<u64>(name).map(Some) } else { Ok(None) };
    let named = rtdb_head_look::told_end::NamedPlace { head_version: number("head-version")?, position: number("position")? };
    let asked = asked_head(arguments)?;
    let looked = providers::look_at_head(
        arguments.required("bucket")?, arguments.required("region")?, &asked, named,
        &rtdb_deploy::secret::Environment::from_process(), effects,
    ).await?;
    print(&looked.report)?;
    Ok(std::process::ExitCode::from(looked.exit_code))
}

async fn run(arguments: Vec<String>) -> Result<()> {
    let Some((command, arguments)) = arguments.split_first() else {
        return Err(usage("A command is required".into()));
    };
    if let Some(handled) = run_special(command, arguments).await {
        return handled;
    }
    let parsed = Arguments::parse(command, arguments)?;
    run_parsed(command, &parsed, rtdb_effects::system::effects()).await
}

async fn run_special(command: &str, arguments: &[String]) -> Option<Result<()>> {
    match command {
        "--build-info" => Some(print_build_info()),
        "iam-policy" => Some(run_iam_policy(arguments)),
        "grant-root" => Some(run_grant_root_subcommand(arguments).await),
        "store-admission" => Some(run_store_admission_subcommand(arguments).await),
        _ => None,
    }
}

fn print_build_info() -> Result<()> {
    #[derive(serde::Serialize)]
    struct BuildInfo {
        #[serde(flatten)]
        provenance: provenance::BuildInfo,
        local_process_protocol: u32,
    }
    print(&BuildInfo {
        provenance: provenance::compiled_build_info(),
        local_process_protocol: LOCAL_PROCESS_PROTOCOL,
    })
}

fn run_iam_policy(arguments: &[String]) -> Result<()> {
    let root = match arguments {
        [root] => rtdb_deploy::iam::Root::parse(root),
        _ => None,
    };
    let Some(root) = root else { return Err(usage("iam-policy takes one root, cell or pool".into())) };
    print!("{}", rtdb_deploy::iam::terraform_template(root));
    Ok(())
}

async fn run_grant_root_subcommand(arguments: &[String]) -> Result<()> {
    let Some((action, arguments)) = arguments.split_first().filter(|(action, _)| grant_root::ACTIONS.contains(&action.as_str())) else {
        return Err(usage(format!("grant-root takes one of {}", grant_root::ACTIONS.join(", "))));
    };
    let parsed = Arguments::parse(&format!("grant-root {action}"), arguments)?;
    grant_root::grant_root(action, &parsed, &rtdb_effects::system::effects()).await
}

async fn run_store_admission_subcommand(arguments: &[String]) -> Result<()> {
    let Some((action, arguments)) = arguments.split_first().filter(|(action, _)| store_admission::ACTIONS.contains(&action.as_str())) else {
        return Err(usage(format!("store-admission takes one of {}", store_admission::ACTIONS.join(", "))));
    };
    let parsed = Arguments::parse(&format!("store-admission {action}"), arguments)?;
    store_admission::store_admission(action, &parsed, &rtdb_effects::system::effects()).await
}

async fn run_parsed(command: &str, arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    match command {
        "help" | "--help" | "-h" => { print!("{}", help()); Ok(()) }
        "run" => run_process(arguments, effects).await,
        "admin" | "members" | "move" | "drain" | "destroyed-region" | "failover-region" => {
            run_operator_command(command, arguments, &effects).await
        }
        "due-signing-key" | "destroyed-keeper-store" | "ended-node-logs"
        | "bind-pool-domain" | "move-domain-media" | "pool-domains" => {
            run_storage_command(command, arguments, &effects).await
        }
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

async fn run_operator_command(command: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    match command {
        "admin" => {
            let request = serde_json::from_str(arguments.required("request")?)
                .map_err(|error| usage(format!("--request is not an admin request: {error}")))?;
            let reply = operator_dialer(arguments, effects).await?
                .request_admin(arguments.required("control")?, request).await?;
            print(&reply)
        }
        "members" => {
            let dialer = operator_dialer(arguments, effects).await?;
            print(&members::read(&dialer, arguments.required("control")?).await?)
        }
        "move" => {
            let to = arguments.optional("to").map(str::to_owned);
            let db_id = parse_db_id(arguments.required("db-id")?)?;
            operator_dialer(arguments, effects).await?
                .move_database(arguments.required("control")?, arguments.required("pool")?, arguments.required("node")?, db_id, to).await
        }
        "drain" => {
            operator_dialer(arguments, effects).await?
                .drain(arguments.required("control")?, arguments.required("pool")?, arguments.required("node")?).await
        }
        "destroyed-region" => destroyed_region(arguments, effects).await,
        "failover-region" => failover_region(arguments, effects).await,
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

async fn run_storage_command(command: &str, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    match command {
        "due-signing-key" => due_signing_key(arguments, effects).await,
        "destroyed-keeper-store" => destroyed_keeper_store(arguments, effects).await,
        "ended-node-logs" => ended_node_logs(arguments, effects).await,
        "bind-pool-domain" => providers::bind_pool_domain(
            &arguments.config()?.deployment, arguments.required("pool")?, effects,
        ).await,
        "move-domain-media" => {
            let from = arguments.document("from")?;
            providers::move_domain_media(&from.deployment, &arguments.config()?.deployment, effects).await
        }
        "pool-domains" => {
            let bindings = providers::pool_domains(
                &arguments.config()?.deployment, arguments.required("pools")?.split(','), effects,
            ).await?;
            print(&serde_json::json!({"node_pools": bindings}))
        }
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

/// `run`: the process the document names, on the deployment it names.
async fn run_process(arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let ready = local_ready_file(arguments, &config)?;
    install_process_logging(&config)?;
    rtdb_engine::process_runtime::remove_abandoned_files();
    let cancellation = process_cancellation(arguments)?;
    let payload: fn(&Addresses) -> serde_json::Value = match &config.process {
        Process::Local(process) => return run_local(&config.deployment, process, effects, ready, cancellation).await,
        Process::Node(_) => |addresses| node_ready_payload(addresses, None),
        Process::Control(_) => |addresses| serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "probe": addresses.probe.as_ref().map(ToString::to_string),
            "operator": addresses.operator.as_ref().map(ToString::to_string),
            "peer": addresses.peer.as_ref().map(ToString::to_string),
        }),
        Process::Follower(_) => |addresses| serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "probe": addresses.probe.as_ref().map(ToString::to_string),
            "peer": addresses.peer.as_ref().map(ToString::to_string),
            "node": addresses.node,
        }),
        Process::Worker(_) | Process::Ingress(_) => |addresses| serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "probe": addresses.probe.as_ref().map(ToString::to_string),
            "listen": addresses.listen.iter().map(ToString::to_string).collect::<Vec<_>>(),
        }),
    };
    let spec = config.spec(now(&effects))?;
    let providers = providers::providers(&config.deployment, &config.process, effects).await?;
    let (handle, driver) = rtdb_host::assemble::assemble(spec, providers).await?;
    let mut running = tokio::spawn(driver.run());
    if let Some(path) = ready {
        let mut lifecycle = handle.lifecycle();
        let served = tokio::select! {
            biased;
            addresses = lifecycle.serving() => addresses,
            () = cancellation.cancelled() => Err(Anomaly::from_code(crate::errors::LOCAL_MEMBERSHIP, "The local process stopped before it served")),
        };
        let published = served.and_then(|addresses| publish_ready(path, &payload(&addresses)));
        if let Err(error) = published {
            handle.kill();
            let _ = running.await;
            return Err(error);
        }
    }
    tokio::select! {
        biased;
        () = cancellation.cancelled() => handle.shutdown(),
        finished = &mut running => return driver_result(finished),
    }
    driver_result(running.await)
}

/// Supervises the two local hosts for the lifetime of the CLI invocation.
async fn run_local(
    deployment: &Deployment, process: &LocalProcess, effects: rtdb_effects::Effects,
    ready: Option<&Path>, cancellation: CancellationToken,
) -> Result<()> {
    let wall = std::sync::Arc::clone(effects.wall());
    let (control_spec, node_spec) = process.specs(deployment, now(&effects))?;
    let (control_providers, node_providers) = providers::local_providers(deployment, process, effects).await?;
    let (control, control_driver) = rtdb_host::assemble::assemble(control_spec, control_providers).await?;
    let (node, node_driver) = match rtdb_host::assemble::assemble(node_spec, node_providers).await {
        Ok(node) => node,
        Err(error) => {
            control.kill();
            let _ = control_driver.run().await;
            return Err(error);
        }
    };
    let mut running = tokio::task::JoinSet::new();
    running.spawn(control_driver.run());
    running.spawn(node_driver.run());

    let mut control_lifecycle = control.lifecycle();
    let mut node_lifecycle = node.lifecycle();
    let publish = async {
        if let Some(path) = ready {
            let (control_addrs, node_addrs) = tokio::try_join!(control_lifecycle.serving(), node_lifecycle.serving())?;
            if process.node.pool_class.is_some()
                && let Some(pool) = node.pool()
            {
                control.wait_for_pool_capacity(pool, wall.as_ref()).await;
            }
            let peer = control_addrs.peer.as_ref().ok_or_else(|| {
                Anomaly::from_code(crate::errors::LOCAL_MEMBERSHIP, "The local control host reported no peer endpoint")
            })?;
            let endpoint = control_addrs.operator.as_ref().ok_or_else(|| {
                Anomaly::from_code(crate::errors::LOCAL_MEMBERSHIP, "The local control host reported no operator endpoint")
            })?;
            publish_ready(path, &node_ready_payload(&node_addrs, Some((peer, endpoint))))?;
        }
        std::future::pending::<Result<()>>().await
    };
    let mut result = tokio::select! {
        biased;
        () = cancellation.cancelled() => Ok(()),
        Some(finished) = running.join_next() => driver_result(finished),
        result = publish => result,
    };
    node.shutdown();
    control.shutdown();
    while let Some(finished) = running.join_next().await {
        result = result.and(driver_result(finished));
    }
    result
}

/// How a serving process ended. `main` prints this to the process's log, so a failure keeps its code and loses its text,
/// which can quote what the process served.
fn driver_result(finished: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    finished.map_err(|error| Anomaly::from_code(crate::errors::DRIVER, rtdb_effects::task_stopped(&error)))?
        .map_err(|error| Anomaly::from_code(error.code, "The process failed. Its text is withheld because it can quote data"))
}

/// Every role logs through one `tracing` subscriber: a local cell's processes write to stderr, beside the
/// supervisor's ready-file handshake, and a cloud process writes to stdout for its log collector.
fn install_process_logging(config: &Config) -> Result<()> {
    use rtdb_cli::cli_step::{LogDestination, process_log_destination};
    use rtdb_host::host_effects::{install_logging, process_environment};
    use rtdb_host::logging::{LogConfig, LogOutput};
    let output = match process_log_destination(config.is_local()) {
        LogDestination::Stderr => LogOutput::Stderr,
        LogDestination::Stdout => LogOutput::Stdout,
    };
    install_logging(LogConfig::from_environment(process_environment())?, output)
}

fn node_ready_payload(addresses: &Addresses, control: Option<(&rtdb_net::NetAddress, &rtdb_net::NetAddress)>) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    let mut set = |field: &str, value: serde_json::Value| payload.insert(field.to_owned(), value);
    let text = |address: &Option<rtdb_net::NetAddress>| serde_json::json!(address.as_ref().map(ToString::to_string));
    set("format", serde_json::json!(LOCAL_PROCESS_PROTOCOL));
    set("probe", text(&addresses.probe));
    set("peer", text(&addresses.peer));
    set("node", serde_json::json!(addresses.node));
    set("client", text(&addresses.client));
    set("localPgwire", text(&addresses.local_pgwire));
    set("localGrpc", text(&addresses.local_grpc));
    if let Some((peer, operator)) = control {
        set("controlPeer", serde_json::Value::String(peer.to_string()));
        set("operator", serde_json::Value::String(operator.to_string()));
    }
    serde_json::Value::Object(payload)
}

fn now(effects: &rtdb_effects::Effects) -> SystemTime {
    effects.wall().now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH)
}

/// Builds a mutual TLS dialer for one operator command (`admin`, `move`, or `drain`).
async fn operator_dialer(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<OperatorDialer> {
    let (trust, source) = arguments.operator()?;
    let environment = rtdb_deploy::secret::Environment::from_process();
    let identity = providers::open_operator(&trust, &source, &environment, effects).await?;
    Ok(OperatorDialer::new(Arc::new(rtdb_net::MemberNetwork::new(effects.monotonic().clone())), identity, rtdb_cell_records::timing::ACT_TIMEOUT, Arc::clone(effects.wall())))
}

fn print(answer: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(answer).map_err(|error| Anomaly::from_code(crate::errors::OPERATOR, error.to_string()))?);
    Ok(())
}

/// `due-signing-key`: provisions or rotates the pool's wrapped due-ticket signing key, kept in the key home of the
/// document's storage domain, which must be the pool's before the key is stored and still once it is.
async fn due_signing_key(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let scope = rtdb_identity::PoolAddress::new(arguments.required("cell")?, arguments.required("pool")?)?;
    let pool = rtdb_cell::peer::own_pool(&scope)?;
    let version = arguments.required_number("version")?;
    let bound = providers::Bound::open(&config.deployment, effects.clone()).await?;
    let space = providers::register_store(&bound).await?;
    let records = rtdb_cell_records::records::ControlRecords::new(space.clone());
    let opened = config.deployment.binding()?;
    records.confirm_pool_domain(&pool, &opened).await?;
    let keys = providers::key_home(&bound).await?.due_signing_keys(&scope.cell, &scope.pool)?;
    rtdb_cell_records::grant_roots::GrantRoots::new(space, rtdb_cell::peer::own_cell(&scope))
        .activate_signer(&pool, version, &keys, records.confirm_pool_domain(&pool, &opened)).await
}

/// `destroyed-keeper-store`: records an operator's statement that one keeper's store no longer exists.
async fn destroyed_keeper_store(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let cell = rtdb_cell_records::records::Cell::new(arguments.required("cell")?);
    let destroyed = rtdb_cell_records::records::DestroyedKeeperStore {
        keeper: arguments.required("keeper")?.parse().map_err(|_| usage("--keeper must be a UUID".into()))?,
        store: arguments.required("store")?.parse().map_err(|_| usage("--store must be a UUID".into()))?,
        statement: arguments.required("statement")?.to_owned(),
    };
    let bound = providers::Bound::open(&config.deployment, effects.clone()).await?;
    rtdb_cell_records::records::ControlRecords::new(providers::register_store(&bound).await?)
        .record_destroyed_keeper_store(&cell, &destroyed).await
}

/// `ended-node-logs`: records an operator's statement that what the logs of an ended node still held is given up.
async fn ended_node_logs(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let cell = rtdb_cell_records::records::Cell::new(arguments.required("cell")?);
    let pool = rtdb_cell_records::records::Pool::new(arguments.required("pool")?);
    let node = rtdb_cell_records::records::NodeId::new(arguments.required("node")?);
    let bound = providers::Bound::open(&config.deployment, effects.clone()).await?;
    let now = rtdb_cell_records::timing::wall_millis(effects.wall().as_ref());
    rtdb_cell_records::records::ControlRecords::new(providers::register_store(&bound).await?)
        .give_up_node_logs(&cell, &pool, &node, arguments.required("statement")?, now).await
}

/// What the owner of the legal holds decided about a lost cell.
fn region_holds(arguments: &Arguments) -> Result<rtdb_adapter_api::operator::v1::RegionHoldDecision> {
    use rtdb_adapter_api::{operator::v1::RegionHoldDecision, told::holds::RegionRuling};
    let digest = |flag: &str| rtdb_value::ordered_hex::parse_hex_bytes::<32>(arguments.required(flag)?)
        .ok_or_else(|| usage(format!("--{flag} must be 64 hexadecimal digits")));
    let ruling = match arguments.required("holds")? {
        "none-stand" => RegionRuling::NoneStands {
            readings: digest("readings")?,
            read_micros: arguments.required("read-micros")?.parse().map_err(|_| usage("--read-micros must be a whole number".into()))?,
        },
        "released" => RegionRuling::Released { statement: digest("release")? },
        _ => return Err(usage("--holds must be none-stand or released".into())),
    };
    Ok(RegionHoldDecision::of(&ruling))
}

/// `destroyed-region`: has Control sign and record that everything a lost cell stored is destroyed. Prints the statement
/// that stands, which can be an earlier one.
async fn destroyed_region(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let recorded = operator_dialer(arguments, effects).await?.record_destroyed_region(arguments.required("control")?,
        rtdb_adapter_api::operator::v1::RecordDestroyedRegionRequest {
            database_id: parse_db_id(arguments.required("db-id")?)?.0.to_vec(),
            source_cell: arguments.required("lost-cell")?.to_owned(),
            loss_operation_id: parse_db_id(arguments.required("loss")?).map_err(|_| usage("--loss must be a UUID".into()))?.0.to_vec(),
            statement: arguments.required("statement")?.to_owned(),
            holds: Some(region_holds(arguments)?),
        }).await?;
    print(&serde_json::json!({
        "lost_cell": recorded.source_cell, "loss": arguments.required("loss")?, "recorded_by": recorded.replacement_cell,
        "statement": recorded.statement, "recorded_micros": recorded.recorded_micros,
    }))
}

/// `failover-region`: has Control take over databases of a lost cell. Prints the certificate, which is signed only when each of
/// them has its end.
async fn failover_region(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    use rtdb_adapter_api::admin_v1::{FailoverRegionRequest, TakeOver, failed_over_database::Outcome};
    use rtdb_value::ordered_hex::parse_hex_bytes;
    let id = |text: &str, flag: &str| Ok::<_, Anomaly>(parse_db_id(text).map_err(|_| usage(format!("--{flag} takes UUIDs")))?.0.to_vec());
    let databases = arguments.required("databases")?.split(',').map(|pair| {
        let (lost, replacement) = pair.split_once('=').ok_or_else(|| usage("--databases takes LOST=NEW pairs".into()))?;
        Ok(TakeOver { lost_database_id: id(lost, "databases")?, replacement_database_id: id(replacement, "databases")? })
    }).collect::<Result<_>>()?;
    let certificate = operator_dialer(arguments, effects).await?.failover_region(arguments.required("control")?, FailoverRegionRequest {
        operation_id: id(arguments.required("loss")?, "loss")?,
        lost_cell: arguments.required("lost-cell")?.to_owned(),
        manifest_digest: parse_hex_bytes::<32>(arguments.required("manifest")?)
            .ok_or_else(|| usage("--manifest must be 64 hexadecimal digits".into()))?.to_vec(),
        databases,
    }).await?;
    let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    print(&serde_json::json!({
        "lost_cell": certificate.lost_cell, "loss": hex(&certificate.operation_id), "replacement_cell": certificate.replacement_cell,
        "manifest": hex(&certificate.manifest_digest), "writer_generation": certificate.writer_generation,
        "images_readable_until_micros": certificate.images_readable_until_micros,
        "databases": certificate.databases.iter().map(|database| serde_json::json!({
            "lost": hex(&database.lost_database_id), "replacement": hex(&database.replacement_database_id),
            "outcome": match &database.outcome {
                Some(Outcome::Serves(serves)) => serde_json::json!({ "serves": { "covered_version": serves.covered_version } }),
                Some(Outcome::IdSpent(_)) => serde_json::json!("id_spent"),
                None => serde_json::Value::Null,
            },
        })).collect::<Vec<_>>(),
        "control_spki": hex(&certificate.control_spki), "signature": hex(&certificate.signature),
    }))
}

/// `--ready-file`, an absolute path, for a local cell's process only.
fn local_ready_file<'a>(arguments: &'a Arguments, config: &Config) -> Result<Option<&'a Path>> {
    use rtdb_cli::cli_step::{LocalReadyDecision, local_ready_decision};
    let ready_raw = arguments.optional("ready-file");
    let ready_is_absolute = match ready_raw {
        Some(path) => Path::new(path).is_absolute(),
        None => false,
    };
    match local_ready_decision(
        arguments.present("ready-file"),
        arguments.present("parent-stdin"),
        arguments.optional("parent-stdin").is_some(),
        config.is_local(),
        ready_is_absolute,
    ) {
        LocalReadyDecision::RejectNonLocal => {
            Err(usage("--ready-file and --parent-stdin are for a local cell's processes".into()))
        }
        LocalReadyDecision::RejectParentStdinValue => Err(usage("--parent-stdin takes no value".into())),
        LocalReadyDecision::None => Ok(None),
        LocalReadyDecision::RejectRelativePath => {
            let _path = arguments.required("ready-file")?;
            Err(usage("--ready-file requires an absolute path".into()))
        }
        LocalReadyDecision::UsePath => Ok(Some(Path::new(arguments.required("ready-file")?))),
    }
}

/// The CLI supplies a private session directory and accepts the receipt only
/// after it can decode the complete JSON object.
fn publish_ready(path: &Path, ready: &serde_json::Value) -> Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path).map_err(io)?;
    serde_json::to_writer(&file, ready).map_err(|error| io(std::io::Error::other(error)))?;
    (&file).write_all(b"\n").map_err(io)
}

fn process_cancellation(arguments: &Arguments) -> Result<CancellationToken> {
    let stop = cancel_on_signal();
    if arguments.present("parent-stdin") {
        let parent = stop.clone();
        std::thread::Builder::new().name("rtdb-parent-stdin".into()).spawn(move || {
            let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
            parent.cancel();
        }).map_err(io)?;
    }
    Ok(stop)
}


/// Cancelled on `SIGTERM` or `SIGINT`.
fn cancel_on_signal() -> CancellationToken {
    let cancellation = CancellationToken::new();
    let cancel = cancellation.clone();
    tokio::spawn(async move { shutdown_signal().await; cancel.cancel(); });
    cancellation
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                biased;
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combined_readiness_names_control_and_node_and_reports_each_local_listener_independently() {
        let endpoint = |address: &str| rtdb_net::NetAddress::from(address.parse::<std::net::SocketAddr>().unwrap());
        let control = endpoint("[::1]:3005");
        let mut addresses = Addresses {
            peer: Some(endpoint("[::1]:3001")),
            probe: Some(endpoint("[::1]:8081")),
            node: Some("node-id".into()),
            client: Some(endpoint("[::1]:6432")),
            local_grpc: Some(endpoint("[::1]:50051")),
            ..Addresses::default()
        };
        let receipt = node_ready_payload(&addresses, Some((&control, &endpoint("[::1]:3006"))));
        assert_eq!(receipt, serde_json::json!({
            "format": 3, "probe": "[::1]:8081", "controlPeer": "[::1]:3005", "operator": "[::1]:3006", "node": "node-id", "peer": "[::1]:3001",
            "client": "[::1]:6432", "localPgwire": null, "localGrpc": "[::1]:50051",
        }));

        addresses.local_pgwire = Some(endpoint("[::1]:5432"));
        addresses.local_grpc = None;
        addresses.probe = None;
        let receipt = node_ready_payload(&addresses, None);
        assert!(receipt.get("controlPeer").is_none());
        assert!(receipt.get("operator").is_none());
        assert_eq!(receipt["localPgwire"], "[::1]:5432");
        assert!(receipt["localGrpc"].is_null());
        assert_eq!(receipt.get("probe"), Some(&serde_json::Value::Null));
    }
}
