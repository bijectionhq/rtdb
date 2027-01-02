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
mod failover_region;
mod store_admission;
mod members;

use std::path::Path;
use std::time::{Duration, SystemTime};

use arguments::{Arguments, help, io, usage};
use rtdb_cli::cli_step::{Command, DomainCommand, OperatorCommand, StorageCommand, LocalReadyDecision};
use rtdb_deploy::config::{LocalSpec, ResolvedConfig, Runtime};
use rtdb_deploy_config::{LocalProcess, Process};
use rtdb_deploy::deployment::Deployment;
use rtdb_deploy::operator::{self, OperatorDialer, parse_db_id};
use rtdb_deploy::providers;
use rtdb_deploy::secret::Environment;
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
    let runtime = match rtdb_host::host_effects::runtime() {
        Ok(runtime) => runtime,
        Err(error) => { eprintln!("{error}"); return ExitCode::FAILURE; }
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let result = runtime.block_on(execute(arguments));
    runtime.shutdown_timeout(Duration::ZERO);
    report_exit(result)
}

fn report_exit(result: Result<std::process::ExitCode>) -> std::process::ExitCode {
    use std::process::ExitCode;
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

fn named_head(arguments: &Arguments) -> Result<operator::Head<'_>> {
    Ok(operator::Head {
        bucket: arguments.required("bucket")?, region: arguments.required("region")?,
        cell: arguments.required("cell")?, domain: arguments.required("domain")?, database: arguments.required("db-id")?,
    })
}

/// `birth-look`: prints the birth of one database as its first writer signed it, with the caller's own AWS credentials. It prints
/// nothing else of the head, and asks no pool and no node.
async fn birth_look(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<std::process::ExitCode> {
    answered(operator::look_at_birth(named_head(arguments)?, &Environment::from_process(), effects).await?)
}

/// `head-look`: reads the head of one database with the caller's own AWS credentials, and asks no pool and no node.
async fn head_look(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<std::process::ExitCode> {
    let number = |name: &str| if arguments.present(name) { arguments.required_number::<u64>(name).map(Some) } else { Ok(None) };
    let (head_version, position) = (number("head-version")?, number("position")?);
    answered(operator::look_at_head(named_head(arguments)?, head_version, position, &Environment::from_process(), effects).await?)
}

fn answered(answer: operator::Answer<impl serde::Serialize>) -> Result<std::process::ExitCode> {
    print(&answer.report)?;
    Ok(std::process::ExitCode::from(answer.exit_code))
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
        "failover-region" => Some(run_failover_region_subcommand(arguments).await),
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
    use rtdb_iam::{Policy, Root, terraform_template};
    let named = match arguments {
        [root, policy] => Root::parse(root).and_then(|root| Policy::parse(root, policy)),
        _ => None,
    };
    let Some(policy) = named else {
        return Err(usage("iam-policy takes a root and one of its policies: cell with registers, key-home or witness, or pool with registers or key-home".into()));
    };
    print!("{}", terraform_template(policy));
    Ok(())
}

async fn run_failover_region_subcommand(arguments: &[String]) -> Result<()> {
    let Some((action, arguments)) = arguments.split_first().filter(|(action, _)| failover_region::ACTIONS.contains(&action.as_str())) else {
        return Err(usage(format!("failover-region takes one of {}", failover_region::ACTIONS.join(", "))));
    };
    let parsed = Arguments::parse(&format!("failover-region {action}"), arguments)?;
    failover_region::failover_region(action, &parsed, &rtdb_effects::system::effects()).await
}


async fn run_store_admission_subcommand(arguments: &[String]) -> Result<()> {
    let Some((action, arguments)) = arguments.split_first().filter(|(action, _)| store_admission::ACTIONS.contains(&action.as_str())) else {
        return Err(usage(format!("store-admission takes one of {}", store_admission::ACTIONS.join(", "))));
    };
    let parsed = Arguments::parse(&format!("store-admission {action}"), arguments)?;
    store_admission::store_admission(action, &parsed, &rtdb_effects::system::effects()).await
}

async fn run_parsed(command: &str, arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    let action = rtdb_cli::cli_step::command(command).ok_or_else(|| usage(format!("Unknown command {command}")))?;
    match action {
        Command::Help => { print!("{}", help()); Ok(()) }
        Command::Run => run_process(arguments, effects).await,
        Command::Operator(action) => run_operator_command(action, arguments, &effects).await,
        Command::Storage(action) => run_storage_command(action, arguments, &effects).await,
        Command::Domain(action) => run_domain_command(action, arguments, &effects).await,
    }
}

async fn run_operator_command(command: OperatorCommand, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    match command {
        OperatorCommand::Admin => run_admin(arguments, effects).await,
        OperatorCommand::Members => {
            let dialer = operator_dialer(arguments, effects).await?;
            print(&members::read(&dialer, arguments.required("control")?).await?)
        }
        OperatorCommand::Move => {
            let to = arguments.optional("to").map(str::to_owned);
            let db_id = parse_db_id(arguments.required("db-id")?)?;
            operator_dialer(arguments, effects).await?
                .move_database(arguments.required("control")?, arguments.required("pool")?, arguments.required("node")?, db_id, to).await
        }
        OperatorCommand::Drain => {
            operator_dialer(arguments, effects).await?
                .drain(arguments.required("control")?, arguments.required("pool")?, arguments.required("node")?).await
        }
    }
}

async fn run_storage_command(command: StorageCommand, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    match command {
        StorageCommand::DueSigningKey => due_signing_key(arguments, effects).await,
        StorageCommand::DestroyedKeeperStore => destroyed_keeper_store(arguments, effects).await,
        StorageCommand::EndedNodeLogs => ended_node_logs(arguments, effects).await,
    }
}

async fn run_domain_command(command: DomainCommand, arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    match command {
        DomainCommand::BindPoolDomain => providers::bind_pool_domain(
            &arguments.config()?.deployment, arguments.required("pool")?, effects,
        ).await,
        DomainCommand::MoveDomainMedia => {
            let from = arguments.document("from")?;
            providers::move_domain_media(&from.deployment, &arguments.config()?.deployment, effects).await
        }
        DomainCommand::PoolDomains => {
            let bindings = providers::pool_domains(
                &arguments.config()?.deployment, arguments.required("pools")?.split(','), effects,
            ).await?;
            print(&serde_json::json!({"node_pools": bindings}))
        }
    }
}

async fn run_admin(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let request = serde_json::from_str(arguments.required("request")?)
        .map_err(|error| usage(format!("--request is not an admin request: {error}")))?;
    let reply = operator_dialer(arguments, effects).await?
        .execute_operator(arguments.required("control")?, request).await?;
    print(&reply)
}

/// `run`: the process the document names, on the deployment it names.
async fn run_process(arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let ready = local_ready_file(arguments, &config)?;
    let nvme = arguments.nvme_cache()?;
    install_process_logging(&config)?;
    rtdb_host::host_effects::remove_abandoned_files();
    let cancellation = process_cancellation(arguments)?;
    let log_bootstraps: Vec<&Path> = arguments.optional("log-bootstrap")
        .map(|value| value.split(',').filter(|part| !part.is_empty()).map(Path::new).collect())
        .unwrap_or_default();
    let payload: fn(&Addresses) -> serde_json::Value = match &config.process {
        Process::Local(process) => return run_local(&config.deployment, process, effects, &log_bootstraps, ready, cancellation, nvme).await,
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
    let mut spec = config.spec(now(&effects), rtdb_host::config::sql_roles)?;
    if let Some((directory, bytes)) = nvme { rtdb_deploy::config::configure_nvme(&mut spec, directory, bytes)?; }
    let providers = providers::providers(&config.deployment, &config.process, effects, &log_bootstraps).await?;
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
    deployment: &Deployment, process: &LocalProcess<Runtime>, effects: rtdb_effects::Effects,
    log_bootstraps: &[&Path], ready: Option<&Path>, cancellation: CancellationToken,
    nvme: Option<(std::path::PathBuf, std::num::NonZeroU64)>,
) -> Result<()> {
    let wall = std::sync::Arc::clone(effects.wall());
    let (control_spec, mut node_spec) = process.specs(deployment, now(&effects), rtdb_host::config::sql_roles)?;
    if let Some((directory, bytes)) = nvme { rtdb_deploy::config::configure_nvme(&mut node_spec, directory, bytes)?; }
    let (control_providers, node_providers) = providers::local_providers(deployment, process, effects, log_bootstraps).await?;
    let (control, control_driver) = rtdb_host::assemble::assemble(control_spec, control_providers).await?;
    let mut running = tokio::task::JoinSet::new();
    running.spawn(control_driver.run());

    // A fresh node registers its receipt policy with Control during assembly. Full Control
    // readiness can depend on that same node commissioning the configured databases.
    let start = async {
        control.wait_for_control_member().await?;
        rtdb_host::assemble::assemble(node_spec, node_providers).await
    };
    let started = tokio::select! {
        biased;
        () = cancellation.cancelled() => Ok(None),
        Some(finished) = running.join_next() => return driver_result(finished),
        node = start => node.map(Some),
    };
    let (node, node_driver) = match started {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            control.shutdown();
            return join_drivers(running, Ok(())).await;
        }
        Err(error) => {
            control.kill();
            return join_drivers(running, Err(error)).await;
        }
    };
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
    let result = tokio::select! {
        biased;
        () = cancellation.cancelled() => Ok(()),
        Some(finished) = running.join_next() => driver_result(finished),
        result = publish => result,
    };
    node.shutdown();
    control.shutdown();
    join_drivers(running, result).await
}

async fn join_drivers(mut running: tokio::task::JoinSet<Result<()>>, mut result: Result<()>) -> Result<()> {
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
fn install_process_logging(config: &ResolvedConfig) -> Result<()> {
    use rtdb_cli::cli_step::{LogDestination, process_log_destination};
    use rtdb_host::host_effects::{log_to_stderr, log_to_stdout};
    match process_log_destination(config.is_local()) {
        LogDestination::Stderr => log_to_stderr(),
        LogDestination::Stdout => log_to_stdout(),
    }
}

fn node_ready_payload(addresses: &Addresses, control: Option<(&dyn std::fmt::Display, &dyn std::fmt::Display)>) -> serde_json::Value {
    let mut payload = serde_json::Map::new();
    let mut set = |field: &str, value: serde_json::Value| payload.insert(field.to_owned(), value);
    fn text(address: &Option<impl std::fmt::Display>) -> serde_json::Value { serde_json::json!(address.as_ref().map(ToString::to_string)) }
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
    operator::dial(&trust, &source, &Environment::from_process(), effects).await
}

fn print(answer: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(answer).map_err(|error| Anomaly::from_code(rtdb_deploy::errors::OPERATOR, error.to_string()))?);
    Ok(())
}

/// `due-signing-key`: provisions or rotates the pool's wrapped due-ticket signing key, kept in the key home of the
/// document's storage domain, which must be the pool's before the key is stored and still once it is.
async fn due_signing_key(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    operator::activate_due_signing_key(
        &arguments.config()?.deployment, arguments.required("cell")?, arguments.required("pool")?,
        arguments.required_number("version")?, effects,
    ).await
}

/// `destroyed-keeper-store`: signs and keeps the operator's word that one keeper's store no longer exists.
async fn destroyed_keeper_store(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let keeper = arguments.required("keeper")?.parse().map_err(|_| usage("--keeper must be a UUID".into()))?;
    let store = arguments.required("store")?.parse().map_err(|_| usage("--store must be a UUID".into()))?;
    let seed = Path::new(arguments.required("operator-key")?);
    let cell = arguments.required("cell")?;
    let bootstrap = Path::new(arguments.required("log-bootstrap")?);
    let admin = operator::log_admin(&config.deployment, bootstrap, cell, effects).await?;
    operator::attest_destroyed_store(admin, &config.deployment, cell, keeper, store, seed).await
}

/// `ended-node-logs`: records an operator's statement that what the logs of an ended node still held is given up.
async fn ended_node_logs(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    operator::give_up_node_logs(
        &arguments.config()?.deployment, arguments.required("cell")?, arguments.required("pool")?, arguments.required("node")?,
        arguments.required("statement")?, effects,
    ).await
}

/// `--ready-file`, an absolute path, for a local cell's process only.
fn local_ready_file<'a>(arguments: &'a Arguments, config: &ResolvedConfig) -> Result<Option<&'a Path>> {
    let decision = rtdb_cli::cli_step::local_ready_decision(
        arguments.present("ready-file"),
        arguments.present("parent-stdin"),
        arguments.optional("parent-stdin").is_some(),
        config.is_local(),
        arguments.optional("ready-file").is_some_and(|path| Path::new(path).is_absolute()),
    );
    ready_outcome(arguments, decision)
}

fn ready_outcome(arguments: &Arguments, decision: LocalReadyDecision) -> Result<Option<&Path>> {
    match decision {
        LocalReadyDecision::RejectNonLocal => Err(usage("--ready-file and --parent-stdin are for a local cell's processes".into())),
        LocalReadyDecision::RejectParentStdinValue => Err(usage("--parent-stdin takes no value".into())),
        LocalReadyDecision::None => Ok(None),
        LocalReadyDecision::RejectRelativePath => arguments.required("ready-file").and_then(|_| Err(usage("--ready-file requires an absolute path".into()))),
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
        let endpoint = |address: &str| address.parse::<std::net::SocketAddr>().unwrap().into();
        let mut addresses = Addresses {
            peer: Some(endpoint("[::1]:3001")),
            probe: Some(endpoint("[::1]:8081")),
            node: Some("node-id".into()),
            client: Some(endpoint("[::1]:6432")),
            local_grpc: Some(endpoint("[::1]:50051")),
            ..Addresses::default()
        };
        let receipt = node_ready_payload(&addresses, Some((&"[::1]:3005", &"[::1]:3006")));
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
