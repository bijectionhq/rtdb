#![recursion_limit = "256"]

//! The RTDB cell processes (SPEC §6.1, SPEC r4 §3.3): `rtdb run --config FILE` runs the node, worker, read follower,
//! ingress (the edge) or control process its configuration document names, plus the operator's requests: `admin` to the control
//! process, and `move` and `drain` to one node, each sent over the peer protocol, and `grant-root` to the control
//! process over `rtdb.admin.v1`, all under a certificate of the cell's control pool (task role `rtdb.<cell>.control`).
//!
//! Every process but the edge holds one key for its life and presents its node certificate on every channel (P6); the
//! edge splices bytes and holds no key. No process keeps durable state (R2).

mod errors;
mod arguments;
mod provenance;
mod grant_root;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arguments::{Arguments, HELP, io, usage};
use rtdb_cell::peer::{Dialer, Request, parse_db_id};
use rtdb_deploy::config::{Config, Process};
use rtdb_deploy::providers;
use rtdb_host::driver::Addresses;
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

const LOCAL_PROCESS_PROTOCOL: u32 = 1;

fn main() -> std::process::ExitCode {
    use std::process::ExitCode;
    let runtime = match tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES).enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => { eprintln!("{error}"); return ExitCode::FAILURE; }
    };
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let result = runtime.block_on(run(arguments));
    runtime.shutdown_timeout(Duration::ZERO);
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}: {}", error.code, error.message.as_deref().unwrap_or(""));
            ExitCode::FAILURE
        }
    }
}

async fn run(arguments: Vec<String>) -> Result<()> {
    let Some(command) = arguments.first().cloned() else { return Err(usage("A command is required".into())) };
    if command == "--build-info" {
        #[derive(serde::Serialize)]
        struct BuildInfo {
            #[serde(flatten)]
            provenance: provenance::BuildInfo,
            local_process_protocol: u32,
        }
        return print(&BuildInfo {
            provenance: provenance::compiled_build_info(),
            local_process_protocol: LOCAL_PROCESS_PROTOCOL,
        });
    }
    if command == "iam-policy" {
        let root = match &arguments[1..] {
            [root] => rtdb_deploy::iam::Root::parse(root),
            _ => None,
        };
        let Some(root) = root else { return Err(usage("iam-policy takes one root, cell or pool".into())) };
        print!("{}", rtdb_deploy::iam::terraform_template(root));
        return Ok(());
    }
    if command == "grant-root" {
        let Some(action) = arguments.get(1).filter(|action| grant_root::ACTIONS.contains(&action.as_str())) else {
            return Err(usage(format!("grant-root takes one of {}", grant_root::ACTIONS.join(", "))));
        };
        let parsed = Arguments::parse(&format!("grant-root {action}"), &arguments[2..])?;
        return grant_root::grant_root(action, &parsed, &rtdb_effects::system::effects()).await;
    }
    let arguments = Arguments::parse(&command, &arguments[1..])?;
    let effects = rtdb_effects::system::effects();
    match command.as_str() {
        "help" | "--help" | "-h" => { print!("{HELP}"); Ok(()) }
        "run" => run_process(&arguments, effects).await,
        "admin" => {
            let request = serde_json::from_str(arguments.required("request")?)
                .map_err(|error| usage(format!("--request is not an admin request: {error}")))?;
            let reply = operator_dialer(&arguments, &effects).await?
                .request_admin(arguments.required("control")?, request).await?;
            print(&reply)
        }
        "split" => {
            let request = rtdb_cell::admin::Request::Split {
                name: arguments.required("name")?.to_owned(),
                giver: arguments.optional("giver").map_or(Ok(0), |_| arguments.required_number("giver"))?,
                receiver: arguments.required_number("receiver")?,
                ranges: arguments.ranges()?,
                node: arguments.optional("node").map(str::to_owned),
                shards: arguments.optional("shards").map(|_| arguments.required_number("shards")).transpose()?,
            };
            let reply = operator_dialer(&arguments, &effects).await?.request_admin(arguments.required("control")?, request).await?;
            print(&reply)
        }
        "merge" => {
            let request = rtdb_cell::admin::Request::Merge {
                name: arguments.required("name")?.to_owned(),
                shard: arguments.required_number("shard")?,
            };
            let reply = operator_dialer(&arguments, &effects).await?.request_admin(arguments.required("control")?, request).await?;
            print(&reply)
        }
        "move" => {
            let to = arguments.optional("to").map(str::to_owned);
            let db_id = parse_db_id(arguments.required("db-id")?)?;
            operator_dialer(&arguments, &effects).await?
                .request_node_control(arguments.required("node")?, Request::Move { db_id, to }).await
        }
        "drain" => {
            operator_dialer(&arguments, &effects).await?
                .request_node_control(arguments.required("node")?, Request::Drain).await
        }
        "source-credential" => source_credential(&arguments, &effects).await,
        "due-signing-key" => due_signing_key(&arguments, &effects).await,
        "bind-pool-domain" => providers::bind_pool_domain(
            &arguments.config()?.deployment, arguments.required("pool")?, &effects,
        ).await,
        "pool-domains" => {
            let bindings = providers::pool_domains(
                &arguments.config()?.deployment, arguments.required("pools")?.split(','), &effects,
            ).await?;
            print(&serde_json::json!({"node_pools": bindings}))
        }
        _ => Err(usage(format!("Unknown command {command}"))),
    }
}

/// `run`: the process the document names, on the deployment it names. Every role (`node`, `worker`, `follower`,
/// `ingress`, `control`) dispatches through `rtdb_deploy::providers::providers` and `rtdb_host::assemble::assemble`. Only a local
/// cell's processes take the ready-file handshake.
async fn run_process(arguments: &Arguments, effects: rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let ready = local_ready_file(arguments, &config)?;
    if config.is_local() && matches!(config.process, Process::Node(_) | Process::Follower(_) | Process::Control(_)) {
        use rtdb_host::host_effects::{install_logging, process_environment};
        use rtdb_host::logging::{LogConfig, LogOutput};
        install_logging(LogConfig::from_environment(process_environment())?, LogOutput::Stderr)?;
    }
    let cancellation = process_cancellation(arguments)?;
    let spec = config.spec(now(&effects))?;
    let providers = providers::providers(&config.deployment, &config.process, effects).await?;
    let (handle, driver) = rtdb_host::assemble::assemble(spec, providers).await?;
    let mut running = tokio::spawn(driver.run());
    if let Some(path) = ready {
        let mut lifecycle = handle.lifecycle();
        let served = tokio::select! {
            addresses = lifecycle.serving() => addresses,
            () = cancellation.cancelled() => Err(Anomaly::from_code(crate::errors::LOCAL_MEMBERSHIP, "The local process stopped before it served")),
        };
        let published = served.and_then(|addresses| publish_ready(path, &ready_payload(&config.process, &addresses)));
        if let Err(error) = published {
            handle.kill();
            let _ = running.await;
            return Err(error);
        }
    }
    tokio::select! {
        () = cancellation.cancelled() => handle.shutdown(),
        finished = &mut running => return finished.map_err(|error| Anomaly::from_code(crate::errors::DRIVER, error.to_string()))?,
    }
    running.await.map_err(|error| Anomaly::from_code(crate::errors::DRIVER, error.to_string()))?
}

fn ready_payload(process: &Process, addresses: &Addresses) -> serde_json::Value {
    match process {
        Process::Node(_) => serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "peer": addresses.peer.as_ref().map(ToString::to_string),
            "pgwire": addresses.client.as_ref().map(ToString::to_string),
            "flight": addresses.flight.as_ref().map(ToString::to_string),
            "node": addresses.node,
        }),
        Process::Control(_) => serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "control": addresses.peer.as_ref().map(ToString::to_string),
        }),
        Process::Follower(_) => serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "peer": addresses.peer.as_ref().map(ToString::to_string),
            "node": addresses.node,
        }),
        Process::Worker(_) | Process::Ingress(_) => serde_json::json!({
            "format": LOCAL_PROCESS_PROTOCOL,
            "listen": addresses.listen.iter().map(ToString::to_string).collect::<Vec<_>>(),
        }),
    }
}

fn now(effects: &rtdb_effects::Effects) -> SystemTime {
    effects.wall().now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH)
}

/// Builds an authenticated peer dialer for one operator command (`admin`, `move`, or `drain`).
async fn operator_dialer(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<Dialer> {
    let (trust, source) = arguments.operator()?;
    let (identity, _certification) = providers::open_identity(&trust, &source, effects).await?;
    Dialer::new(Arc::new(rtdb_net::TcpNetwork::new(effects.monotonic().clone())), identity, rtdb_cell::control::ACT_TIMEOUT, Arc::clone(effects.wall()))
}

fn print(answer: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(answer).map_err(|error| Anomaly::from_code(crate::errors::OPERATOR, error.to_string()))?);
    Ok(())
}

/// `source-credential`: one credential stored in the key home of the document's storage domain.
async fn source_credential(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let name = rtdb_source_state::CredentialRef::new(arguments.required("name")?)?;
    let secret = rtdb_keys::secret_vault::Secret::new(std::fs::read(arguments.required("credential-file")?).map_err(io)?);
    providers::key_home(&config.deployment, effects).await?.source_credentials()?.put(name.key_home_name(), &secret).await
}

/// `due-signing-key`: provisions or rotates the pool's wrapped due-ticket signing key, kept in the key home of the
/// document's storage domain, which must be the pool's.
async fn due_signing_key(arguments: &Arguments, effects: &rtdb_effects::Effects) -> Result<()> {
    let config = arguments.config()?;
    let scope = rtdb_identity::PoolAddress::new(arguments.required("cell")?, arguments.required("pool")?)?;
    let pool = rtdb_cell::peer::own_pool(&scope)?;
    let version = arguments.required_number("version")?;
    let space = providers::register_store(&config.deployment, effects).await?;
    let records = rtdb_cell::records::ControlRecords::new(space.clone());
    if records.pool_domain(&pool).await?.is_some_and(|bound| bound.as_str() != config.deployment.domain()) {
        return Err(usage("The configuration names a different storage domain than the pool".into()));
    }
    let keys = providers::key_home(&config.deployment, effects).await?.due_signing_keys(&scope.cell, &scope.pool)?;
    rtdb_cell::grant_roots::GrantRoots::new(space, rtdb_cell::peer::own_cell(&scope)).activate_signer(&pool, version, &keys).await
}

/// `--ready-file`, an absolute path, for a local cell's process only.
fn local_ready_file<'a>(arguments: &'a Arguments, config: &Config) -> Result<Option<&'a Path>> {
    if (arguments.present("ready-file") || arguments.present("parent-stdin")) && !config.is_local() {
        return Err(usage("--ready-file and --parent-stdin are for a local cell's processes".into()));
    }
    if arguments.optional("parent-stdin").is_some() {
        return Err(usage("--parent-stdin takes no value".into()));
    }
    if !arguments.present("ready-file") { return Ok(None); }
    let ready = Path::new(arguments.required("ready-file")?);
    if !ready.is_absolute() {
        return Err(usage("--ready-file requires an absolute path".into()));
    }
    Ok(Some(ready))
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
                _ = tokio::signal::ctrl_c() => {},
                _ = terminate.recv() => {},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
