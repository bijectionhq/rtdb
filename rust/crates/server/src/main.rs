use std::{io::Write, process::ExitCode, time::Duration};
use rtdb_server::{ServerDriver, ServerHandle, cli::{self, Command}};
use rtdb_types::{Anomaly, Result};

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static ALLOCATOR: dhat::Alloc = dhat::Alloc;

#[cfg(not(feature = "dhat-heap"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Writes `rtdb-<pid>.json` into `BIJECTION_DHAT_DIR` when `main` returns.
#[cfg(feature = "dhat-heap")]
fn heap_profiler() -> Option<dhat::Profiler> {
    let directory = std::env::var_os("BIJECTION_DHAT_DIR")?;
    let file = std::path::Path::new(&directory).join(format!("rtdb-{}.json", std::process::id()));
    Some(dhat::Profiler::builder().file_name(file).trim_backtraces(None).build())
}

fn main() -> ExitCode {
    let command = std::thread::Builder::new()
        .name("rtdb-command".into())
        .stack_size(rtdb_node::WORKER_STACK_BYTES)
        .spawn(run_command);
    match command {
        Ok(command) => command.join().unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
        Err(error) => {
            eprintln!("Could not start RTDB command: {error}");
            ExitCode::FAILURE
        }
    }
}

fn run_command() -> ExitCode {
    #[cfg(feature = "dhat-heap")]
    let _heap_profiler = heap_profiler();
    if matches!(std::env::var("RTDB_DST_TRACE").as_deref(), Ok("1")) {
        rtdb_metrics::dst_trace::enable();
    }
    let point_trace = match rtdb_metrics::point_trace::Output::from_environment() {
        Ok(output) => output,
        Err(error) => { eprintln!("Could not open point timings: {error}"); return ExitCode::FAILURE; }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_node::WORKER_STACK_BYTES).enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => { eprintln!("{error}"); return ExitCode::FAILURE; }
    };
    let result = runtime.block_on(run());
    runtime.shutdown_timeout(Duration::ZERO);
    let point_trace = point_trace.map(rtdb_metrics::point_trace::Output::finish).transpose();
    if let Err(error) = point_trace {
        eprintln!("Could not export point timings: {error}");
        if result.is_ok() { return ExitCode::FAILURE; }
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => { eprintln!("{error}"); ExitCode::from(if error.code == "rtdb.cli/arguments" { 2 } else { 1 }) }
    }
}

async fn run() -> Result<()> {
    let apple_sync = rtdb_server::config::apple_sync(&|key| std::env::var(key).ok())?;
    rtdb_server::config::install_process_settings(&|key| std::env::var(key).ok())?;
    let command = cli::parse(std::env::args().skip(1), &|key| std::env::var(key).ok())?;
    rtdb_server::logging::install(rtdb_server::logging::LogConfig::from_environment(rtdb_server::logging::process_environment())?, log_output(&command))?;
    match command {
        Command::Help => { print!("{}", cli::HELP); Ok(()) }
        Command::AdminHelp => { print!("{}", cli::ADMIN_HELP); Ok(()) }
        #[cfg(feature = "multi")]
        Command::Admin(options) => {
            let result = options.run().await?;
            write_report(std::io::stdout().lock(), |output| {
                serde_json::to_writer(&mut *output, &result).map_err(std::io::Error::other)?;
                writeln!(output)
            })
        }
        Command::Version => { println!("rtdb {}", rtdb_types::runtime_version()); Ok(()) }
        Command::BuildInfo => write_report(std::io::stdout().lock(), |output| {
            #[derive(serde::Serialize)]
            struct BuildInfo {
                #[serde(flatten)]
                provenance: rtdb_types::BuildInfo,
                standalone_protocol: u32,
                #[cfg(all(feature = "multi", feature = "s3"))]
                native_multi_configuration_fields: serde_json::Value,
                #[cfg(all(unix, feature = "backup-object-holds"))]
                recovery_reader: &'static str,
            }
            let report = BuildInfo {
                provenance: rtdb_types::compiled_build_info(),
                standalone_protocol: rtdb_server::standalone::PROTOCOL,
                #[cfg(all(feature = "multi", feature = "s3"))]
                native_multi_configuration_fields: rtdb_server::config::native_multi_configuration_fields(),
                #[cfg(all(unix, feature = "backup-object-holds"))]
                recovery_reader: "signed-journal-v2",
            };
            serde_json::to_writer(&mut *output, &report).map_err(std::io::Error::other)?;
            writeln!(output)
        }),
        Command::InitializeStandalone { target, allocation_limit_bytes } => {
            rtdb_server::standalone::initialize_with_sync(target, allocation_limit_bytes, apple_sync).await
        },
        Command::Standalone { launch, allocation_limit_bytes } => {
            run_standalone(launch, allocation_limit_bytes, apple_sync).await
        },
        Command::HashPassword { bcrypt, password } => { println!("{}", cli::hash_password(bcrypt, password, &mut std::io::stdin().lock())?); Ok(()) }
        Command::Inspect { kind, path, allocation_limit_bytes } => rtdb_server::inspect::file(kind, &path, &rtdb_columnar::MemoryBudget::new(allocation_limit_bytes), &mut std::io::stdout().lock()),
        Command::Start(options) => {
            let (config, memory, _configuration) = options.load_reserved()?.into_execution(options.allocation_limit_bytes)?;
            let (handle, driver) = if options.mode == cli::NodeMode::Compactor {
                ServerDriver::open_compactor_with_memory(config, options.allocation_limit_bytes, memory).await?
            } else { ServerDriver::open_with_memory(config, options.allocation_limit_bytes, memory).await? };
            run_started(&handle, driver).await
        }
        Command::Dev(options) => {
            let limit = options.allocation_limit_bytes;
            let (config, memory, _configuration) = options.load_reserved()?.into_execution(limit)?;
            let (handle, driver) = ServerDriver::open_with_memory(config, limit, memory).await?;
            run_started(&handle, driver).await
        }
    }
}

/// Commands that print their own output to stdout log to stderr; serving a node logs to stdout, as upstream does.
fn log_output(command: &Command) -> rtdb_server::logging::LogOutput {
    match command {
        Command::Start(_) | Command::Dev(_) => rtdb_server::logging::LogOutput::Stdout,
        _ => rtdb_server::logging::LogOutput::Stderr,
    }
}

async fn run_standalone(
    launch: rtdb_server::standalone::Launch,
    allocation_limit_bytes: usize,
    apple_sync: rtdb_storage::AppleSync,
) -> Result<()> {
    let stop = tokio_util::sync::CancellationToken::new();
    let parent = stop.clone();
    std::thread::Builder::new().name("rtdb-parent-stdin".into()).spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
        parent.cancel();
    }).map_err(signal_error)?;
    let serving = rtdb_server::standalone::serve_with_sync(launch, allocation_limit_bytes, apple_sync, stop.clone());
    tokio::pin!(serving);
    tokio::select! {
        biased;
        signal = shutdown_signal() => { stop.cancel(); after_close(signal, serving.await) }
        result = &mut serving => result,
    }
}

async fn run_started(handle: &ServerHandle, driver: ServerDriver) -> Result<()> {
    let root_published = write_report(std::io::stderr().lock(), |output| writeln!(output, "RTDB listeners bound: {:?}", handle.addresses()));
    if let Err(error) = root_published { return close_unstarted(driver, Err(error)).await; }
    run_server(handle, driver, shutdown_signal()).await
}

async fn run_server(handle: &ServerHandle, driver: ServerDriver, signal: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    let mut owner = Box::pin(driver.run());
    let signal = tokio::select! {
        result = &mut owner => return result,
        result = signal => result,
    };
    handle.shutdown();
    let joined = join_with_deadline(owner, tokio::time::sleep(Duration::from_secs(10)), Anomaly::fault("rtdb.server/shutdown-timeout", "Server did not stop within ten seconds")).await;
    after_close(signal, joined)
}

async fn close_unstarted<T>(driver: ServerDriver, outcome: Result<T>) -> Result<T> {
    after_close(outcome, driver.close_without_run().await)
}

async fn join_with_deadline<T>(owner: impl std::future::Future<Output = Result<T>>, deadline: impl std::future::Future<Output = ()>, expired: Anomaly) -> Result<T> {
    let mut owner = Box::pin(owner);
    tokio::select! {
        biased;
        result = &mut owner => return result,
        () = deadline => {},
    }
    tracing::warn!("{expired}; waiting for shutdown to finish");
    match owner.await {
        Ok(_) => Err(expired),
        Err(error) => Err(expired.with_context("resource-close-error", error.to_string().into())),
    }
}

fn after_close<T>(outcome: Result<T>, closed: Result<()>) -> Result<T> {
    match (outcome, closed) {
        (Ok(value), Ok(())) => Ok(value),
        (Ok(_), Err(error)) | (Err(error), Ok(())) => Err(error),
        (Err(error), Err(close)) => Err(error.with_context("resource-close-error", close.to_string().into())),
    }
}

fn write_report(mut output: impl Write, report: impl FnOnce(&mut dyn Write) -> std::io::Result<()>) -> Result<()> {
    report(&mut output).and_then(|_| output.flush()).map_err(signal_error)
}

#[cfg(unix)]
async fn shutdown_signal() -> Result<()> {
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).map_err(signal_error)?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).map_err(signal_error)?;
    tokio::select! { _ = interrupt.recv() => Ok(()), _ = terminate.recv() => Ok(()) }
}
#[cfg(not(unix))]
async fn shutdown_signal() -> Result<()> { tokio::signal::ctrl_c().await.map_err(signal_error) }
fn signal_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::fault("rtdb.server/process", error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::{Future, poll_fn, ready}, sync::{Arc, atomic::{AtomicBool, Ordering}}, task::Poll};
    use rtdb_server::config::NodeConfiguration;

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag { fn drop(&mut self) { self.0.store(true, Ordering::SeqCst); } }
    struct BrokenOutput;
    impl Write for BrokenOutput {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> { Err(std::io::ErrorKind::BrokenPipe.into()) }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }

    #[tokio::test]
    async fn shutdown_deadline_reports_failure_only_after_the_owner_finishes() {
        let dropped = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicBool::new(false));
        let (release, wait) = tokio::sync::oneshot::channel();
        let owner = {
            let (dropped, completed) = (Arc::clone(&dropped), Arc::clone(&completed));
            async move {
                let _guard = DropFlag(dropped);
                wait.await.unwrap(); completed.store(true, Ordering::SeqCst); Ok(())
            }
        };
        let mut joined = Box::pin(join_with_deadline(owner, ready(()), Anomaly::fault("test/deadline", "expired")));
        poll_fn(|context| { assert!(joined.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
        assert!(!dropped.load(Ordering::SeqCst)); assert!(!completed.load(Ordering::SeqCst));
        release.send(()).unwrap();
        assert_eq!(joined.await.unwrap_err().code, "test/deadline");
        assert!(completed.load(Ordering::SeqCst)); assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn an_already_completed_owner_takes_precedence_over_the_deadline() {
        assert_eq!(join_with_deadline(ready(Ok(42)), ready(()), Anomaly::fault("test/deadline", "expired")).await.unwrap(), 42);
    }

    async fn unopened(directory: &std::path::Path) -> (ServerHandle, ServerDriver) {
        let yaml = format!("server: {{port: 0}}\nflightSql: null\nhealthz: null\ncompactor: {{threads: 0}}\ndiskCache: {{path: {}, maxSizeBytes: 12345}}", directory.display());
        let mut config = NodeConfiguration::from_yaml_with_environment(&yaml, &|_| None, false).unwrap();
        config.indexer.enabled = false;
        ServerDriver::open(config, 128 * 1024 * 1024).await.unwrap()
    }

    async fn assert_closed(handle: ServerHandle, directory: &std::path::Path) {
        assert!(handle.node().cancellation().is_cancelled());
        assert!(tokio::net::TcpStream::connect(handle.addresses().pgwire.unwrap()).await.is_err());
        drop(handle);
        let cache = rtdb_storage::disk_cache::DiskCache::open(directory, 12345, rtdb_columnar::MemoryBudget::new(1 << 20)).unwrap();
        cache.close_and_wait().await;
    }

    #[tokio::test]
    async fn publication_errors_close_unstarted_resources() {
        let directory = tempfile::tempdir().unwrap();
        let (handle, driver) = unopened(directory.path()).await;
        let error = write_report(BrokenOutput, |output| writeln!(output, "listeners bound")).unwrap_err();
        let code = error.code.clone();
        assert_eq!(close_unstarted::<()>(driver, Err(error)).await.unwrap_err().code, code);
        assert_closed(handle, directory.path()).await;
    }

    #[tokio::test]
    async fn signal_failure_still_cancels_and_joins_the_server_owner() {
        let directory = tempfile::tempdir().unwrap();
        let (handle, driver) = unopened(directory.path()).await;
        let error = run_server(&handle, driver, ready(Err(signal_error("injected signal registration failure")))).await.unwrap_err();
        assert_eq!(error.code, "rtdb.server/process");
        assert_closed(handle, directory.path()).await;
    }
}
