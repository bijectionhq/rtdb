use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rtdb_value::error::{Anomaly, AnomalyCategory};
use tokio_util::sync::CancellationToken;

use super::{Addresses, Command, HostDriver, HostExit, HostStatus, Supervision};

fn addresses() -> Addresses {
    Addresses { peer: Some("127.0.0.1:1".parse().unwrap()), ..Addresses::default() }
}

fn ready_driver() -> Supervision {
    let mut supervision = HostDriver::supervise();
    supervision.driver.ready_with(Box::pin(async { Ok(addresses()) }));
    supervision
}

fn pending_component(driver: &HostDriver) -> impl Future<Output = rtdb_value::error::Result<()>> + Send + 'static {
    let cancellation = driver.cancellation();
    async move {
        cancellation.cancelled().await;
        Err(Anomaly::new(AnomalyCategory::Interrupted, "rtdb.host/test-stopped", "stopped"))
    }
}

#[tokio::test]
async fn a_process_serves_its_addresses_once_ready_and_drains_on_shutdown() {
    let Supervision { mut driver, commands, mut lifecycle } = ready_driver();
    let drained = Arc::new(AtomicBool::new(false));
    driver.spawn(pending_component(&driver));
    {
        let drained = Arc::clone(&drained);
        driver.drain_with(Duration::from_secs(5), Box::pin(async move { drained.store(true, Ordering::SeqCst) }));
    }
    let run = tokio::spawn(driver.run());
    assert_eq!(lifecycle.serving().await.unwrap(), addresses());
    commands.send(Command::Shutdown).unwrap();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
    assert!(drained.load(Ordering::SeqCst));
}

#[tokio::test]
async fn a_kill_stops_without_draining() {
    let Supervision { mut driver, commands, mut lifecycle } = ready_driver();
    let drained = Arc::new(AtomicBool::new(false));
    {
        let drained = Arc::clone(&drained);
        driver.drain_with(Duration::from_secs(5), Box::pin(async move { drained.store(true, Ordering::SeqCst) }));
    }
    let stopped = Arc::new(AtomicBool::new(false));
    {
        let stopped = Arc::clone(&stopped);
        driver.stop_with(move || stopped.store(true, Ordering::SeqCst));
    }
    let run = tokio::spawn(driver.run());
    lifecycle.serving().await.unwrap();
    commands.send(Command::Kill).unwrap();
    run.await.unwrap().unwrap();
    assert_eq!(lifecycle.current(), HostStatus::Stopped(HostExit::Killed));
    assert!(!drained.load(Ordering::SeqCst));
    assert!(stopped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn the_process_s_own_exit_request_stops_it() {
    let Supervision { mut driver, commands: _commands, mut lifecycle } = ready_driver();
    let exit = CancellationToken::new();
    driver.exit_on(exit.clone());
    driver.spawn(pending_component(&driver));
    let run = tokio::spawn(driver.run());
    lifecycle.serving().await.unwrap();
    exit.cancel();
    run.await.unwrap().unwrap();
    assert_eq!(lifecycle.stopped().await, HostExit::Requested);
}

#[tokio::test]
async fn a_failed_component_stops_the_process_with_its_error() {
    let Supervision { mut driver, commands: _commands, mut lifecycle } = ready_driver();
    driver.spawn(pending_component(&driver));
    driver.spawn(async { Err(Anomaly::fault("rtdb.host/test-failed", "failed")) });
    let error = tokio::spawn(driver.run()).await.unwrap().unwrap_err();
    assert_eq!(error.code, "rtdb.host/test-failed");
    assert!(matches!(lifecycle.stopped().await, HostExit::Failed(failed) if failed.code == "rtdb.host/test-failed"));
}

#[tokio::test]
async fn a_process_that_fails_to_become_ready_never_serves() {
    let Supervision { mut driver, commands: _commands, mut lifecycle } = HostDriver::supervise();
    driver.ready_with(Box::pin(async { Err(Anomaly::fault("rtdb.host/test-unready", "unready")) }));
    let run = tokio::spawn(driver.run());
    assert_eq!(lifecycle.serving().await.unwrap_err().code, "rtdb.host/test-unready");
    assert!(run.await.unwrap().is_err());
}

#[tokio::test]
async fn a_component_that_finishes_does_not_stop_the_process() {
    let Supervision { mut driver, commands, mut lifecycle } = ready_driver();
    driver.spawn(async { Ok(()) });
    let run = tokio::spawn(driver.run());
    lifecycle.serving().await.unwrap();
    tokio::task::yield_now().await;
    assert!(matches!(lifecycle.current(), HostStatus::Serving(_)));
    commands.send(Command::Kill).unwrap();
    run.await.unwrap().unwrap();
}
