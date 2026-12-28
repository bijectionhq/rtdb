use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rtdb_value::error::Anomaly;
use tokio_util::sync::CancellationToken;

use super::{Addresses, Command, HostDriver, HostExit, HostStatus, Supervision};
const TEST_FAILED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.host/test-failed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));
const TEST_STOPPED: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.host/test-stopped", rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Cancelled));
const TEST_UNREADY: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.host/test-unready", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal));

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
        Err(Anomaly::from_code(TEST_STOPPED, "stopped"))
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
    driver.spawn(async { Err(Anomaly::from_code(TEST_FAILED, "failed")) });
    let error = tokio::spawn(driver.run()).await.unwrap().unwrap_err();
    assert_eq!(error.code.name, "rtdb.host/test-failed");
    assert!(matches!(lifecycle.stopped().await, HostExit::Failed(failed) if failed.code.name == "rtdb.host/test-failed"));
}

#[tokio::test]
async fn a_process_that_fails_to_become_ready_never_serves() {
    let Supervision { mut driver, commands: _commands, mut lifecycle } = HostDriver::supervise();
    driver.ready_with(Box::pin(async { Err(Anomaly::from_code(TEST_UNREADY, "unready")) }));
    let run = tokio::spawn(driver.run());
    assert_eq!(lifecycle.serving().await.unwrap_err().code.name, "rtdb.host/test-unready");
    assert!(run.await.unwrap().is_err());
}

/// A process whose pool's media were moved away finds an empty store, and what it does there it would record as done.
#[tokio::test]
async fn no_component_runs_and_nothing_serves_before_the_process_entered_its_pool() {
    let worked = |driver: &mut HostDriver| {
        let worked = Arc::new(AtomicBool::new(false));
        let component = Arc::clone(&worked);
        driver.spawn(async move { component.store(true, Ordering::SeqCst); Ok(()) });
        worked
    };

    let Supervision { mut driver, commands, mut lifecycle } = ready_driver();
    let (confirmed, entry) = tokio::sync::oneshot::channel::<()>();
    let watched = Arc::new(AtomicBool::new(false));
    let watcher = Arc::clone(&watched);
    driver.watch(async move { watcher.store(true, Ordering::SeqCst); });
    let before = worked(&mut driver);
    driver.enter_with(async move { Ok(entry.await.is_ok()) });
    let after = worked(&mut driver);
    let run = tokio::spawn(driver.run());
    for _ in 0..16 { tokio::task::yield_now().await; }
    assert!(!before.load(Ordering::SeqCst) && !after.load(Ordering::SeqCst));
    assert!(watched.load(Ordering::SeqCst), "what only watches does not wait");
    assert_eq!(lifecycle.current(), HostStatus::Starting);
    confirmed.send(()).unwrap();
    lifecycle.serving().await.unwrap();
    for _ in 0..16 { tokio::task::yield_now().await; }
    assert!(before.load(Ordering::SeqCst) && after.load(Ordering::SeqCst));
    commands.send(Command::Kill).unwrap();
    run.await.unwrap().unwrap();

    let Supervision { mut driver, commands: _commands, mut lifecycle } = ready_driver();
    let held = worked(&mut driver);
    driver.enter_with(async { Err(Anomaly::from_code(TEST_FAILED, "other media")) });
    let error = tokio::spawn(driver.run()).await.unwrap().unwrap_err();
    assert_eq!(error.code, TEST_FAILED);
    assert!(matches!(lifecycle.stopped().await, HostExit::Failed(_)));
    assert!(!held.load(Ordering::SeqCst));

    let Supervision { mut driver, commands, mut lifecycle } = ready_driver();
    let held = worked(&mut driver);
    let cancellation = driver.cancellation();
    driver.enter_with(async move { cancellation.cancelled().await; Ok(false) });
    let run = tokio::spawn(driver.run());
    commands.send(Command::Shutdown).unwrap();
    assert_eq!(lifecycle.stopped().await, HostExit::Drained);
    run.await.unwrap().unwrap();
    assert!(!held.load(Ordering::SeqCst));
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

#[tokio::test(start_paused = true)]
async fn a_component_that_does_not_stop_is_named_and_ends_no_later_than_its_time() {
    let Supervision { mut driver, commands, mut lifecycle } = ready_driver();
    let line = line!() + 1;
    driver.spawn(std::future::pending());
    driver.spawn(pending_component(&driver));
    let cleaned = Arc::new(AtomicBool::new(false));
    let cleanup = Arc::clone(&cleaned);
    driver.after_stop_with(Box::pin(async move { cleanup.store(true, Ordering::SeqCst) }));
    let run = tokio::spawn(driver.run());
    lifecycle.serving().await.unwrap();
    let told = tokio::time::Instant::now();
    commands.send(Command::Shutdown).unwrap();
    let error = run.await.unwrap().unwrap_err();
    assert!(told.elapsed() >= super::STOP_WITHIN && told.elapsed() < super::STOP_WITHIN + super::CLEANUP_WITHIN);
    assert_eq!(error.code, crate::errors::COMPONENT);
    assert!(error.message.as_deref().is_some_and(|message| message.contains(&format!("tests.rs:{line}:"))), "{error:?}");
    assert!(cleaned.load(Ordering::SeqCst));
}

/// A paused reader whose name another process took must not go on serving when it returns.
#[tokio::test]
async fn a_process_whose_member_record_is_anothers_stops_serving() {
    use rtdb_cell_membership::membership::agent::{MembershipAgent, MembershipConfig, PresenceState, StatelessDrain};
    use rtdb_cell_registers::records::{ControlRecords, MemberRole};
    use rtdb_store::register::{NodeId, Pool, RegisterStore};

    let records = ControlRecords::on(RegisterStore::in_memory());
    let member = || Arc::new(MembershipAgent::new(
        rtdb_effects::system::entropy().as_ref(), rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), Pool::new("app"), NodeId::new("follower-1"),
        "z1".into(),
        MemberRole::Follower { addr: "[fd00::7]:3001".into(), cache: None, schemas: Default::default(), draining: false },
        rtdb_identity_records::PoolRole::Follower,
        MembershipConfig::new(Duration::from_secs(15), Duration::from_secs(5)).unwrap(),
        records.clone(), Arc::new(StatelessDrain),
    ).unwrap());
    assert!(matches!(member().renew_once().await, PresenceState::Active { .. }));

    let Supervision { mut driver, commands: _commands, mut lifecycle } = ready_driver();
    driver.spawn(pending_component(&driver));
    driver.spawn(member().run(driver.cancellation()));
    let error = tokio::spawn(driver.run()).await.unwrap().unwrap_err();
    assert_eq!(error.code, rtdb_cell_registers::errors::MEMBER_DISPLACED);
    assert!(matches!(lifecycle.stopped().await, HostExit::Failed(_)));
}
