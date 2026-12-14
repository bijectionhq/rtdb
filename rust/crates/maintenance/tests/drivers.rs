use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}}, task::Poll};
use async_trait::async_trait;
use rtdb_maintenance::{CycleDriver, CycleWorker};
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

struct GatedCycle { started: Semaphore, release: Semaphore, calls: AtomicUsize }
#[async_trait]
impl CycleWorker for GatedCycle {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        tokio::select! {
            _ = cancellation.cancelled() => Err(Anomaly::from_code(rtdb_value::error::Code::new("test/cancelled", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "cancelled")),
            permit = self.release.acquire() => { permit.unwrap().forget(); Ok(()) }
        }
    }
}

#[tokio::test]
async fn concurrent_gc_awaiters_receive_a_cycle_started_after_their_arrival() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), true, 8).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    handle.signal();
    worker.started.acquire().await.unwrap().forget();
    let mut first = Box::pin(handle.await_cycle());
    let mut second = Box::pin(handle.await_cycle());
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.release.add_permits(1);
    worker.started.acquire().await.unwrap().forget();
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.release.add_permits(1);
    first.await.unwrap(); second.await.unwrap();
    assert_eq!(worker.calls.load(Ordering::SeqCst), 2);
    cancel.cancel(); task.await.unwrap().unwrap();
}

#[tokio::test]
async fn disabled_gc_accepts_admin_requests_and_cancellation_completes_waiters() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), false, 8).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    let mut awaiter = Box::pin(handle.await_cycle());
    assert!(futures::poll!(awaiter.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    cancel.cancel();
    assert_eq!(awaiter.await.unwrap_err().code.name, "rtdb.maintenance/closed");
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn request_capacity_includes_awaiters_already_received_by_the_driver() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), true, 1).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    let mut first = Box::pin(handle.await_cycle());
    assert!(futures::poll!(first.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    let mut second = Box::pin(handle.await_cycle());
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.release.add_permits(1);
    tokio::time::timeout(std::time::Duration::from_secs(1), first).await.unwrap().unwrap();
    assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
    assert!(futures::poll!(second.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    worker.release.add_permits(1);
    second.await.unwrap();
    cancel.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn automatic_follow_up_does_not_delay_completed_awaiters() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), true, 1).unwrap();
    let cancel = CancellationToken::new();
    let task = tokio::spawn(driver.run(cancel.clone()));
    let mut request = Box::pin(handle.await_cycle());
    assert!(futures::poll!(request.as_mut()).is_pending());
    worker.started.acquire().await.unwrap().forget();
    handle.signal();
    worker.release.add_permits(1);
    worker.started.acquire().await.unwrap().forget();
    assert_eq!(futures::poll!(request.as_mut()), Poll::Ready(Ok(())));
    cancel.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn disabled_cycles_ignore_signals_received_during_manual_collection() {
    let worker = Arc::new(GatedCycle { started: Semaphore::new(0), release: Semaphore::new(0), calls: AtomicUsize::new(0) });
    let (driver, handle) = CycleDriver::new(worker.clone(), false, 1).unwrap();
    let cancel = CancellationToken::new();
    let mut run = Box::pin(driver.run(cancel.clone()));
    let mut request = Box::pin(handle.await_cycle());
    assert!(futures::poll!(request.as_mut()).is_pending());
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
    handle.signal();
    worker.release.add_permits(1);
    assert!(futures::poll!(run.as_mut()).is_pending());
    assert_eq!(futures::poll!(request.as_mut()), Poll::Ready(Ok(())));
    assert_eq!(worker.calls.load(Ordering::SeqCst), 1);
    cancel.cancel();
    run.await.unwrap();
}
