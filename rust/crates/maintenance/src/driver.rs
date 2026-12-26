#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "driver_step.rs"]
mod driver_step;

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_value::error::Result;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

pub(crate) struct Completion { pub(crate) reply: oneshot::Sender<Result<()>>, pub(crate) _permit: OwnedSemaphorePermit }
impl Completion { pub(crate) fn send(self, result: Result<()>) { let _ = self.reply.send(result); } }

#[async_trait]
pub trait CycleWorker: Send + Sync {
    /// Complete all started object operations before returning on cancellation.
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()>;
}

#[derive(Clone)]
pub struct CycleHandle { signals: mpsc::Sender<()>, requests: mpsc::Sender<Completion>, capacity: Arc<Semaphore> }

impl CycleHandle {
    pub fn signal(&self) { let _ = self.signals.try_send(()); }
    pub async fn await_cycle(&self) -> Result<()> {
        let permit = Arc::clone(&self.capacity).acquire_owned().await.map_err(|_| crate::closed())?;
        let (send, receive) = oneshot::channel();
        self.requests.send(Completion { reply: send, _permit: permit }).await.map_err(|_| crate::closed())?;
        receive.await.map_err(|_| crate::closed())?
    }
}

pub struct CycleDriver {
    worker: Arc<dyn CycleWorker>,
    enabled: bool,
    signals: mpsc::Receiver<()>,
    requests: mpsc::Receiver<Completion>,
}

impl CycleDriver {
    pub fn new(worker: Arc<dyn CycleWorker>, enabled: bool, request_capacity: usize) -> Result<(Self, CycleHandle)> {
        if !driver_step::holds_waiters(request_capacity) { return Err(crate::invalid("Maintenance request capacity must be positive")); }
        let (signals, signal_receiver) = mpsc::channel(driver_step::signal_capacity());
        let (queue, permits) = driver_step::queue_and_permits(request_capacity);
        let (requests, request_receiver) = mpsc::channel(queue);
        Ok((Self { worker, enabled, signals: signal_receiver, requests: request_receiver }, CycleHandle { signals, requests, capacity: Arc::new(Semaphore::new(permits)) }))
    }

    /// Awaiters are acknowledged after a cycle started after their request was received.
    /// The owner must cancel and join this run when its leader term ends.
    pub async fn run(mut self, cancellation: CancellationToken) -> Result<()> {
        let mut pending: Vec<Completion> = Vec::new();
        loop {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break,
                Some(request) = self.requests.recv() => pending.push(request),
                Some(()) = self.signals.recv(), if self.enabled => (),
                else => break,
            }
            loop {
                let _ = self.signals.try_recv();
                while let Ok(request) = self.requests.try_recv() { pending.push(request); }
                let result = self.worker.collect(&cancellation).await;
                let end = driver_step::cycle_end(cancellation.is_cancelled(), result.is_err());
                if !driver_step::answers(end) { break; }
                for request in pending.drain(..) { request.send(result.clone()); }
                let signalled = driver_step::take_signal(self.enabled, end) && self.signals.try_recv().is_ok();
                if !driver_step::may_repeat(end) { break; }
                while let Ok(request) = self.requests.try_recv() { pending.push(request); }
                if !driver_step::asked_again(signalled, pending.len()) { break; }
            }
            if cancellation.is_cancelled() { break; }
        }
        self.requests.close();
        while let Ok(request) = self.requests.try_recv() { pending.push(request); }
        for request in pending { let _ = request.send(Err(crate::closed())); }
        Ok(())
    }
}
