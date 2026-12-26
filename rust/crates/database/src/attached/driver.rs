use std::sync::Arc;

use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::{LocalAttachment, LocalCatalog};

#[path = "driver_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod driver_step;
use driver_step::Attaching;

enum LocalCatalogCommand<A, R> {
    Attach {
        name: String,
        request: R,
        slot: OwnedSemaphorePermit,
        completion: oneshot::Sender<Result<Arc<A>>>,
    },
    Detach { name: String, completion: oneshot::Sender<Result<()>> },
}

impl<A, R> LocalCatalogCommand<A, R> {
    /// Answers the caller of a command that no driver will apply.
    fn refuse(self, reason: Anomaly) {
        match self {
            Self::Attach { completion, .. } => { let _ = completion.send(Err(reason)); }
            Self::Detach { completion, .. } => { let _ = completion.send(Err(reason)); }
        }
    }
}

/// A reservation for one replay and attachment on its issuing cell.
pub struct AttachmentOpenPermit(OwnedSemaphorePermit);

/// The command port for changing a cell's hosted attachments.
pub struct AttachmentPort<A: LocalAttachment, R> {
    catalog: Arc<LocalCatalog<A>>,
    commands: mpsc::Sender<LocalCatalogCommand<A, R>>,
    slots: Arc<Semaphore>,
    open_limit: usize,
    closed: fn() -> Anomaly,
}

impl<A: LocalAttachment, R> AttachmentPort<A, R> {
    pub fn channel(
        catalog: Arc<LocalCatalog<A>>, capacity: usize, open_limit: usize, closed: fn() -> Anomaly,
    ) -> (Self, LocalCatalogDriver<A, R>) {
        let (sender, commands) = mpsc::channel(capacity);
        let port = Self { catalog: Arc::clone(&catalog), commands: sender, slots: Arc::new(Semaphore::new(open_limit)), open_limit, closed };
        (port, LocalCatalogDriver { catalog, commands })
    }

    pub fn catalog(&self) -> &Arc<LocalCatalog<A>> { &self.catalog }

    pub fn open_utilization(&self) -> f64 {
        1.0 - self.slots.available_permits() as f64 / driver_step::counted_slots(self.open_limit) as f64
    }

    pub fn try_reserve_open(&self) -> Result<Option<AttachmentOpenPermit>> {
        match Arc::clone(&self.slots).try_acquire_owned() {
            Ok(slot) => Ok(Some(AttachmentOpenPermit(slot))),
            Err(TryAcquireError::NoPermits) => Ok(None),
            Err(TryAcquireError::Closed) => Err((self.closed)()),
        }
    }

    pub async fn attach(
        &self, name: String, permit: AttachmentOpenPermit,
        request: R,
        confirm_existing: impl FnOnce(Arc<A>, &R) -> Result<Arc<A>>,
    ) -> Result<Arc<A>> {
        match driver_step::attaching(Arc::ptr_eq(&self.slots, permit.0.semaphore()), self.catalog.database(&name).ok()) {
            Attaching::Foreign => Err(Anomaly::from_code(crate::errors::MULTI_ATTACHMENT, "An attachment requires a reservation from this node")),
            Attaching::Confirm(database) => confirm_existing(database, &request),
            Attaching::Open => self.send_attach(name, permit, request).await,
        }
    }

    async fn send_attach(&self, name: String, permit: AttachmentOpenPermit, request: R) -> Result<Arc<A>> {
        let (completion, result) = oneshot::channel();
        self.commands.send(LocalCatalogCommand::Attach { name, request, slot: permit.0, completion }).await.map_err(|_| (self.closed)())?;
        result.await.map_err(|_| (self.closed)())?
    }

    pub async fn detach(&self, name: String) -> Result<()> {
        let (completion, result) = oneshot::channel();
        self.commands.send(LocalCatalogCommand::Detach { name, completion }).await.map_err(|_| (self.closed)())?;
        result.await.map_err(|_| (self.closed)())?
    }
}

/// Applies the commands that change a cell's local attachments.
pub struct LocalCatalogDriver<A: LocalAttachment, R> {
    catalog: Arc<LocalCatalog<A>>,
    commands: mpsc::Receiver<LocalCatalogCommand<A, R>>,
}

impl<A: LocalAttachment, R> LocalCatalogDriver<A, R> {
    pub async fn run(
        &mut self, cancellation: &CancellationToken,
        open: impl Fn(String, R) -> Result<Arc<A>>,
        confirm_existing: impl Fn(Arc<A>, &R) -> Result<Arc<A>>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break,
                command = self.commands.recv() => match command {
                    Some(LocalCatalogCommand::Attach { name, request, slot, completion }) => {
                        let result = match self.catalog.database(&name) {
                            Ok(database) => confirm_existing(database, &request),
                            Err(_) => open(name, request).and_then(|database| {
                                self.catalog.insert_open(Arc::clone(&database))?;
                                Ok(database)
                            }),
                        };
                        drop(slot);
                        let _ = completion.send(result);
                    }
                    Some(LocalCatalogCommand::Detach { name, completion }) => {
                        let _ = completion.send(self.catalog.detach(&name));
                    }
                    None => break,
                },
            }
        }
    }

    pub fn close(&mut self, closed: impl Fn() -> Anomaly) {
        self.commands.close();
        while let Ok(command) = self.commands.try_recv() {
            command.refuse(closed());
        }
        self.catalog.cancel_all();
        self.catalog.clear();
    }
}
