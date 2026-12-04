use std::sync::Arc;

use rtdb_types::{Anomaly, Result};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::{LocalAttachment, LocalCatalog};

pub enum LocalCatalogCommand<A, R> {
    Attach {
        name: String,
        request: R,
        slot: OwnedSemaphorePermit,
        completion: oneshot::Sender<Result<Arc<A>>>,
    },
    Detach { name: String, completion: oneshot::Sender<Result<()>> },
}

/// Applies the commands that change a cell's local attachments.
pub struct LocalCatalogDriver<A: LocalAttachment, R> {
    catalog: Arc<LocalCatalog<A>>,
    commands: mpsc::Receiver<LocalCatalogCommand<A, R>>,
}

impl<A: LocalAttachment, R> LocalCatalogDriver<A, R> {
    pub fn channel(catalog: Arc<LocalCatalog<A>>, capacity: usize) -> (mpsc::Sender<LocalCatalogCommand<A, R>>, Self) {
        let (sender, commands) = mpsc::channel(capacity);
        (sender, Self { catalog, commands })
    }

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
            match command {
                LocalCatalogCommand::Attach { completion, .. } => { let _ = completion.send(Err(closed())); }
                LocalCatalogCommand::Detach { completion, .. } => { let _ = completion.send(Err(closed())); }
            }
        }
        self.catalog.cancel_all();
        self.catalog.clear();
    }
}
