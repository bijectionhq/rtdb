use std::{future::Future, sync::{Arc, Weak}, time::Duration};

use parking_lot::Mutex;
use rtdb_value::error::{NOT_HELD, Result};
use tokio::time::Instant;

/// How long a connection waits for its attachment to reopen.
pub const REOPEN_WAIT: Duration = Duration::from_secs(10);
const REOPEN_PAUSE: Duration = Duration::from_millis(20);

/// The attachment a session opened on and the placement its reopens continue.
pub struct PlacedSession<Attachment, Placement> {
    attachment: Mutex<Weak<Attachment>>,
    token: Arc<Placement>,
}

impl<A, P> PlacedSession<A, P> {
    pub fn new(attachment: &Arc<A>, token: &Arc<P>) -> Self {
        Self { attachment: Mutex::new(Arc::downgrade(attachment)), token: Arc::clone(token) }
    }

    pub fn token(&self) -> &Arc<P> { &self.token }

    /// Shares the new attachment across the session once it continues this placement.
    pub fn attachment(&self, current: Option<Arc<A>>, continues: impl FnOnce(&A, &Arc<P>) -> bool) -> Weak<A> {
        let mut attachment = self.attachment.lock();
        if let Some(current) = current
            && continues(&current, &self.token)
        {
            *attachment = Arc::downgrade(&current);
        }
        attachment.clone()
    }

    /// Retries a lost read while a reopen or writer recovery still holds the session's placement.
    pub async fn while_placed<T, Read, Reopen>(
        &self, now: Instant, mut read: impl FnMut() -> Read, mut reopened: impl FnMut(Instant) -> Reopen,
        still_placed: impl Fn(&Arc<P>) -> bool,
    ) -> Result<T>
    where
        Read: Future<Output = Result<T>>,
        Reopen: Future<Output = bool>,
    {
        let deadline = now + REOPEN_WAIT;
        loop {
            match read().await {
                Err(error) if error.code == NOT_HELD && (
                    reopened(deadline).await || still_placed(&self.token) &&
                        tokio::time::timeout_at(deadline, tokio::time::sleep(REOPEN_PAUSE)).await.is_ok()
                ) => {}
                read => return read,
            }
        }
    }
}
