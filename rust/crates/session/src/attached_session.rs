use std::{future::Future, sync::{Arc, Weak}, time::Duration};

use parking_lot::Mutex;
use rtdb_value::error::Result;
use bijection_effects::{Monotonic, Tick};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attached_session_step;

/// How long a connection waits for its attachment to reopen.
pub const REOPEN_WAIT: Duration = Duration::from_secs(10);
const REOPEN_PAUSE: Duration = Duration::from_millis(20);

/// The attachment a session opened on and the placement its reopens continue.
pub struct AttachedSession<Attachment, Placement> {
    attachment: Mutex<Weak<Attachment>>,
    token: Arc<Placement>,
}

impl<A, P> AttachedSession<A, P> {
    pub fn new(attachment: &Arc<A>, token: &Arc<P>) -> Self {
        Self { attachment: Mutex::new(Arc::downgrade(attachment)), token: Arc::clone(token) }
    }

    pub fn token(&self) -> &Arc<P> { &self.token }

    /// Shares the new attachment across the session once it continues this placement.
    pub fn attachment(&self, current: Option<Arc<A>>, continues: impl FnOnce(&A, &Arc<P>) -> bool) -> Weak<A> {
        let mut attachment = self.attachment.lock();
        let continuing = current.filter(|current| continues(current, &self.token));
        *attachment = attached_session_step::shared(continuing.as_ref().map(Arc::downgrade), attachment.clone());
        attachment.clone()
    }

    /// Retries a lost read while a reopen or writer recovery still holds the session's placement.
    pub async fn while_placed<T, Read, Reopen>(
        &self, clock: &dyn Monotonic, mut read: impl FnMut() -> Read, mut reopened: impl FnMut(Tick) -> Reopen,
        still_placed: impl Fn(&Arc<P>) -> bool,
    ) -> Result<T>
    where
        Read: Future<Output = Result<T>>,
        Reopen: Future<Output = bool>,
    {
        let deadline = clock.now().saturating_add(REOPEN_WAIT);
        loop {
            match read().await {
                Err(error) if error.is_not_here() && (
                    reopened(deadline).await || still_placed(&self.token) &&
                        tokio::select! {
                            biased;
                            () = clock.sleep_until(deadline) => false,
                            () = clock.sleep(REOPEN_PAUSE) => true,
                        }
                ) => {}
                read => return read,
            }
        }
    }
}
