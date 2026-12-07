//! Retry of a pending typed change feed within one Flight request.

use std::{future::Future, time::Duration};

use rtdb_effects::Monotonic;
use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};

use crate::protocol::Outcome;

/// Retry a pending feed in the same Flight request, with one shared deadline.
/// The supplied wait must observe updates strictly newer than the pending head.
pub async fn poll_changes<T, Read, Update>(
    wait: Duration,
    monotonic: &dyn Monotonic,
    mut read: impl FnMut(Wait) -> Read,
    mut updated_after: impl FnMut(u64) -> Update,
) -> Outcome<T>
where
    Read: Future<Output = Outcome<Poll<T>>>,
    Update: Future<Output = Outcome<()>>,
{
    let deadline = monotonic.now().saturating_add(wait);
    loop {
        let wait_state = if wait.is_zero() {
            Wait::Immediate
        } else if monotonic.now() >= deadline {
            Wait::Expired
        } else {
            Wait::BeforeDeadline
        };
        match read(wait_state).await? {
            Poll::Ready(page) => return Ok(page),
            Poll::Pending { observed } if wait_state == Wait::BeforeDeadline => {
                tokio::select! {
                    biased;
                    result = updated_after(observed) => result?,
                    () = monotonic.sleep_until(deadline) => {}
                }
            }
            Poll::Pending { .. } => {
                return Err(crate::protocol::proto::refusal::Reason::IncompleteHistory(
                    crate::protocol::proto::Empty {},
                ));
            }
        }
    }
}
