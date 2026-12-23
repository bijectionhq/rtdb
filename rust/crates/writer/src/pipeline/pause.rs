//! The pause between runs of a step that failed or changed nothing.

use std::time::Duration;

mod pause_step;

/// The pause after `previous`: `first`, then twice the last one, up to `longest`.
pub(super) fn next_pause(previous: Option<Duration>, first: Duration, longest: Duration) -> Duration {
    let nanos = |pause: Duration| u64::try_from(pause.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(pause_step::pause_after(previous.map(nanos), nanos(first), nanos(longest)))
}
