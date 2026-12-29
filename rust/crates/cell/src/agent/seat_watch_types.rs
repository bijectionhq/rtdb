//! Leaf constants and seat identity shared across `agent::{asked_passes, key_watch, mover, residency}`.

use std::time::Duration;

pub(super) const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);

/// How many questions and moves run at once.
pub(super) const QUESTIONS_AT_ONCE: usize = 16;

/// A held writer whose node may be unable to use the keys of the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeySeat {
    pub(super) writer_epoch: u64,
}
