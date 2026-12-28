//! Leaf constants and seat identity shared across `agent::{asked_passes, key_watch, mover, residency}`.

use std::time::Duration;

use logkeeper_contract::SegmentId;

pub(super) const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);

/// How many questions and moves run at once.
pub(super) const QUESTIONS_AT_ONCE: usize = 16;

/// A held writer and the segment whose key it needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeySeat {
    pub(super) writer_epoch: u64,
    pub(super) segment: SegmentId,
}
