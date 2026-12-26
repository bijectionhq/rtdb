//! The stages of one queued write, and the counts of one burst of writes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a write stands. The first dequeue starts its service, and no later decision starts it again.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WriteStage<T> {
    Queued(T),
    Serving(T),
    Decided { since: T, ready: T },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The stage once the write leaves the queue at `now`.
pub(super) open spec fn after_dequeue<T>(held: WriteStage<T>, now: T) -> WriteStage<T> {
    match held {
        WriteStage::Queued(_) => WriteStage::Serving(now),
        WriteStage::Serving(since) => WriteStage::Serving(since),
        WriteStage::Decided { since, ready } => WriteStage::Decided { since, ready },
    }
}

/// The stage once the write is decided at `now`. A write in the queue has no decision.
pub(super) open spec fn after_decision<T>(held: WriteStage<T>, now: T) -> WriteStage<T> {
    match held {
        WriteStage::Queued(at) => WriteStage::Queued(at),
        WriteStage::Serving(since) => WriteStage::Decided { since, ready: now },
        WriteStage::Decided { since, ready: _ } => WriteStage::Decided { since, ready: now },
    }
}

pub(super) open spec fn queue_entry<T>(held: WriteStage<T>) -> Option<T> {
    match held {
        WriteStage::Queued(at) => Some(at),
        WriteStage::Serving(_) => None,
        WriteStage::Decided { since: _, ready: _ } => None,
    }
}

pub(super) open spec fn service_start<T>(held: WriteStage<T>) -> Option<T> {
    match held {
        WriteStage::Queued(_) => None,
        WriteStage::Serving(since) => Some(since),
        WriteStage::Decided { since, ready: _ } => Some(since),
    }
}

pub(super) open spec fn decision_time<T>(held: WriteStage<T>) -> Option<T> {
    match held {
        WriteStage::Queued(_) => None,
        WriteStage::Serving(_) => None,
        WriteStage::Decided { since: _, ready } => Some(ready),
    }
}

/// A count that stops at the end of its range.
pub open spec fn count_with(held: usize, more: usize) -> int {
    if held + more > usize::MAX { usize::MAX as int } else { held + more }
}

pub open spec fn higher(one: usize, other: usize) -> usize { if one >= other { one } else { other } }

pub(super) open spec fn at_or_applied(marker: Option<(u64, u64)>, applied: u64) -> u64 {
    match marker { Some((_, at)) => at, None => applied }
}

pub(super) open spec fn belongs_to(marker: Option<(u64, u64)>, epoch: u64) -> bool {
    match marker { Some((owner, _)) => owner == epoch, None => true }
}

}

/// A sample belongs to one epoch and includes only ordered positions in its log.
/// A missing tail or confirmation contributes the applied position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let sent = at_or_applied(tail, applied);
        let confirmed = at_or_applied(landing, applied);
        out == if belongs_to(tail, epoch) && belongs_to(landing, epoch)
            && applied <= confirmed && confirmed <= sent && sent <= decided {
            Some((sent, confirmed))
        } else {
            None
        }
    }),
))]
pub(super) fn frontier_positions(
    epoch: u64, decided: u64, applied: u64, tail: Option<(u64, u64)>, landing: Option<(u64, u64)>,
) -> Option<(u64, u64)> {
    let sent = match tail {
        Some((owner, at)) if owner == epoch => at,
        Some(_) => return None,
        None => applied,
    };
    let confirmed = match landing {
        Some((owner, at)) if owner == epoch => at,
        Some(_) => return None,
        None => applied,
    };
    if applied <= confirmed && confirmed <= sent && sent <= decided {
        Some((sent, confirmed))
    } else {
        None
    }
}

/// The stage of a write that leaves the queue at `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after_dequeue(held, now),
))]
pub(super) fn dequeued<T>(held: WriteStage<T>, now: T) -> WriteStage<T> {
    match held {
        WriteStage::Queued(_) => WriteStage::Serving(now),
        WriteStage::Serving(since) => WriteStage::Serving(since),
        WriteStage::Decided { since, ready } => WriteStage::Decided { since, ready },
    }
}

/// The stage of a write that is decided at `now`. A new decision replaces only the time of the former one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after_decision(held, now),
))]
pub(super) fn decided<T>(held: WriteStage<T>, now: T) -> WriteStage<T> {
    match held {
        WriteStage::Queued(at) => WriteStage::Queued(at),
        WriteStage::Serving(since) => WriteStage::Decided { since, ready: now },
        WriteStage::Decided { since, ready: _ } => WriteStage::Decided { since, ready: now },
    }
}

/// When a write that still waits in the queue came there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == queue_entry(held),
))]
pub(super) fn queued_at<T>(held: WriteStage<T>) -> Option<T> {
    match held {
        WriteStage::Queued(at) => Some(at),
        WriteStage::Serving(_) => None,
        WriteStage::Decided { since: _, ready: _ } => None,
    }
}

/// When the service of a write started.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == service_start(held),
))]
pub(super) fn serving_since<T>(held: WriteStage<T>) -> Option<T> {
    match held {
        WriteStage::Queued(_) => None,
        WriteStage::Serving(since) => Some(since),
        WriteStage::Decided { since, ready: _ } => Some(since),
    }
}

/// When the decision of a write was ready to be sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decision_time(held),
))]
pub(super) fn ready_at<T>(held: WriteStage<T>) -> Option<T> {
    match held {
        WriteStage::Queued(_) => None,
        WriteStage::Serving(_) => None,
        WriteStage::Decided { since: _, ready } => Some(ready),
    }
}

/// Whether anyone reads the times of a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (commit || burst),
))]
pub(super) fn is_timed(commit: bool, burst: bool) -> bool {
    commit || burst
}

/// Whether the applied prefix holds the position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at <= applied,
))]
pub(super) fn is_covered(at: u64, applied: u64) -> bool {
    at <= applied
}

/// A count of a burst with `more`. It stops at the end of its range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count_with(held, more),
))]
pub(super) fn counted(held: usize, more: usize) -> usize {
    if more > usize::MAX - held { usize::MAX } else { held + more }
}

/// The deepest pipeline so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == higher(peak, depth),
))]
pub(super) fn deepest(peak: usize, depth: usize) -> usize {
    if peak >= depth { peak } else { depth }
}

/// A length of time as a trace says it. It stops at the end of the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if micros > u64::MAX { u64::MAX as int } else { micros as int },
))]
pub(super) fn told_micros(micros: u128) -> u64 {
    if micros > u64::MAX as u128 { u64::MAX } else { micros as u64 }
}

/// A count as a trace says it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == count as int,
))]
pub(super) fn told_count(count: usize) -> u64 {
    count as u64
}
