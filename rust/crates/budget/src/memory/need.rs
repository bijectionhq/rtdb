//! Whether a refused reservation can ever succeed.
//!
//! A full budget refuses what may fit a moment later. Work that does with less when a budget is full does so whatever the
//! cause, so the refusal keeps its kind, and only the end of a read or of a decision turns it into the lasting one. The memory that
//! a node has free never ends a write. The limit of unpublished bytes does, because a flush frees only what other writes hold.
//! That limit is a setting of the node, so no receipt records the refusal, and another node decides the write anew.

use rtdb_value::error::{Anomaly, Overload};

use super::{Cause, MemoryBudget, Refusal, levels::Up};
use crate::errors::{MEMORY_BUDGET_EXCEEDED, READ_OVER_MEMORY};

const NEEDED: &str = "memory-needed";
const ALLOWED: &str = "memory-allowed";

impl MemoryBudget {
    /// The refusal of `refusal.bytes` for a reservation that holds `held` already.
    pub(super) fn refused(&self, refusal: Refusal, held: usize) -> Anomaly {
        let never = matches!(refusal.cause, Cause::Full).then(|| self.never_fits(held, refusal.bytes)).flatten();
        let error = refusal.into_anomaly();
        match never {
            Some((needed, allowed)) => out_of_reach(error, needed as u64, allowed as u64),
            None => error,
        }
    }

    /// What one owner needs and the most that these budgets give, if that is less. The owner holds its own reservation and, below
    /// the scope of a read, all that the scope holds. A region that was paid for in advance has the size its work asked for, and
    /// an overdraft goes past the budgets above it, so neither says what there ever is.
    fn never_fits(&self, held: usize, more: usize) -> Option<(usize, usize)> {
        let (mut needed, mut allowed) = (held.saturating_add(more), usize::MAX);
        let mut budget = Some(self);
        while let Some(current) = budget {
            if matches!(current.up, Up::Prepaid(..) | Up::Beyond(..)) { return None; }
            if current.state.one_read { needed = needed.max(current.used_bytes().saturating_add(more)); }
            allowed = allowed.min(current.limit);
            budget = current.parent().map(|parent| &**parent);
        }
        (needed > allowed).then_some((needed, allowed))
    }
}

/// `error` with what its owner alone needs and the most that there ever is, if the need is above it.
pub fn out_of_reach(error: Anomaly, needed: u64, allowed: u64) -> Anomaly {
    if needed <= allowed { return error; }
    error.with_context(NEEDED, needed.into()).with_context(ALLOWED, allowed.into())
}

/// The bytes needed and allowed, if [`out_of_reach`] found the need above what there ever is.
fn sizes(error: &Anomaly) -> Option<(u64, u64)> {
    let size = |name| error.context.get(name).and_then(|bytes| bytes.as_u64());
    size(NEEDED).zip(size(ALLOWED))
}

/// `error` as the end of a decision: lasting, if the write alone holds more bytes than the limit of unpublished bytes. It names no
/// size, because the bytes also count rows that the caller may not see.
pub fn end_of_write(error: Anomaly) -> Anomaly {
    if error.overload() != Some(Overload::UnpublishedBytes) || sizes(&error).is_none() { return error; }
    let ended = Anomaly::from_code(READ_OVER_MEMORY,
        "This write reads and stores more bytes than this node lets one write hold, and a repeat does not help");
    if error.prior_use_unknown() { ended.with_prior_use_unknown() } else { ended }
}

/// `error` as the end of a read: lasting, if the read needs more memory than its budget ever gives. The sizes also count rows
/// that a scoped reader may not see, so only a reader who sees every row is told them.
pub fn end_of_read(error: Anomaly, sees_every_row: bool) -> Anomaly {
    let Some((needed, allowed)) = sizes(&error).filter(|_| error.code == MEMORY_BUDGET_EXCEEDED) else { return error };
    if !sees_every_row {
        return Anomaly::from_code(READ_OVER_MEMORY, "The read needs more memory than this node gives to one read. Ask for less at once, such as a smaller page");
    }
    Anomaly::from_code(READ_OVER_MEMORY, format!("The read needs {needed} bytes of memory, and this node gives at most {allowed}"))
        .with_context(NEEDED, needed.into())
        .with_context(ALLOWED, allowed.into())
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::{IncorrectKind, Kind, LimitKind};

    use super::*;

    #[test]
    fn only_what_never_fits_lasts_and_every_refusal_stays_a_full_budget_inside_a_read() {
        let node = MemoryBudget::new(100);
        let other = node.reserve(60).unwrap();
        for (bytes, lasts) in [(41, false), (100, false), (101, true)] {
            let refused = node.reserve(bytes).unwrap_err();
            assert!(refused.is_memory_exhausted());
            let ended = end_of_read(refused.clone(), true);
            assert_eq!(ended.code == READ_OVER_MEMORY, lasts, "{bytes}");
            assert_eq!(ended.is(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget))), lasts);
            if !lasts { assert_eq!(ended, refused); }
        }
        drop(other);
        let mut grown = std::sync::Arc::try_unwrap(node.reserve(60).unwrap()).unwrap();
        let ended = end_of_read(grown.cover(130).unwrap_err(), true);
        assert_eq!((ended.context[NEEDED].as_u64(), ended.context[ALLOWED].as_u64()), (Some(130), Some(100)));
        let scoped = end_of_read(grown.cover(130).unwrap_err(), false);
        assert!(scoped.code == READ_OVER_MEMORY && scoped.context.is_empty());
    }

    #[test]
    fn a_decision_ends_for_good_only_at_the_limit_of_unpublished_bytes() {
        let full = || Anomaly::overloaded(Overload::UnpublishedBytes, "full");
        assert_eq!(end_of_write(out_of_reach(full(), 100, 100)), full(), "it fits once the others are flushed");
        let ended = end_of_write(out_of_reach(full(), 101, 100).with_prior_use_unknown());
        assert!(ended.code == READ_OVER_MEMORY && ended.context.is_empty() && ended.prior_use_unknown());
        let node = MemoryBudget::new(100).reserve(101).unwrap_err();
        assert_eq!(end_of_write(node.clone()), node, "the free memory of a node ends no write");
    }

    #[test]
    fn the_reservations_of_one_read_add_up_and_those_of_others_do_not() {
        let node = MemoryBudget::new(100);
        let ends = |error| end_of_read(error, true).code == READ_OVER_MEMORY;
        let shared = node.scope();
        let first = shared.reserve(60).unwrap();
        assert!(!ends(shared.reserve(50).unwrap_err()), "another owner of the scope may end first");
        drop(first);
        let read = node.scope_of_read(usize::MAX);
        let first = read.scope().reserve(60).unwrap();
        assert!(ends(read.reserve(50).unwrap_err()));
        drop(first);
        let other = node.reserve(60).unwrap();
        assert!(!ends(read.reserve(50).unwrap_err()));
        drop(other);
        let capped = node.scope_of_read(10);
        assert!(ends(capped.reserve(11).unwrap_err()));
        let prepaid = node.prepay(20).unwrap();
        assert!(!ends(prepaid.reserve(21).unwrap_err()));
    }
}
