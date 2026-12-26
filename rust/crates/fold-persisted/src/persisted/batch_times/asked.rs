//! Which position a question for an applied transaction may be looked up at. The Verus area is `batch_asked`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The position of the transaction `(position, time)`, where a snapshot can record it. A snapshot with staged writes answers for
/// none, and none is recorded above the snapshot's cap or its newest transaction `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !staged && position >= 0 && (cap matches Some(cap) ==> time <= cap) && (head matches Some(head) ==> position <= head),
    out matches Some(at) ==> at == position,
))]
pub(super) fn asked(staged: bool, position: i64, time: i64, cap: Option<i64>, head: Option<i64>) -> Option<u64> {
    if staged || position < 0 { return None; }
    if let Some(cap) = cap { if time > cap { return None; } }
    if let Some(head) = head { if position > head { return None; } }
    Some(position as u64)
}

/// Only positions representable in a stored event can be written to the batch table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at <= i64::MAX,
    out matches Some(position) ==> position == at,
))]
pub(super) fn event_position(at: u64) -> Option<i64> {
    if at > i64::MAX as u64 { None } else { Some(at as i64) }
}

/// The time and position bounds for sharing raw durable predecessors.
/// A negative transaction id precedes every durable position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match basis {
        None => cap is None,
        Some(pair) => cap == Some(pair.1) && pair.0 <= through,
    },
))]
pub(super) fn shares_stream(cap: Option<i64>, basis: Option<(i64, i64)>, through: u64) -> bool {
    match (cap, basis) {
        (None, None) => true,
        (Some(time), Some((position, recorded))) => {
            time == recorded && (position < 0 || position as u64 <= through)
        }
        _ => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_above_the_cap_or_the_head_is_not_looked_up() {
        assert_eq!((asked(false, 3, 7, Some(7), Some(3)), asked(false, 3, 7, None, None)), (Some(3), Some(3)));
        assert_eq!((asked(true, 3, 7, None, None), asked(false, -1, 7, None, None)), (None, None));
        assert_eq!((asked(false, 3, 8, Some(7), None), asked(false, 4, 7, None, Some(3))), (None, None));
    }

    #[test]
    fn stored_positions_do_not_wrap_into_negative_transactions() {
        assert_eq!(event_position(i64::MAX as u64), Some(i64::MAX));
        assert_eq!(event_position(i64::MAX as u64 + 1), None);
        assert_eq!(event_position(u64::MAX), None);
    }

    #[test]
    fn shared_predecessors_require_the_same_time_cap_and_no_future_batch() {
        assert!(shares_stream(None, None, 0));
        assert!(!shares_stream(Some(0), None, 0));
        assert!(!shares_stream(None, Some((0, 0)), 0));
        assert!(!shares_stream(Some(1), Some((0, 0)), 0));
        assert!(shares_stream(Some(1), Some((-1, 1)), 0));
        assert!(shares_stream(Some(1), Some((2, 1)), 2));
        assert!(!shares_stream(Some(1), Some((3, 1)), 2));
        assert!(shares_stream(Some(1), Some((i64::MAX, 1)), u64::MAX));
    }
}
