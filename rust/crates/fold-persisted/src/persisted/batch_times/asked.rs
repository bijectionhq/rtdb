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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_above_the_cap_or_the_head_is_not_looked_up() {
        assert_eq!((asked(false, 3, 7, Some(7), Some(3)), asked(false, 3, 7, None, None)), (Some(3), Some(3)));
        assert_eq!((asked(true, 3, 7, None, None), asked(false, -1, 7, None, None)), (None, None));
        assert_eq!((asked(false, 3, 8, Some(7), None), asked(false, 4, 7, None, Some(3))), (None, None));
    }
}
