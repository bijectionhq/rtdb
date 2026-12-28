//! Whether what a database has applied covers the time that a reader asks for. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::position::TransactionKey;
use {rtdb_storage_encoding::instant_text::Instant, rtdb_value::timestamp::Timestamp};

/// Whether the history through `head` holds every transaction up to `requested`. Nothing is before the first instant of
/// the log, so an empty history covers that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (requested.since_epoch() <= i64::MIN * 1_000
        || (head matches Some(head) && requested.since_epoch() <= head.system_time.0 * 1_000)),
))]
pub(crate) fn head_covers(head: Option<TransactionKey>, requested: Instant) -> bool {
    if requested.at_or_before(Timestamp(i64::MIN)) { return true; }
    match head {
        Some(head) => requested.at_or_before(head.system_time),
        None => false,
    }
}

/// The time that a read asks for, where the history through `head` does not cover it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> out == requested,
    out is None <==> (requested matches Some(at) ==> (at.since_epoch() <= i64::MIN * 1_000
        || (head matches Some(head) && at.since_epoch() <= head.system_time.0 * 1_000))),
))]
pub(crate) fn uncovered(head: Option<TransactionKey>, requested: Option<Instant>) -> Option<Instant> {
    match requested {
        Some(at) => if head_covers(head, at) { None } else { Some(at) },
        None => None,
    }
}

#[cfg(test)]
#[test]
fn a_head_covers_its_own_microsecond_and_no_nanosecond_after_it() {
    use rtdb_storage_encoding::position::TxId;
    let head = |micros| Some(TransactionKey { tx_id: TxId(1), system_time: Timestamp(micros) });
    let at = |seconds, nanos| Instant::new(seconds, nanos).unwrap();
    assert!(head_covers(head(1_000_001), at(1, 1_000)));
    assert!(!head_covers(head(1_000_001), at(1, 1_001)));
    assert!(head_covers(head(-1), at(-1, 999_999_000)) && !head_covers(head(-1), at(-1, 999_999_001)));
    assert!(head_covers(None, Timestamp(i64::MIN).into()) && !head_covers(None, at(-1, 0)));
    assert_eq!(uncovered(head(1_000_001), Some(at(1, 1_001))), Some(at(1, 1_001)));
    assert_eq!(uncovered(head(1_000_001), Some(at(1, 1_000))), None);
    assert_eq!(uncovered(None, None), None);
}
