//! What a reader is told of a version that an erase took the content of.

#![allow(unexpected_cfgs)]

use rtdb_value::time::EventOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The operation that a reader is told. A redaction has no label that could allow its disclosure, so only a reader of every
/// row of the table (`every_row`) hears of it, and anybody else hears of a delete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Redacted ==> every_row,
    op is Redacted ==> out is Redacted || out is Delete,
    op is Redacted && every_row ==> out is Redacted,
    !(op is Redacted) ==> out == op,
))]
pub(super) fn told(op: EventOp, every_row: bool) -> EventOp {
    match op {
        EventOp::Redacted => if every_row { EventOp::Redacted } else { EventOp::Delete },
        _ => op,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_reader_of_every_row_hears_of_a_redaction() {
        assert_eq!((told(EventOp::Redacted, true), told(EventOp::Redacted, false)), (EventOp::Redacted, EventOp::Delete));
        for op in [EventOp::Put, EventOp::Delete, EventOp::Erase] {
            assert_eq!((told(op, true), told(op, false)), (op, op));
        }
    }
}
