// What a fold relies on when it moves over acknowledged packets (`rtdb_tx::replay::Committed`).
use crate::packet::{admitted, admits, turn, turned, Turn};
use vstd::prelude::*;

verus! {

/// A packet that is due never moves the fold back, and never past its head.
proof fn a_due_packet_moves_the_fold_forward(last: u64, head: u64, stood: Option<u64>)
    requires turned(last, head, stood) == Turn::Due,
    ensures
        last <= head,
        stood matches Some(at) ==> at <= last,
{
}

/// A cursor that retreats is refused even when its records are applied.
proof fn a_retreat_is_never_admitted(last: u64, head: u64)
    ensures !admitted(last, head, Some(false)),
{
}

/// For this database, stand_on accepts exactly the packets that stand_on_acknowledged selects.
fn admission_agrees_with_turn(last: u64, head: u64, stood: Option<u64>) {
    let continues = match stood {
        Some(prior) => Some(last >= prior),
        None => None,
    };
    let selected = turn(last, head, stood);
    let accepted = admits(last, head, continues);
    assert(accepted == (selected is Due));
    assert((selected is Later) == (last > head));
}

}
