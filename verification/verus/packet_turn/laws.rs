// What a fold relies on when it moves over acknowledged packets (`rtdb_tx::replay::Committed`).
use crate::packet::{admitted, turned, Turn};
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

/// A packet of another chain is never stood on.
proof fn another_chain_is_never_admitted(last: u64, head: u64)
    ensures !admitted(last, head, Some(false)),
{
}

}
