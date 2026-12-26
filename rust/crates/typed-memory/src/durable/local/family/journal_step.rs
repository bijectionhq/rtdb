//! Slot rotation, authenticated record labels and publication guards.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Slot { A, B }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Kind { Checkpoint, Receipt, Turn }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn alternate(slot: Slot) -> Slot {
    if slot is A { Slot::B } else { Slot::A }
}

pub(crate) open spec fn second(slot: Slot) -> bool { slot is B }

pub(crate) open spec fn record_label(kind: Kind) -> Seq<char> {
    match kind {
        Kind::Checkpoint => "checkpoint"@,
        Kind::Receipt => "receipt"@,
        Kind::Turn => "turn"@,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == alternate(slot),
))]
pub(crate) fn alternate_slot(slot: Slot) -> Slot {
    match slot { Slot::A => Slot::B, Slot::B => Slot::A }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == second(slot),
))]
pub(crate) fn slot_bit(slot: Slot) -> bool {
    matches!(slot, Slot::B)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if second(slot) { "family.b"@ } else { "family.a"@ },
))]
pub(crate) fn slot_name(slot: Slot) -> &'static str {
    match slot { Slot::A => "family.a", Slot::B => "family.b" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "checkpoint"@,
))]
pub(crate) fn checkpoint_label() -> &'static str {
    "checkpoint"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "receipt"@,
))]
pub(crate) fn receipt_label() -> &'static str {
    "receipt"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "turn"@,
))]
pub(crate) fn turn_label() -> &'static str {
    "turn"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == record_label(kind),
))]
pub(crate) fn label(kind: Kind) -> &'static str {
    match kind {
        Kind::Checkpoint => checkpoint_label(),
        Kind::Receipt => receipt_label(),
        Kind::Turn => turn_label(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (committed != checkpoint),
))]
pub(crate) fn needs_compaction(committed: u64, checkpoint: u64) -> bool {
    committed != checkpoint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (next == Some(proposed)),
))]
pub(crate) fn accepts_turn(next: Option<u64>, proposed: u64) -> bool {
    match next { Some(sequence) => sequence == proposed, None => false }
}
