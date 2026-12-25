//! What a reserved deadline append leaves after the segment is sealed or lost.

use crate::pending::*;
use vstd::prelude::*;

verus! {

/// A seal and a declared loss at the same end agree about a group that the log never reached.
fn a_seal_and_a_loss_agree_below_the_reservation(at: u64, end: u64, hot_base: Option<u64>) -> (out: (bool, Option<Roots>))
    ensures out.0 <==> out.1 == Some(Roots::Current),
{
    (ends_below(at, Some(end)), after_loss(at, Some(end), hot_base))
}

/// A group that the log committed at its position keeps its roots, also where its segment is lost.
fn a_committed_group_survives_the_loss(at: u64, durable: u64, base: u64) -> (out: (Roots, Option<Roots>))
    requires base <= at <= durable,
    ensures out.0 is Reserved, out.1 == Some(Roots::Reserved),
{
    (after_read(at, at, true), after_loss(at, Some(durable), Some(base)))
}

/// Another group at the position never brings in the reserved roots.
fn another_group_reserves_nothing(at: u64, group_end: u64, same_commitment: bool) -> (out: Roots)
    requires group_end != at || !same_commitment,
    ensures out is Current,
{
    after_read(at, group_end, same_commitment)
}

}
