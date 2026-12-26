//! Composition laws for the decisions used by the four production callers.

use crate::{extension_step, reclaim_step, suspension_step, ticket_step};
use suspension_step::Refused;
use vstd::prelude::*;

verus! {

/// A writer that was replaced learns nothing of a suspension.
proof fn a_replaced_writer_hears_no_other_reason(suspended: bool)
    ensures suspension_step::admission(false, suspended) == Err::<(), Refused>(Refused::Replaced),
{
}

/// The writer of a resume stands above the one that was suspended.
proof fn an_issued_epoch_is_later(epoch: u64, next: u64)
    requires suspension_step::following(epoch) == Ok::<u64, Refused>(next),
    ensures next > epoch,
{
}

/// Two epochs with one successor are the same, so no two suspended writers are followed by one.
proof fn one_epoch_follows_one_writer(one: u64, other: u64, next: u64)
    requires
        suspension_step::following(one) == Ok::<u64, Refused>(next),
        suspension_step::following(other) == Ok::<u64, Refused>(next),
    ensures one == other,
{
}

/// What a pass already decided stays where it is.
proof fn no_decision_moves_an_earlier_one<D, K>(lists: (Seq<D>, Seq<K>), decision: Result<D, K>)
    ensures
        forall|i: int| 0 <= i < lists.0.len() ==> #[trigger] reclaim_step::recorded(lists, decision).0[i] == lists.0[i],
        forall|i: int| 0 <= i < lists.1.len() ==> #[trigger] reclaim_step::recorded(lists, decision).1[i] == lists.1[i],
{
}

/// The two lists together grow by one with each candidate, so none is left out and none is told twice.
proof fn every_decision_is_kept_once<D, K>(lists: (Seq<D>, Seq<K>), decision: Result<D, K>)
    ensures
        reclaim_step::recorded(lists, decision).0.len() + reclaim_step::recorded(lists, decision).1.len()
            == lists.0.len() + lists.1.len() + 1,
{
}

/// A longer text never takes a smaller charge.
proof fn a_longer_text_is_charged_no_less(length: int, longer: int)
    requires 0 <= length <= longer,
    ensures 0 < ticket_step::escaped(length) <= ticket_step::escaped(longer),
{
}

/// The charge of a ticket covers each of its parts.
proof fn every_part_counts(parts: Seq<usize>, i: int)
    requires 0 <= i < parts.len(),
    ensures parts[i] <= ticket_step::sum_of(parts, parts.len() as int),
{
    ticket_step::sums_grow(parts, i, i);
    ticket_step::sums_grow(parts, i + 1, parts.len() as int);
}

/// Staged writes that end where the root stands add nothing to it.
proof fn no_tip_extends_itself(last: Option<(i64, i64)>, tip: (u64, i64))
    ensures !extension_step::extends(last, tip, tip.0),
{
}

/// The last staged write is at one tip only.
proof fn one_write_names_one_tip(last: Option<(i64, i64)>, one: (u64, i64), other: (u64, i64))
    requires extension_step::is_tip(last, one), extension_step::is_tip(last, other),
    ensures one == other,
{
}

}
