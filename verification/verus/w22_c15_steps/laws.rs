//! Consequences of combining the decisions used by the production callers.

use crate::{
    asked_dues_step::{Follow, Ledger, ledger_owner, stripped},
    expiry_carries_step::{complete, visible},
    fresh_step::{Point, mirror},
    opened_step::{needs_request, opens_agree},
    statement_batch_step::{Command, query_kind, starts},
    witnesses_step::{adds_place, clocks, covers_all},
};
use vstd::prelude::*;

verus! {

proof fn opening_without_decoding_rules_out_retirement(framed: bool, retired: bool)
    requires !needs_request(framed, retired),
    ensures !framed && !retired,
{
}

proof fn distinct_floor_maps_always_refuse_the_opening(receipt: bool)
    ensures !opens_agree(receipt, false),
{
}

proof fn whole_coverage_precludes_later_exact_additions(whole: bool, named: bool)
    ensures
        covers_all(whole, false),
        !adds_place(covers_all(whole, false), named),
        adds_place(whole, named) <==> !covers_all(whole, named),
{
}

proof fn rescheduling_the_wake_keeps_the_premise(at: i64, old_wake: i64, new_wake: i64)
    ensures clocks(at, old_wake).0 == clocks(at, new_wake).0,
{
}

proof fn parking_at_the_same_cut_preserves_both_mirror_positions(head: u64, last: u64)
    ensures
        mirror(Point::Hot(head, last)) == mirror(Point::Cold(head, last)),
        mirror(Point::Cold(head, last)) == (head, last),
{
}

proof fn every_query_starts_an_implicit_transaction(command: Command)
    requires query_kind(command),
    ensures starts(command),
{
}

proof fn only_rewrites_can_name_a_different_ledger(database: u128, entry: Ledger<u128>)
    requires ledger_owner(database, stripped(entry)) != database,
    ensures entry is RewriteCondemned,
{
}

proof fn stripping_the_archive_turn_preserves_the_owner(database: u128, turn: u64)
    ensures
        stripped(Ledger::<u128>::ReviewArchive(turn)) == Follow::<u128>::ReviewArchive,
        ledger_owner(database, stripped(Ledger::<u128>::ReviewArchive(turn))) == database,
{
}

proof fn a_later_version_cannot_exclude_an_admitted_group(at: (i64, u64), time: i64, before: u64, after: u64)
    requires before <= after, visible(at, (time, before)),
    ensures visible(at, (time, after)),
{
}

proof fn a_parked_mirror_sees_the_same_grouped_admissions(at: (i64, u64), time: i64, head: u64, last: u64)
    ensures visible(at, (time, mirror(Point::Hot(head, last)).0))
        <==> visible(at, (time, mirror(Point::Cold(head, last)).0)),
{
}

proof fn a_single_admission_at_the_cut_forms_a_complete_checkpoint(cut: (i64, u64))
    ensures complete(1, visible(cut, cut)),
{
}

}
