//! Consequences of composing the decisions made at production boundaries.

use crate::{
    decimal_float_step as decimal, ending_step as ending, fence_edits_step as fences,
    history_floor_step as history, receipt_admission_step as receipt, system_tables_step as catalog,
};
use vstd::prelude::*;

verus! {

proof fn slot_agreement_is_transitive(
    a: bool, x: Seq<u8>, b: bool, y: Seq<u8>, c: bool, z: Seq<u8>,
)
    requires receipt::same_slot(a, x, b, y), receipt::same_slot(b, y, c, z),
    ensures receipt::same_slot(a, x, c, z),
{}

proof fn a_progress_name_cannot_be_a_data_prefix(key: Seq<u8>)
    requires ending::starts(key, ending::progress_bytes()),
    ensures !ending::starts(key, ending::data_bytes()),
{
    assert(key[0] == 101);
    assert(ending::data_bytes()[0] == 100);
}

proof fn the_owner_cannot_have_two_ends(key: Seq<u8>, end: usize)
    requires ending::first_slash(key, Some(32usize)), ending::first_slash(key, Some(end)),
    ensures end == 32,
{
    if end < 32 {
        assert(key[end as int] != 47);
    } else if end > 32 {
        assert(key[32] != 47);
    }
}

proof fn the_writer_owes_only_a_raise_supported_by_both_floors(raised: u64, active: u64, collected: u64)
    ensures history::owes(history::bound(raised, active), collected)
        <==> (history::owes(raised, collected) && history::owes(active, collected)),
{}

fn certification_consumes_exactly_the_owed_prefix(raised: u64, active: u64, collected: u64) {
    if let Some(target) = history::collection_target(raised, active, collected) {
        assert(collected < target && target <= raised && target <= active);
        let remaining = history::collection_target(raised, active, target);
        assert(remaining is None);
    } else {
        assert(collected >= raised || collected >= active);
    }
}

proof fn a_settled_floor_covers_every_earlier_copy_requirement(raised: u64, active: u64, settled: u64)
    requires !history::owes(active, settled),
    ensures !history::owes(history::bound(raised, active), settled),
{}

fn a_quiet_journal_has_no_key_work(tiled: bool, settled: bool, pending: usize, cursor: bool) {
    let rows = history::prune_journal(history::JournalCheck::Retirements { tiled, settled });
    let keys = history::prune_journal(history::JournalCheck::Leases { pending });
    let sweep = history::prune_journal(history::JournalCheck::Sweep { cursor });
    assert((!rows && !keys && !sweep) <==> (tiled && settled && pending == 0 && !cursor));
}

fn review_leaves_no_retirement_or_unpruned_catalog(pending: usize, fork: bool, copy: history::RetainedCopy) {
    let ready = history::can_review_history(pending, fork);
    let blocked = history::retained_blocks(copy);
    assert(ready && !blocked ==> pending == 0 && !fork
        && (copy is Selected || copy is Empty || copy == (history::RetainedCopy::Pruned { archive_below: false })));
}

fn a_clean_copy_does_not_cover_an_archived_run(preserved: bool) {
    let below = history::archive_blocks(preserved);
    let blocked = history::retained_blocks(history::RetainedCopy::Pruned { archive_below: below });
    assert(blocked <==> !preserved);
}

proof fn the_encoded_ledger_flag_passes_the_decoder(stamp: Option<bool>)
    ensures fences::permitted(fences::mark(stamp), stamp is Some),
{}

proof fn regrouping_issuer_and_mutation_changes_preserves_the_fold(before: bool, issuer: bool, mutation: bool)
    ensures fences::joined(before, fences::joined(issuer, mutation))
        == fences::joined(fences::joined(before, issuer), mutation),
{}

proof fn changing_constraint_kind_does_not_remove_the_name(range: bool, grouped: bool)
    requires range || grouped,
    ensures !catalog::absent(range, grouped), !catalog::unchanged(None),
{}

proof fn removing_both_index_kinds_is_the_only_way_to_lose_a_name(ordered: bool, side: bool)
    ensures catalog::present(ordered, side) <==> (!ordered && !side) == false,
{}

proof fn the_bit_cutoff_cannot_discard_a_larger_coefficient(power: u32, small: u64, large: u64)
    requires small <= large, !decimal::too_small(power, small),
    ensures !decimal::too_small(power, large),
{}

proof fn overflow_and_underflow_preserve_the_same_sign(negative: bool)
    ensures decimal::signed_limit(negative, true) - decimal::signed_limit(negative, false)
        == 9218868437227405312int,
{}

}
