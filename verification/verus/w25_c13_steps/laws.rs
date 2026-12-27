//! Composition laws for fresh evidence, bounded searches and request decisions.

use crate::admission_rule::{identifier_bytes, route_identifier};
use crate::unit_evidence::unit_evidence_step as unit;
use crate::{disposal_step, kernel_step, ledger_loss_step, list_collection_step, tracing_step, unit_evidence};
use vstd::prelude::*;

verus! {

fn a_wrong_width_request_is_redirected_to_the_bound_database(requested: &[u8], bound: [u8; 16])
    -> (out: Result<(), [u8; 16]>)
    requires requested@.len() != 16,
    ensures out == Err::<(), [u8; 16]>(bound),
{
    route_identifier(requested, bound)
}

/// M59. Reissuing the exact bytes sent with a rebound is admitted at the same binding.
fn a_redirected_request_is_admitted_when_reissued(requested: &[u8], bound: [u8; 16])
    requires !(requested@ =~= bound@),
{
    let first = route_identifier(requested, bound);
    assert(first is Err);
    if let Err(redirect) = first {
        let encoded = identifier_bytes(&redirect);
        assert(encoded@ == bound@);
        let second = route_identifier(encoded, bound);
        assert(second is Ok);
    }
}

proof fn an_unobserved_range_cannot_excuse_a_drop(facts: kernel_step::DisposalFacts<i64, u128>)
    requires disposal_step::unobserved_range(facts.unread.recorded, facts.unread.readers, facts.unread.accounted),
    ensures kernel_step::unread_of(facts) is Keep,
{
}

proof fn the_bound_ledger_is_excluded_from_the_inherited_search(database: u128, value: u64)
    ensures !ledger_loss_step::inherited(database, disposal_step::scoped(database, value).0),
{
}

proof fn a_parent_read_consumes_exactly_one_fork(depth: u32, remaining: u32)
    requires ledger_loss_step::above(depth) == Some(remaining),
    ensures remaining < depth, remaining + 1 == depth,
{
}

proof fn a_report_never_double_counts_a_span(sent: u64, reported: u64)
    ensures
        tracing_step::delivered(sent, reported) + tracing_step::refused(sent, reported) == sent,
        reported >= sent ==> tracing_step::delivered(sent, reported) == 0,
{
}

proof fn a_shareable_child_never_needs_compaction(scalar: bool, null_type: bool, nulls: usize)
    requires list_collection_step::share(scalar, null_type, nulls),
    ensures !list_collection_step::compact(scalar, nulls),
{
}

proof fn a_list_charge_covers_its_view(rows: usize, field: usize)
    requires list_collection_step::charge(32 * rows + 8 * field + 4096) is Some,
    ensures list_collection_step::charge(8 * field + 512) is Some,
{
}

proof fn only_a_pending_read_both_blocks_and_fails_to_settle(answer: Option<bool>)
    ensures (unit::blocks(answer) && !unit::resolution(answer)) <==> answer is None,
{
    match answer {
        None | Some(true) | Some(false) => {}
    }
}

proof fn completed_damage_never_requests_another_read(damaged: bool)
    ensures
        !(unit::finished(damaged) is Again),
        unit::finished(damaged) is Aside <==> damaged,
{
}

fn only_an_unanswered_read_blocks_writes_without_settling(met: unit_evidence::Met) {
    let evidence = unit_evidence::evidence(met);
    let writes_held = unit_evidence::holds_writes(evidence);
    let settled = unit_evidence::settles(evidence);
    assert((writes_held && !settled) == (met is NoAnswer));
    assert(!writes_held == (met is Damaged));
    assert(settled == (met is Units));
}

}
