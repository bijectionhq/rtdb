//! Composition laws for point admission, evidence and retained index reads.

use crate::{collection_kind_step, derive_step, descendant_step, index_source_step, kept_total_step, quarantine_step};
use vstd::prelude::*;

verus! {

fn policy_mismatch_survives_transport(permission: bool, unauthenticated: bool, unsupported: bool) {
    let protected = descendant_step::denied(permission, unauthenticated);
    let mismatch = descendant_step::failure(true, protected, unsupported);
    let ordinary = descendant_step::failure(false, protected, unsupported);
    assert(mismatch is Replication);
    assert((ordinary is Protected) == (permission || unauthenticated));
    assert((ordinary is Unsupported) == (!permission && !unauthenticated && unsupported));
}

fn one_binding_names_only_one_member(
    bindings: &[u32], ordinal: usize, requested: u32, target: Option<u128>, member: u128, other: u128, forbidden: bool,
) {
    let slot = descendant_step::requested(bindings, ordinal);
    let at = match slot {
        Some(binding) => *binding == requested,
        None => false,
    };
    let allowed = descendant_step::point_allowed(at, target, member);
    let rejected = descendant_step::rejects_binding(target, member, forbidden);
    let foreign = descendant_step::rejects_binding(target, other, false);
    assert(allowed ==> ordinal < bindings@.len() && bindings@[ordinal as int] == requested);
    assert(allowed ==> (rejected == forbidden));
    assert(allowed && !foreign ==> member == other);
}


proof fn a_database_without_a_suffix_has_no_record_offset(end: usize)
    requires collection_kind_step::named_database(end, end),
    ensures end == 32, collection_kind_step::next(end, end) is None,
{
}

proof fn a_record_starts_immediately_after_the_id(end: usize, len: usize)
    requires collection_kind_step::named_database(end, len), end < len,
    ensures collection_kind_step::next(end, len) == Some(33usize),
{
}

proof fn a_present_empty_seal_differs_from_an_absent_seal()
    ensures
        quarantine_step::held_size(Some(0usize)) == Some(0u32),
        quarantine_step::held_size(None) is None,
        quarantine_step::tagged(true) != quarantine_step::tagged(false),
{
}

proof fn the_two_optional_fields_use_the_same_presence_byte(at: Option<i64>)
    ensures kept_total_step::discriminator(at) == quarantine_step::tagged(at is Some),
{
}

proof fn a_transaction_position_supersedes_the_commit_slot(tx: i64, order: u64, a: u32, b: u32)
    ensures derive_step::positioned(Some((tx, order)), a) == derive_step::positioned(Some((tx, order)), b),
{
}

proof fn an_erase_replaces_every_previously_replaced_interval(erase: bool, valid: (i64, i64))
    ensures derive_step::replaced(true, derive_step::replaced(erase, valid)) == (i64::MIN, i64::MAX),
{
}

proof fn a_row_live_at_the_later_cut_is_live_at_the_earlier_cut(deadline: Option<i64>, a: i64, b: i64)
    requires a <= b, kept_total_step::live(deadline, b),
    ensures kept_total_step::live(deadline, a),
{
}

proof fn the_last_live_cut_precedes_the_deadline(at: i64, cut: i64)
    requires kept_total_step::live(Some(at), cut),
    ensures cut < at, !kept_total_step::live(Some(at), at),
{
}

proof fn the_order_of_a_pages_leaves_does_not_matter(a: (bool, Option<i64>), b: (bool, Option<i64>))
    ensures index_source_step::joined(a, b) == index_source_step::joined(b, a),
{
}

proof fn one_unknown_leaf_keeps_the_page_age_unknown(admitted: bool, other: (bool, Option<i64>))
    ensures index_source_step::joined((admitted, None), other) == (admitted || other.0, None::<i64>),
{
}

proof fn a_finite_row_budget_requires_serial_admission(cap: usize, pages: usize, seen: usize, count: usize)
    requires cap < usize::MAX, index_source_step::fits(cap, seen, count),
    ensures !index_source_step::can_buffer(true, cap, true, pages), seen + count < usize::MAX,
{
}

}
