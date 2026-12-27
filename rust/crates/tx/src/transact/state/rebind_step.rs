//! Eligibility for moving an append to another transaction position.
//! Each predicate names the evidence that must be absent or preserved across the move.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_claims && no_incarnation && no_gate && no_admission && no_read_count && no_actor),
))]
pub(super) fn plain_fences(
    no_claims: bool, no_incarnation: bool, no_gate: bool, no_admission: bool, no_read_count: bool, no_actor: bool,
) -> bool {
    no_claims && no_incarnation && no_gate && no_admission && no_read_count && no_actor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_manifest && no_intent && no_settlement && no_deadline),
))]
pub(super) fn plain_publication(no_manifest: bool, no_intent: bool, no_settlement: bool, no_deadline: bool) -> bool {
    no_manifest && no_intent && no_settlement && no_deadline
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_unchanged && no_absent && no_witnesses && no_answers),
))]
pub(super) fn plain_evidence(no_unchanged: bool, no_absent: bool, no_witnesses: bool, no_answers: bool) -> bool {
    no_unchanged && no_absent && no_witnesses && no_answers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_frontiers && no_births && no_probes && no_unavailable_births),
))]
pub(super) fn empty_adoption(no_frontiers: bool, no_births: bool, no_probes: bool, no_unavailable_births: bool) -> bool {
    no_frontiers && no_births && no_probes && no_unavailable_births
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_attempt && !closed_ancestors),
))]
pub(super) fn plain_turn(no_attempt: bool, closed_ancestors: bool) -> bool {
    no_attempt && !closed_ancestors
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_family && no_copies),
))]
pub(super) fn plain_holds(no_family: bool, no_copies: bool) -> bool {
    no_family && no_copies
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_table && same_id && same_time && same_expectation),
))]
pub(super) fn same_version_guard(same_table: bool, same_id: bool, same_time: bool, same_expectation: bool) -> bool {
    same_table && same_id && same_time && same_expectation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_id && same_interval && same_width),
))]
pub(super) fn same_row_shape(same_id: bool, same_interval: bool, same_width: bool) -> bool {
    same_id && same_interval && same_width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_table && same_interval && same_ids),
))]
pub(super) fn same_delete(same_table: bool, same_interval: bool, same_ids: bool) -> bool {
    same_table && same_interval && same_ids
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live && no_ttl && no_indexes && no_side && no_staged && no_constraints && no_groups),
))]
pub(super) fn plain_definition(
    live: bool, no_ttl: bool, no_indexes: bool, no_side: bool, no_staged: bool, no_constraints: bool, no_groups: bool,
) -> bool {
    live && no_ttl && no_indexes && no_side && no_staged && no_constraints && no_groups
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_require && no_guards && no_requires && empty_then && empty_otherwise),
))]
pub(super) fn plain_request(
    no_require: bool, no_guards: bool, no_requires: bool, empty_then: bool, empty_otherwise: bool,
) -> bool {
    no_require && no_guards && no_requires && empty_then && empty_otherwise
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_metadata && no_dated_units && no_namespace),
))]
pub(super) fn plain_transaction(no_metadata: bool, no_dated_units: bool, no_namespace: bool) -> bool {
    no_metadata && no_dated_units && no_namespace
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_registration && no_renewal && no_index_changes && no_expiries),
))]
pub(super) fn plain_write(no_registration: bool, no_renewal: bool, no_index_changes: bool, no_expiries: bool) -> bool {
    no_registration && no_renewal && no_index_changes && no_expiries
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (no_sweep && no_reclaim && no_seed && no_index_expiry),
))]
pub(super) fn no_maintenance(no_sweep: bool, no_reclaim: bool, no_seed: bool, no_index_expiry: bool) -> bool {
    no_sweep && no_reclaim && no_seed && no_index_expiry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!bound && no_start && no_end && no_expiry),
))]
pub(super) fn plain_put(bound: bool, no_start: bool, no_end: bool, no_expiry: bool) -> bool {
    !bound && no_start && no_end && no_expiry
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!bound && no_units),
))]
pub(super) fn plain_delete(bound: bool, no_units: bool) -> bool {
    !bound && no_units
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (all_time && no_expiry && referenced),
))]
pub(super) fn frame_put(all_time: bool, no_expiry: bool, referenced: bool) -> bool {
    all_time && no_expiry && referenced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_writes && no_bindings && no_deadlines && no_cancellations && no_erasures),
))]
pub(super) fn clean_outcome(
    has_writes: bool, no_bindings: bool, no_deadlines: bool, no_cancellations: bool, no_erasures: bool,
) -> bool {
    has_writes && no_bindings && no_deadlines && no_cancellations && no_erasures
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (table_home && write_home && no_declarations),
))]
pub(super) fn home_batch(table_home: bool, write_home: bool, no_declarations: bool) -> bool {
    table_home && write_home && no_declarations
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((put || delete) && all_time),
))]
pub(super) fn data_header(put: bool, delete: bool, all_time: bool) -> bool {
    (put || delete) && all_time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (data && all_time),
))]
pub(super) fn data_delete(data: bool, all_time: bool) -> bool {
    data && all_time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (staged_empty && effects_empty),
))]
pub(super) fn changes_consumed(staged_empty: bool, effects_empty: bool) -> bool {
    staged_empty && effects_empty
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_headers_need_an_unbounded_put_or_delete() {
        assert!(data_header(true, false, true));
        assert!(data_header(false, true, true));
        assert!(!data_header(false, false, true));
        assert!(!data_header(true, false, false));
        assert!(!data_header(false, true, false));
    }

    #[test]
    fn a_rebind_consumes_both_copies_of_the_change_index() {
        assert!(changes_consumed(true, true));
        assert!(!changes_consumed(true, false));
        assert!(!changes_consumed(false, true));
    }

    #[test]
    fn a_plain_put_excludes_bound_tables_and_each_time_override() {
        assert!(plain_put(false, true, true, true));
        assert!(!plain_put(true, true, true, true));
        assert!(!plain_put(false, false, true, true));
        assert!(!plain_put(false, true, false, true));
        assert!(!plain_put(false, true, true, false));
    }
}
