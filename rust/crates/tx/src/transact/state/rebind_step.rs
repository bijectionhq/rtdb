//! Eligibility for moving an append to another transaction position.
//! Each predicate names the evidence that must be absent or preserved across the move.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_storage_encoding::time::EventOp;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CensusAction { MeasurePut, CountDelete }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == None) <==> (op is Erase),
        (out == Some(CensusAction::MeasurePut)) <==> (op is Put),
        (out == Some(CensusAction::CountDelete)) <==> (op is Delete || op is Redacted),
))]
pub(super) fn census_action(op: EventOp) -> Option<CensusAction> {
    match op {
        EventOp::Erase => None,
        EventOp::Put => Some(CensusAction::MeasurePut),
        EventOp::Delete | EventOp::Redacted => Some(CensusAction::CountDelete),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_puts_need_measurement_and_erases_prevent_rebinding() {
    assert_eq!(census_action(EventOp::Erase), None);
    assert_eq!(census_action(EventOp::Put), Some(CensusAction::MeasurePut));
    assert_eq!(census_action(EventOp::Delete), Some(CensusAction::CountDelete));
    assert_eq!(census_action(EventOp::Redacted), Some(CensusAction::CountDelete));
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
    ensures out == (no_attempt && !closed_ancestors),
))]
pub(super) fn plain_turn(no_attempt: bool, closed_ancestors: bool) -> bool {
    no_attempt && !closed_ancestors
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
    ensures out == (live && no_ttl && no_indexes && no_side && no_primary_key && no_constraints && no_groups),
))]
pub(super) fn plain_definition(
    live: bool, no_ttl: bool, no_indexes: bool, no_side: bool, no_primary_key: bool, no_constraints: bool, no_groups: bool,
) -> bool {
    live && no_ttl && no_indexes && no_side && no_primary_key && no_constraints && no_groups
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
    ensures out == (no_sweep && no_reclaim && no_seed && no_index_activation),
))]
pub(super) fn no_maintenance(no_sweep: bool, no_reclaim: bool, no_seed: bool, no_index_activation: bool) -> bool {
    no_sweep && no_reclaim && no_seed && no_index_activation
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
    ensures out == (has_writes && no_erasures),
))]
pub(super) fn clean_outcome(
    has_writes: bool, no_erasures: bool,
) -> bool {
    has_writes && no_erasures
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableRole { Data, Index, Changes, Unknown }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && same_count),
))]
pub(crate) fn put_shape(same_table: bool, same_count: bool) -> bool {
    same_table && same_count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left_empty && right_empty && left_plain && right_plain),
))]
pub(crate) fn plain_pair(left_empty: bool, right_empty: bool, left_plain: bool, right_plain: bool) -> bool {
    left_empty && right_empty && left_plain && right_plain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (principal && visibility && submit),
))]
pub(crate) fn adapter_identity(principal: bool, visibility: bool, submit: bool) -> bool {
    principal && visibility && submit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (plain && key && anchor),
))]
pub(crate) fn plain_anchor(plain: bool, key: bool, anchor: bool) -> bool {
    plain && key && anchor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded && fingerprint),
))]
pub(crate) fn retry_identity(recorded: bool, fingerprint: bool) -> bool {
    recorded && fingerprint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head && receipt && transaction),
))]
pub(crate) fn adapter_envelope(head: bool, receipt: bool, transaction: bool) -> bool {
    head && receipt && transaction
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current && present),
))]
pub(crate) fn claim_readable(current: bool, present: bool) -> bool {
    current && present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mutations && !empty),
))]
pub(crate) fn referenced_tables(mutations: bool, empty: bool) -> bool {
    mutations && !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (definition && indexes && metadata),
))]
pub(crate) fn table_rebindable(definition: bool, indexes: bool, metadata: bool) -> bool {
    definition && indexes && metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!empty && !origin),
))]
pub(crate) fn local_batch(empty: bool, origin: bool) -> bool {
    !empty && !origin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match known { Some(time) => time, None => minimum }),
))]
pub(crate) fn known_batch_time<T>(known: Option<T>, minimum: T) -> T {
    match known { Some(time) => time, None => minimum }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if data { TableRole::Data } else if index { TableRole::Index } else if changes { TableRole::Changes } else { TableRole::Unknown }),
))]
pub(crate) fn table_role(data: bool, index: bool, changes: bool) -> TableRole {
    if data { TableRole::Data }
    else if index { TableRole::Index }
    else if changes { TableRole::Changes }
    else { TableRole::Unknown }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if written { role } else { TableRole::Unknown }),
))]
pub(crate) fn written_role(written: bool, role: TableRole) -> TableRole {
    if written { role } else { TableRole::Unknown }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if eligible { Some(value) } else { None }),
))]
pub(crate) fn eligible_value<T>(eligible: bool, value: T) -> Option<T> {
    if eligible { Some(value) } else { None }
}

#[cfg(test)]
mod rebind_evidence_tests {
    use super::*;

    #[test]
    fn data_precedes_index_and_changes_require_written_basis() {
        assert_eq!(table_role(true, true, true), TableRole::Data);
        assert_eq!(table_role(false, true, true), TableRole::Index);
        let role = table_role(false, false, true);
        assert_eq!(written_role(true, role), TableRole::Changes);
        assert_eq!(written_role(false, role), TableRole::Unknown);
    }

    #[test]
    fn rebind_preserves_submission_and_claim_evidence() {
        assert!(!adapter_identity(true, false, true));
        assert!(!retry_identity(true, false));
        assert!(!claim_readable(false, true));
        assert_eq!(eligible_value(false, 7), None);
        assert_eq!(known_batch_time(Some(7), 0), 7);
        assert_eq!(known_batch_time(None, 0), 0);
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ChangeProgress { Expected, Staged, Recorded }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PostingCopy { Row, Effect }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Some(ChangeProgress::Staged)) <==> (before is Expected && copy is Row),
        (out == Some(ChangeProgress::Recorded)) <==> (before is Staged && copy is Effect),
        out != Some(ChangeProgress::Expected),
))]
pub(super) fn advance_posting(before: ChangeProgress, copy: PostingCopy) -> Option<ChangeProgress> {
    use ChangeProgress::{Expected, Recorded, Staged};
    use PostingCopy::{Effect, Row};
    match (before, copy) {
        (Expected, Row) => Some(Staged),
        (Staged, Effect) => Some(Recorded),
        (Expected, Effect) | (Staged, Row) | (Recorded, Row) | (Recorded, Effect) => None,
    }
}

#[cfg(test)]
#[test]
fn each_posting_accepts_exactly_one_row_then_one_effect() {
    use ChangeProgress::{Expected, Recorded, Staged};
    use PostingCopy::{Effect, Row};
    assert_eq!(advance_posting(Expected, Row), Some(Staged));
    assert_eq!(advance_posting(Expected, Effect), None);
    assert_eq!(advance_posting(Staged, Row), None);
    assert_eq!(advance_posting(Staged, Effect), Some(Recorded));
    assert_eq!(advance_posting(Recorded, Row), None);
    assert_eq!(advance_posting(Recorded, Effect), None);
}
