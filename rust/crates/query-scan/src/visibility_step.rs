//! Generation and lifetime decisions of a partition scan.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_schema_vocab::SystemColumn;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (column == None || column == Some(SystemColumn::Id)),
))]
pub(crate) fn stored_projection(column: Option<SystemColumn>) -> bool {
    match column {
        None | Some(SystemColumn::Id) => true,
        Some(SystemColumn::Iid | SystemColumn::ValidFrom | SystemColumn::ValidTo |
            SystemColumn::SystemFrom | SystemColumn::SystemTo | SystemColumn::WrittenBasis |
            SystemColumn::RangeEventPosition) => false,
    }
}

#[cfg(test)]
#[test]
fn stored_projection_excludes_written_basis() {
    assert!(stored_projection(None));
    assert!(stored_projection(Some(SystemColumn::Id)));
    assert!(!stored_projection(Some(SystemColumn::WrittenBasis)));
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn generation(expired: bool) -> bool { !expired }
pub open spec fn checks(expired: bool, retyped: usize) -> bool { generation(expired) && retyped > 0 }
pub open spec fn redacted(query: bool, all: bool) -> bool { query && !all }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == generation(expired),
))]
pub(crate) fn uses_generation(expired: bool) -> bool {
    !expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checks(expired, retyped),
))]
pub(crate) fn check_types(expired: bool, retyped: usize) -> bool {
    uses_generation(expired) && retyped != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == redacted(query, all),
))]
pub(crate) fn hide_redactions(query: bool, all: bool) -> bool {
    query && !all
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at is Some,
))]
pub(crate) fn read_expiry(at: Option<i64>) -> bool {
    at.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (column == None || column == Some(SystemColumn::Id) || column == Some(SystemColumn::WrittenBasis)),
))]
pub(crate) fn stored_in_put(column: Option<SystemColumn>) -> bool {
    match column {
        None | Some(SystemColumn::Id | SystemColumn::WrittenBasis) => true,
        Some(SystemColumn::Iid | SystemColumn::ValidFrom | SystemColumn::ValidTo |
            SystemColumn::SystemFrom | SystemColumn::SystemTo | SystemColumn::RangeEventPosition) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (column@ == required@),
))]
pub(crate) fn same_column(column: &str, required: &str) -> bool {
    column == required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!projected),
))]
pub(crate) fn append_column(projected: bool) -> bool {
    !projected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null),
))]
pub(crate) fn decode_expiry(null: bool) -> bool {
    !null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match micros { Some(at) => Some(Some(at)), None => None },
))]
pub(crate) fn expiry_value(micros: Option<i64>) -> Option<Option<i64>> {
    match micros { Some(at) => Some(Some(at)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at == None && generation == Some(0u64) && !restricted),
))]
pub(crate) fn all_winners(at: Option<i64>, generation: Option<u64>, restricted: bool) -> bool {
    at.is_none() && matches!(generation, Some(0)) && !restricted
}

#[cfg(test)]
#[test]
fn put_projection_keeps_payload_id_and_written_basis() {
    assert!(stored_in_put(None));
    for &column in SystemColumn::ALL {
        assert_eq!(stored_in_put(Some(column)), matches!(column, SystemColumn::Id | SystemColumn::WrittenBasis));
    }
}

#[cfg(test)]
#[test]
fn only_unrestricted_generation_zero_can_skip_winner_checks() {
    assert!(all_winners(None, Some(0), false));
    assert!(!all_winners(None, None, false));
    assert!(!all_winners(None, Some(1), false));
    assert!(!all_winners(Some(0), Some(0), false));
    assert!(!all_winners(None, Some(0), true));
}
