//! Wire bounds and admission for the single database bearer in VerifyDatabaseBearer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < len <= limit)))]
pub(crate) fn envelope_size(len: usize, limit: usize) -> bool {
    len != 0 && len <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (len <= limit)))]
pub(crate) fn within_limit(len: usize, limit: usize) -> bool {
    len <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (fields == 8)))]
pub(crate) fn claims_header(fields: u64) -> bool {
    fields == 8
}

/// Only zero omits the access restriction. An invalid nonzero mask invalidates the entire claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(None) <==> bits == 0,
        out is None <==> bits != 0 && decoded is None,
        bits != 0 && decoded is Some ==> out == Some(decoded),
))]
pub(crate) fn access_field<T>(bits: u16, decoded: Option<T>) -> Option<Option<T>> {
    match (bits, decoded) {
        (0, _) => Some(None),
        (_, Some(access)) => Some(Some(access)),
        (_, None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (finished && !empty_rights && valid_coverage && expires > 0),
))]
pub(crate) fn complete(finished: bool, empty_rights: bool, valid_coverage: bool, expires: i64) -> bool {
    finished && !empty_rights && valid_coverage && expires > 0
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CoverageForm {
    Cell,
    Ranges,
    Database,
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Cell <==> fields == 1 && tag == 0,
        out is Ranges <==> fields == 2 && tag == 1,
        out is Database <==> fields == 3 && tag == 2,
        out is Invalid <==> !((fields == 1 && tag == 0) || (fields == 2 && tag == 1) || (fields == 3 && tag == 2)),
))]
pub(crate) fn coverage_form(fields: u64, tag: u8) -> CoverageForm {
    match (fields, tag) {
        (1, 0) => CoverageForm::Cell,
        (2, 1) => CoverageForm::Ranges,
        (3, 2) => CoverageForm::Database,
        _ => CoverageForm::Invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> fields == 1,
        out == Some(true) <==> fields == 2,
        out is None <==> fields != 1 && fields != 2,
))]
pub(crate) fn range_has_end(fields: u64) -> Option<bool> {
    match fields { 1 => Some(false), 2 => Some(true), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < count <= limit as int),
))]
pub(crate) fn range_count(count: u64, limit: usize) -> bool {
    count > 0 && count <= limit as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> fields == 1 && tag == 0,
        out == Some(true) <==> fields == 2 && tag == 1,
        out is None <==> !((fields == 1 && tag == 0) || (fields == 2 && tag == 1)),
))]
pub(crate) fn lists_pools(fields: u64, tag: u8) -> Option<bool> {
    match (fields, tag) { (1, 0) => Some(false), (2, 1) => Some(true), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after_previous != Some(false))))]
pub(crate) fn pool_order(after_previous: Option<bool>) -> bool {
    match after_previous { None => true, Some(after) => after }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_signer != Some(true))))]
pub(crate) fn issuer_separate(same_signer: Option<bool>) -> bool {
    match same_signer { None => true, Some(same) => !same }
}

/// Subtract in a wider type so even opposite ends of the timestamp domain have an exact difference.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (issued <= now < expires && expires - issued <= limit),
))]
pub(crate) fn live(issued: i64, now: i64, expires: i64, limit: i64) -> bool {
    issued <= now && now < expires && (expires as i128) - (issued as i128) <= limit as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell_matches && !zero_subject && subject_matches && pool_allowed && !retire_pool && current),
))]
pub(crate) fn admits(
    cell_matches: bool, zero_subject: bool, subject_matches: bool, pool_allowed: bool, retire_pool: bool, current: bool,
) -> bool {
    cell_matches && !zero_subject && subject_matches && pool_allowed && !retire_pool && current
}
