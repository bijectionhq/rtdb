//! Retained generation, sample provenance and erasure history selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: erase_part = RTDB.Erase.PartRead.liveBranch
pub open spec fn active_branch_spec(dropped: bool) -> bool { !dropped }

// lean-link: erase_part = RTDB.Erase.PartRead.generationOf
pub open spec fn active_generation_spec(branch: Option<(u64, bool)>) -> Option<u64> {
    match branch {
        Some((generation, dropped)) => if active_branch_spec(dropped) { Some(generation) } else { None },
        None => None,
    }
}

// lean-link: erase_part = RTDB.Erase.PartRead.hasHit
pub open spec fn attached_spec(previous: bool, hit: bool) -> bool { previous || hit }

// lean-link: erase_part = RTDB.Erase.PartRead.imageSource
pub open spec fn image_source_spec<B, K>(basis: Option<B>, key: Option<K>) -> Option<(B, K)> {
    match basis {
        None => None,
        Some(origin) => match key {
            None => None,
            Some(id) => Some((origin, id)),
        },
    }
}

// lean-link: erase_part = RTDB.Erase.PartRead.sampleWriter
pub open spec fn sample_writer_spec(ancestor: Option<[u8; 16]>, head: [u8; 16]) -> [u8; 16] {
    match ancestor { Some(writer) => writer, None => head }
}

// lean-link: erase_part = RTDB.Erase.PartRead.expirySource
pub open spec fn expiry_source_spec<T>(expires: bool, missing: usize, ended: Option<T>) -> Option<T> {
    if expires && missing == 0 { ended } else { None }
}

// lean-link: erase_part = RTDB.Erase.PartRead.countDebt
pub open spec fn count_debt_spec(missing: usize, erased: usize) -> bool {
    missing > 0 && erased > 0
}

// lean-link: erase_part = RTDB.Erase.PartRead.putDefinition
pub open spec fn put_definition_spec<T>(old: bool, defined: Option<T>) -> Option<T> {
    if old { None } else { defined }
}

// lean-link: erase_part = RTDB.Erase.PartRead.carrierOrigin
pub open spec fn carrier_origin_spec(put: Option<Option<u64>>, version: u64) -> u64 {
    match put {
        Some(written) => match written { Some(at) => at, None => 0 },
        None => version,
    }
}
}

/// Earlier generations still contribute units, but cannot supply an image in the current schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == put_definition_spec(old, defined),
))]
pub(crate) fn put_definition<T>(old: bool, defined: Option<T>) -> Option<T> {
    if !old { defined } else { None }
}

/// The outer option distinguishes a put without a written basis from a delete.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carrier_origin_spec(put, version),
))]
pub(crate) fn carrier_origin(put: Option<Option<u64>>, version: u64) -> u64 {
    match put {
        Some(Some(at)) => at,
        Some(None) => 0,
        None => version,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!hold && !system && !bound),
))]
// lean-link: erase_part = RTDB.Erase.PartRead.primaryTable
pub(crate) fn primary_table(hold: bool, system: bool, bound: bool) -> bool {
    !hold && !system && !bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == active_branch_spec(dropped),
))]
pub(crate) fn active_branch(dropped: bool) -> bool {
    !dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == active_generation_spec(branch),
))]
pub(crate) fn active_generation(branch: Option<(u64, bool)>) -> Option<u64> {
    match branch {
        Some((generation, dropped)) => if active_branch(dropped) { Some(generation) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == attached_spec(previous, hit),
))]
pub(crate) fn attached(previous: bool, hit: bool) -> bool {
    previous || hit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!defined && index_dropped),
))]
// lean-link: erase_part = RTDB.Erase.PartRead.droppedWithIndex
pub(crate) fn dropped_with_index(defined: bool, index_dropped: bool) -> bool {
    !defined && index_dropped
}

/// Only a complete image can supply the group for an expiry fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expiry_source_spec(expires, missing, ended),
))]
pub(crate) fn expiry_source<T>(expires: bool, missing: usize, ended: Option<T>) -> Option<T> {
    if missing != 0 || !expires { None } else { ended }
}

/// A damaged version matters to the count only where the erase takes a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count_debt_spec(missing, erased),
))]
pub(crate) fn count_debt(missing: usize, erased: usize) -> bool {
    missing != 0 && erased != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == image_source_spec(basis, key),
))]
pub(crate) fn image_source<B, K>(basis: Option<B>, key: Option<K>) -> Option<(B, K)> {
    match (basis, key) {
        (Some(origin), Some(id)) => Some((origin, id)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sample_writer_spec(ancestor, head),
))]
pub(crate) fn sample_writer(ancestor: Option<[u8; 16]>, head: [u8; 16]) -> [u8; 16] {
    match ancestor { Some(id) => id, None => head }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!erase),
))]
pub(crate) fn above_erase(erase: bool) -> bool {
    !erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put || delete),
))]
pub(crate) fn carries_units(put: bool, delete: bool) -> bool {
    put || delete
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_earlier_put_keeps_its_origin_without_borrowing_a_definition_or_delete_version() {
        assert_eq!(put_definition(true, Some(11)), None);
        assert_eq!(put_definition(false, Some(11)), Some(11));
        assert_eq!(put_definition::<u64>(false, None), None);
        assert_eq!(carrier_origin(Some(Some(7)), 11), 7);
        assert_eq!(carrier_origin(Some(None), 11), 0);
        assert_eq!(carrier_origin(None, 11), 11);
    }

    #[test]
    fn incomplete_images_leave_count_debt_without_supplying_an_expiry_group() {
        assert_eq!(expiry_source(true, 1, Some(11)), None);
        assert!(count_debt(1, 1));
        assert!(!count_debt(1, 0));
        assert!(!count_debt(0, 1));
        assert_eq!(expiry_source(true, 0, Some(11)), Some(11));
        assert_eq!(expiry_source(false, 0, Some(11)), None);
        assert_eq!(expiry_source::<u64>(true, 0, None), None);
    }

    #[test]
    fn retained_images_require_live_generations_and_both_source_coordinates() {
        assert_eq!(active_generation(None), None);
        assert_eq!(active_generation(Some((7, true))), None);
        assert_eq!(active_generation(Some((7, false))), Some(7));
        assert_eq!(image_source(Some(12), Some("k")), Some((12, "k")));
        assert_eq!(image_source::<u64, _>(None, Some("k")), None);
        assert_eq!(image_source::<_, &str>(Some(12), None), None);
        assert_eq!(sample_writer(Some([3; 16]), [4; 16]), [3; 16]);
        assert_eq!(sample_writer(None, [4; 16]), [4; 16]);
    }
}
