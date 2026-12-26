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
    ensures out <==> (!defined && index_dropped),
))]
pub(crate) fn dropped_with_index(defined: bool, index_dropped: bool) -> bool {
    !defined && index_dropped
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
