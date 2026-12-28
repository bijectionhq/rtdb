//! What a receipt of a lifecycle verb must say to be the answer to its order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A writer took up the database in an epoch, and the scope that serves it now is of that epoch or a later one.
pub open spec fn reached(born: u64, serving: u64) -> bool { 0 < born <= serving }

/// A receipt above version zero has a seal and the frame that it opens. No batch holds version zero, so it has neither.
pub open spec fn proved(version: u64, sealed: bool, framed: bool) -> bool {
    if version == 0 { !sealed && !framed } else { sealed && framed }
}

/// The cut has a position, and it is at or after the fence.
pub open spec fn past(at: Option<u64>, fence: u64) -> bool { at matches Some(at) && fence <= at }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reached(born, serving)))]
pub(super) fn epoch_serves(born: u64, serving: u64) -> bool {
    born > 0 && born <= serving
}

/// Whether birth evidence is that of the database that the reply says was created.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_subject && reached(born, serving) && same_place,
))]
pub(super) fn names_birth(same_subject: bool, born: u64, serving: u64, same_place: bool) -> bool {
    same_subject && epoch_serves(born, serving) && same_place
}

/// Whether two cuts tell the same time, or neither tells one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(super) fn same_time(one: Option<i64>, other: Option<i64>) -> bool {
    match (one, other) {
        (Some(one), Some(other)) => one == other,
        (None, None) => true,
        _ => false,
    }
}

/// Whether a told cut is the one that an order named. A position that is missing on both sides is no match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_database && asked is Some && asked == told && asked_time == told_time,
))]
pub(super) fn cut_matches(
    same_database: bool, asked: Option<u64>, told: Option<u64>, asked_time: Option<i64>, told_time: Option<i64>,
) -> bool {
    let same_position = match (asked, told) {
        (Some(asked), Some(told)) => asked == told,
        _ => false,
    };
    same_database && same_position && same_time(asked_time, told_time)
}

/// Whether birth evidence is that of the child that was attached. A child that branched from nothing is no fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_child && branched && same_cell))]
pub(super) fn names_child(same_child: bool, branched: bool, same_cell: bool) -> bool {
    same_child && branched && same_cell
}

/// Whether a receipt is under the retry key asked. `same` is none where no key was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same != Some(false)))]
pub(super) fn key_answers(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => true,
    }
}

/// Whether the version of a fence's head can be one that the suspended epoch reached.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> head > 0 && (suspended matches Some(epoch) ==> epoch <= head),
))]
pub(super) fn fence_stands(head: u64, suspended: Option<u64>) -> bool {
    head > 0 && match suspended {
        Some(epoch) => epoch <= head,
        None => true,
    }
}

/// Whether the anchor of a cut is what its fence stands on: the frame that it opened, or the genesis where it opened none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    opened ==> out == same_frame,
    !opened ==> out == genesis,
))]
pub(super) fn anchor_fits(opened: bool, genesis: bool, same_frame: bool) -> bool {
    if opened { same_frame } else { genesis }
}

/// Whether the epoch of a resumption comes after the suspended one, which is retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> suspended < successor))]
pub(super) fn succeeds(successor: u64, suspended: u64) -> bool {
    successor > suspended
}

/// Whether a resumption took up its database at the fence or after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> past(at, fence)))]
pub(super) fn reaches_fence(at: Option<u64>, fence: u64) -> bool {
    match at {
        Some(at) => at >= fence,
        None => false,
    }
}

/// The key, successor and named head must all answer the same resumption.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_key && suspended < successor && past(at, fence) && same_cut,
))]
pub(super) fn resumes(
    same_key: bool, successor: u64, suspended: u64, at: Option<u64>, fence: u64, same_cut: bool,
) -> bool {
    same_key && succeeds(successor, suspended) && reaches_fence(at, fence) && same_cut
}

/// Whether a receipt holds the evidence that its version asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> proved(version, sealed, framed)))]
pub(super) fn proof_fits(version: u64, sealed: bool, framed: bool) -> bool {
    if version > 0 { sealed && framed } else { !sealed && !framed }
}

/// An erase can advance the head during suspension.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> suspended <= predecessor && placement == Some((true, true)),
))]
pub(super) fn restore_scope(suspended: u64, predecessor: u64, placement: Option<(bool, bool)>) -> bool {
    predecessor >= suspended && matches!(placement, Some((true, true)))
}

/// A specified time binds the target. An omitted time leaves the version binding intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && position == Some(target) && (time is Some ==> time == told),
))]
pub(super) fn restores_cut(
    same_database: bool, target: u64, position: Option<u64>, time: Option<i64>, told: Option<i64>,
) -> bool {
    let Some(at) = position else { return false; };
    same_database && at == target && (time.is_none() || same_time(time, told))
}

/// A replacement's birth covers a positive version on a nonempty source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && same_cell && covered == version && version > 0 && source > 0,
))]
pub(super) fn loss_source(same_database: bool, same_cell: bool, covered: u64, version: u64, source: u64) -> bool {
    same_database && same_cell && covered == version && covered != 0 && source != 0
}

/// Physical log positions. The first batch in the successor contains just the marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> marker == source + 1 && base == marker && previous == source && last == marker
        && root_bytes == 32 && same_place && same_frame,
))]
pub(super) fn marker_batch(
    source: u64, marker: u64, base: u64, previous: u64, last: u64,
    root_bytes: usize, same_place: bool, same_frame: bool,
) -> bool {
    let Some(next) = source.checked_add(1) else { return false; };
    marker == next && base == marker && previous == source && last == marker
        && root_bytes == 32 && same_place && same_frame
}

/// Version coordinates. The marker and surviving cut both carry the signed cap time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> signed == restored && surviving == (signed.0, signed.2)
        && marker == (Some(signed.1), signed.2),
))]
pub(super) fn marker_versions(
    signed: (u64, u64, Option<i64>), restored: (u64, u64, Option<i64>),
    surviving: (u64, Option<i64>), marker: (Option<u64>, Option<i64>),
) -> bool {
    let Some(at) = marker.0 else { return false; };
    signed.0 == surviving.0 && signed.0 == restored.0 && signed.1 == at && signed.1 == restored.1
        && same_time(signed.2, surviving.1) && same_time(signed.2, restored.2) && same_time(signed.2, marker.1)
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RestoreProof<M, C, E> {
    Unchanged,
    Cold(M, C, E),
    Invalid,
}

/// A cold rewind must carry all three pieces together and change writers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unchanged <==> predecessor == successor && marker is None && cut is None && opening is None,
    out is Cold <==> predecessor < successor && marker is Some && cut is Some && opening is Some,
    out matches RestoreProof::Cold(m, c, e) ==> marker == Some(m) && cut == Some(c) && opening == Some(e),
))]
pub(super) fn restore_proof<M, C, E>(
    predecessor: u64, successor: u64, marker: Option<M>, cut: Option<C>, opening: Option<E>,
) -> RestoreProof<M, C, E> {
    match (marker, cut, opening) {
        (None, None, None) if predecessor == successor => RestoreProof::Unchanged,
        (Some(m), Some(c), Some(e)) if predecessor < successor => RestoreProof::Cold(m, c, e),
        _ => RestoreProof::Invalid,
    }
}

/// Both an exact opening and the preceding end of a fork must fit the retained source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at <= through))]
pub(super) fn source_covers(at: u64, through: u64) -> bool {
    at <= through
}

/// The record must name this opening and the source must already include it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_digest && at <= through))]
pub(super) fn source_frame(same_digest: bool, at: u64, through: u64) -> bool {
    same_digest && source_covers(at, through)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn exact_source_binds_both_the_digest_and_the_inclusive_end() {
        assert!(source_frame(true, 52, 52));
        assert!(!source_frame(true, 53, 52));
        assert!(!source_frame(false, 51, 52));
    }

    #[test]
    fn rewind_separates_the_physical_successor_from_the_logical_marker() {
        assert!(marker_batch(52, 53, 53, 52, 53, 32, true, true));
        assert!(!marker_batch(u64::MAX, 0, 0, u64::MAX, 0, 32, true, true));
        assert!(!marker_batch(52, 53, 53, 51, 53, 32, true, true));
        let signed = (7, 11, Some(0));
        assert!(marker_versions(signed, signed, (7, Some(0)), (Some(11), Some(0))));
        assert!(!marker_versions(signed, signed, (7, Some(0)), (Some(53), Some(0))));
        assert!(!marker_versions(signed, signed, (7, Some(0)), (Some(11), None)));
        assert!(!marker_versions(signed, signed, (7, Some(0)), (None, Some(0))));
        assert!(loss_source(true, true, 7, 7, 52));
        assert!(!loss_source(true, true, 0, 0, 52));
        assert!(!loss_source(true, false, 7, 7, 52));
    }

    #[test]
    fn restore_requires_the_same_placement_and_a_current_epoch() {
        assert!(restore_scope(5, 6, Some((true, true))));
        assert!(restore_scope(5, 5, Some((true, true))));
        assert!(!restore_scope(6, 5, Some((true, true))));
        assert!(!restore_scope(5, 5, Some((true, false))));
        assert!(!restore_scope(5, 5, Some((false, true))));
        assert!(!restore_scope(5, 5, None));
    }

    #[test]
    fn resumption_requires_the_key_and_cut_even_at_the_fence() {
        assert!(resumes(true, 6, 5, Some(7), 7, true));
        assert!(!resumes(false, 6, 5, Some(7), 7, true));
        assert!(!resumes(true, 6, 5, Some(7), 7, false));
        assert!(!resumes(true, 6, 5, None, 7, true));
        assert!(!resumes(true, 5, 5, Some(8), 7, true));
        assert!(!resumes(true, 6, 5, Some(6), 7, true));
    }

    #[test]
    fn an_unspecified_restore_time_still_requires_the_named_version() {
        assert!(restores_cut(true, 0, Some(0), None, Some(0)));
        assert!(restores_cut(true, 0, Some(0), Some(0), Some(0)));
        assert!(!restores_cut(true, 0, Some(0), Some(0), None));
        assert!(!restores_cut(true, 0, Some(0), Some(0), Some(1)));
        assert!(!restores_cut(true, 0, None, None, None));
        assert!(!restores_cut(true, 0, Some(1), None, None));
        assert!(!restores_cut(false, 0, Some(0), None, None));
    }

    #[test]
    fn only_a_complete_rewind_changes_the_writer() {
        use RestoreProof::*;
        for marker in [None, Some(1)] {
            for cut in [None, Some(2)] {
                for opening in [None, Some(3)] {
                    let cold = restore_proof(7, 8, marker, cut, opening);
                    let same = restore_proof(7, 7, marker, cut, opening);
                    assert_eq!(cold, if marker.is_some() && cut.is_some() && opening.is_some() { Cold(1, 2, 3) } else { Invalid });
                    assert_eq!(same, if marker.is_none() && cut.is_none() && opening.is_none() { Unchanged } else { Invalid });
                }
            }
        }
        assert_eq!(restore_proof(8, 7, Some(1), Some(2), Some(3)), Invalid);
    }
}
