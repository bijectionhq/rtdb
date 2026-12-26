//! Which proofs of an unheld segment a pass reuses, when the archive may describe a segment, and what its answer gives.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a pass remembers of a segment.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: segment_archive
pub(super) enum Recall {
    Unknown,
    Proven,
    /// The remembered segment starts elsewhere.
    Contradicted,
}

/// What the keepers told of a segment.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: segment_archive
pub(super) enum Told {
    Described,
    Nothing,
    /// No keeper answered.
    Unreachable,
    /// The keepers store nothing of it that they can still read.
    Gone,
    Refused,
}

/// What the archive proves of a segment.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Archived<T> {
    Undropped(T),
    /// The segment's key is destroyed. Its genesis may still be known.
    Tombstoned(Option<T>),
    Unresolved,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.cacheDecision
pub(super) open spec fn recalled(held: Option<u64>, asked: u64) -> Recall {
    match held {
        None => Recall::Unknown,
        Some(start) => if start == asked { Recall::Proven } else { Recall::Contradicted },
    }
}

// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.mayConsult
pub(super) open spec fn silent(told: Told) -> bool {
    match told {
        Told::Described => false,
        Told::Nothing => true,
        Told::Unreachable => true,
        Told::Gone => true,
        Told::Refused => false,
    }
}

pub(super) open spec fn segment_in<T>(archived: Archived<T>) -> Option<T> {
    match archived {
        Archived::Undropped(segment) => Some(segment),
        Archived::Tombstoned(opened) => opened,
        Archived::Unresolved => None,
    }
}

// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.answer
pub(super) open spec fn answer<T, E>(archived: Option<T>, keepers: Result<Option<T>, E>) -> Result<Option<T>, E> {
    match archived { Some(named) => Ok(Some(named)), None => keepers }
}

}

/// The name of a proof in one pass. An end tells two extents of one segment apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (segment, end)))]
pub(super) fn proof_key(segment: u128, end: u64) -> (u128, u64) { (segment, end) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recalled(held, asked)))]
pub(super) fn recall(held: Option<u64>, asked: u64) -> Recall {
    match held {
        None => Recall::Unknown,
        Some(base) => if base == asked { Recall::Proven } else { Recall::Contradicted },
    }
}

/// Whether a proof is of the segment and of the base that were asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == asked))]
pub(super) fn is_asked(found: (u128, u64), asked: (u128, u64)) -> bool {
    found.0 == asked.0 && found.1 == asked.1
}

/// What an answer without a refusal tells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if described { Told::Described } else { Told::Nothing },
))]
pub(super) fn told(described: bool) -> Told {
    if described { Told::Described } else { Told::Nothing }
}

/// Whether the archive may describe a segment in place of the keepers. Any other refusal of theirs stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> silent(told)))]
pub(super) fn asks_archive(told: Told) -> bool {
    match told {
        Told::Nothing | Told::Unreachable | Told::Gone => true,
        Told::Described | Told::Refused => false,
    }
}

/// The segment that the archive names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == segment_in(archived)))]
pub(super) fn segment_of<T>(archived: Archived<T>) -> Option<T> {
    match archived {
        Archived::Undropped(segment) => Some(segment),
        Archived::Tombstoned(opened) => opened,
        Archived::Unresolved => None,
    }
}

/// The archived segment, or else what the keepers said, a refusal too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answer(archived, keepers)))]
pub(super) fn or_keepers<T, E>(archived: Option<T>, keepers: Result<Option<T>, E>) -> Result<Option<T>, E> {
    match archived {
        Some(segment) => Ok(Some(segment)),
        None => keepers,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_stands_where_the_archive_names_nothing() {
        assert_eq!(or_keepers(None::<u8>, Err("unreachable")), Err("unreachable"));
        assert_eq!(or_keepers(Some(4), Err("unreachable")), Ok(Some(4)));
        assert_eq!(or_keepers(segment_of(Archived::Tombstoned(None::<u8>)), Ok::<_, ()>(None)), Ok(None));
    }

    #[test]
    fn a_remembered_proof_of_another_base_contradicts() {
        assert!(matches!(recall(None, 3), Recall::Unknown));
        assert!(matches!(recall(Some(3), 3), Recall::Proven));
        assert!(matches!(recall(Some(4), 3), Recall::Contradicted));
    }

    #[test]
    fn no_keeper_description_or_refusal_is_overridden_by_an_empty_archive() {
        assert!(!asks_archive(told(true)));
        assert!(!asks_archive(Told::Refused));
        assert!(asks_archive(told(false)));
        assert!(asks_archive(Told::Unreachable));
        assert!(asks_archive(Told::Gone));
        assert_eq!(or_keepers(None, Ok::<_, ()>(Some(7))), Ok(Some(7)));
        assert_ne!(proof_key(1, 7), proof_key(1, 8));
        assert_ne!(proof_key(1, 7), proof_key(2, 7));
    }
}
