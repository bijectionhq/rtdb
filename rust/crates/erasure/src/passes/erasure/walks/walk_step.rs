//! Which roots a walk has to open, which erases a root owes, and which earlier walks a pass records again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A newly joined parent has no walk of its own to answer any debt.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(super) enum BirthEvidence {
    Unknown,
    Empty,
    Audited(bool),
    Descendant { at: u64, first_owed: Option<u64> },
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.ForkScope.JoinsClean
pub(super) open spec fn joins_clean_spec(evidence: BirthEvidence) -> bool {
    match evidence {
        BirthEvidence::Unknown => false,
        BirthEvidence::Empty => true,
        BirthEvidence::Audited(proven) => proven,
        BirthEvidence::Descendant { at, first_owed } => match first_owed {
            None => true,
            Some(first) => at < first,
        },
    }
}

/// The masks reached the erase at `position`. Without a mask they reached none.
// lean-link: erase_review
pub open spec fn masks(masked: Option<u64>, position: u64) -> bool {
    masked matches Some(through) && position <= through
}

/// The one root that the walk opened first: a position alone does not name it.
// lean-link: erase_review
pub open spec fn is_opened(at: u64, opened: u64, same_digest: bool) -> bool {
    at == opened && same_digest
}

// lean-link: erase_review = RTDB.Erase.ForkScope.debt
pub(super) open spec fn debt_spec<T, R, E>(position: u64, root: T, receipt: Result<Option<R>, E>) -> Result<Option<(u64, T)>, E> {
    match receipt {
        Err(reason) => Err(reason),
        Ok(read) => match read { Some(_) => Ok(None), None => Ok(Some((position, root))) },
    }
}

}

/// A fork inherits a clean birth only up to the first debt of its own parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joins_clean_spec(evidence),
))]
pub(super) fn joins_clean(evidence: BirthEvidence) -> bool {
    match evidence {
        BirthEvidence::Unknown => false,
        BirthEvidence::Empty => true,
        BirthEvidence::Audited(clean) => clean,
        BirthEvidence::Descendant { at, first_owed: Some(owed) } => owed > at,
        BirthEvidence::Descendant { first_owed: None, .. } => true,
    }
}

/// An unmasked root owes this erase unless the archive has a published receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == debt_spec(position, root, receipt),
))]
pub(super) fn debt<T, R, E>(position: u64, root: T, receipt: Result<Option<R>, E>) -> Result<Option<(u64, T)>, E> {
    match receipt {
        Ok(None) => Ok(Some((position, root))),
        Ok(Some(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether the masks that a root was written under hold the erase at `position`, so that the root owes it nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == masks(masked, position),
))]
// lean-link: erase_review = RTDB.Erase.ForkScope.Masked
pub(super) fn is_masked(masked: Option<u64>, position: u64) -> bool {
    match masked {
        Some(through) => position <= through,
        None => false,
    }
}

/// Whether a walk opens a listed root. The root that it opened first is judged already, and one that is not readable
/// proves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (readable && !is_opened(at, opened, same_digest)),
))]
// lean-link: erase_review = RTDB.Erase.ForkScope.Reopen
pub(super) fn opens_listed(at: u64, opened: u64, same_digest: bool, readable: bool) -> bool {
    readable && !(at == opened && same_digest)
}

/// Whether a stored root that owes `owed` erases is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owed == 0),
))]
// lean-link: erase_review = RTDB.Erase.ForkScope.Settled
pub(super) fn is_settled(owed: usize) -> bool {
    owed == 0
}

/// The same earlier walk must know all the judged roots and answer all the passes of this audit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (knew_roots && answered),
))]
// lean-link: erase_review = RTDB.Erase.Review.CoversAudit
pub(super) fn covers_audit(knew_roots: bool, answered: bool) -> bool {
    knew_roots && answered
}

/// Whether a pass records an earlier walk again under what its audit answers. It does not where it walked the database
/// itself, nor where the walk came after all of that already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!reached && !answered),
))]
// lean-link: erase_review = RTDB.Erase.Review.RepeatWalk
pub(super) fn stands_again(reached: bool, answered: bool) -> bool {
    !reached && !answered
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unmasked_root_needs_the_receipt_at_this_erase() {
        let root = (11, [7u8; 32]);
        assert!(is_masked(Some(9), 9));
        assert!(!is_masked(Some(9), 10));
        assert!(!is_masked(None, 0));
        assert_eq!(debt::<_, u8, u8>(10, root, Ok(None)), Ok(Some((10, root))));
        assert_eq!(debt::<_, _, u8>(10, root, Ok(Some(8))), Ok(None));
        assert_eq!(debt::<_, u8, _>(10, root, Err(4)), Err(4));
        assert!(opens_listed(11, 11, false, is_settled(0)));
        assert!(!opens_listed(11, 11, true, true));
        assert!(!opens_listed(11, 11, false, is_settled(1)));
    }

    #[test]
    fn incomplete_walks_cannot_supply_each_others_evidence() {
        let earlier = [(true, false), (false, true)];
        assert!(!earlier.into_iter().any(|(roots, passes)| covers_audit(roots, passes)));
        assert!(covers_audit(true, true));
        assert!(!stands_again(true, false));
        assert!(stands_again(false, false));
        assert!(!stands_again(false, true));
    }
}
