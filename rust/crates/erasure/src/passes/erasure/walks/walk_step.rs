//! Which roots a walk has to open, which erases a root owes, and which earlier walks a pass records again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The masks reached the erase at `position`. Without a mask they reached none.
pub open spec fn masks(masked: Option<u64>, position: u64) -> bool {
    masked matches Some(through) && position <= through
}

/// The one root that the walk opened first: a position alone does not name it.
pub open spec fn is_opened(at: u64, opened: u64, same_digest: bool) -> bool {
    at == opened && same_digest
}

}

/// Whether the masks that a root was written under hold the erase at `position`, so that the root owes it nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == masks(masked, position),
))]
pub(super) fn is_masked(masked: Option<u64>, position: u64) -> bool {
    match masked {
        Some(through) => position <= through,
        None => false,
    }
}

/// Whether a walk opens a listed root. The root that it opened first is judged already, and one that is not readable
/// proves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (readable && !is_opened(at, opened, same_digest)),
))]
pub(super) fn opens_listed(at: u64, opened: u64, same_digest: bool, readable: bool) -> bool {
    readable && !(at == opened && same_digest)
}

/// Whether a stored root that owes `owed` erases is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owed == 0,
))]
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
    ensures out <==> (!reached && !answered),
))]
// lean-link: erase_review = RTDB.Erase.Review.RepeatWalk
pub(super) fn stands_again(reached: bool, answered: bool) -> bool {
    !reached && !answered
}

#[cfg(test)]
mod tests {
    use super::*;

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
