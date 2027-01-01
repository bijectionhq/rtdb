//! The decision that every database of an erase's family window is discharged.
//!
//! [`super::settle`] reads each database's evidence from the progress records and this decides over the four facts that
//! matter. A receipt says an erase is finished for good, so the contract is about what it may never accept: a database
//! with neither a completed claim nor a settled disposal, or a retired one without the disposal.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the attributed records say of one database of the window.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: erase_review
pub(super) struct Member {
    /// A claim found it with no live root, so no rewrite can discharge it.
    pub(super) retired: bool,
    /// A pass that recorded its work named it and found its staging free of the erase's units.
    pub(super) claimed: bool,
    /// Its settled disposal is recorded.
    pub(super) disposed: bool,
    /// A claim found its staging holding the erase's units.
    pub(super) staged: bool,
}

/// The evidence that discharges a database.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Way { Claimed, Disposed }

/// What a database still owes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Debt { Disposal, StagingHeld, Rewrite }

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: erase_review = RTDB.Erase.Review.Attributed
    pub(super) open spec fn attributed_spec(erase: u64, source: u64, named: bool, covers: bool) -> bool {
        source == erase || (erase < source && named && covers)
    }

    // lean-link: erase_review = RTDB.Erase.Review.ClaimReady
    pub(super) open spec fn claim_ready_spec(loss: Option<bool>, staged: bool) -> bool {
        match loss {
            Some(incomplete) => !incomplete && !staged,
            None => false,
        }
    }

    pub(super) open spec fn discharges(member: Member, way: Way) -> bool {
        match way {
            Way::Claimed => member.claimed && !member.retired,
            Way::Disposed => member.disposed,
        }
    }

    /// The reason an undischarged member holds up its window.
    pub(super) open spec fn debt_of(member: Member) -> Debt {
        if member.retired { Debt::Disposal }
        else if member.staged { Debt::StagingHeld }
        else { Debt::Rewrite }
    }

    // lean-link: erase_review = RTDB.Erase.Review.Entry.Discharged
    pub(super) open spec fn dischargeable(member: Member) -> bool {
        member.disposed || (member.claimed && !member.retired)
    }
}

/// The erase can rely on another position only for a later rewrite of all its units.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == attributed_spec(erase, source, named, covers),
))]
pub(super) fn attributed(erase: u64, source: u64, named: bool, covers: bool) -> bool {
    source == erase || (source > erase && named && covers)
}

/// Only a recorded, lossless sweep with clear staging can support either kind of claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> claim_ready_spec(loss, staged),
))]
pub(super) fn claim_ready(loss: Option<bool>, staged: bool) -> bool {
    match loss {
        Some(lost) => !lost && !staged,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) == dischargeable(member),
        out matches Ok(way) ==> discharges(member, way),
        out matches Err(debt) ==> debt == debt_of(member),
))]
fn judge(member: Member) -> Result<Way, Debt> {
    if !member.retired && member.claimed {
        Ok(Way::Claimed)
    } else if member.disposed {
        Ok(Way::Disposed)
    } else if member.retired {
        Err(Debt::Disposal)
    } else if member.staged {
        Err(Debt::StagingHeld)
    } else {
        Err(Debt::Rewrite)
    }
}

/// How each of `members` is discharged, in their order, or the index of one that is not and what it owes. Held staging
/// is reported before an owed rewrite, since only it is refused under its own code.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(ways) ==> ways@.len() == members@.len()
            && forall|i: int| 0 <= i < members@.len() ==> discharges(members@[i], #[trigger] ways@[i]),
        out matches Err(owed) ==> owed.0 < members@.len() && !dischargeable(members@[owed.0 as int])
            && owed.1 == debt_of(members@[owed.0 as int]),
))]
pub(super) fn discharge(members: &[Member]) -> Result<Vec<Way>, (usize, Debt)> {
    let mut ways: Vec<Way> = Vec::new();
    let mut rewrite: Option<usize> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= members@.len(),
            rewrite.is_none() ==> ways@.len() == i
                && forall|j: int| 0 <= j < i ==> discharges(members@[j], #[trigger] ways@[j]),
            rewrite matches Some(at) ==> at < i && !dischargeable(members@[at as int])
                && debt_of(members@[at as int]) == Debt::Rewrite,
        decreases members@.len() - i,
    ))]
    while i < members.len() {
        match judge(members[i]) {
            Ok(way) => ways.push(way),
            Err(Debt::Rewrite) => if rewrite.is_none() { rewrite = Some(i); },
            Err(debt) => return Err((i, debt)),
        }
        i += 1;
    }
    match rewrite {
        Some(at) => Err((at, Debt::Rewrite)),
        None => Ok(ways),
    }
}

/// Whether the keys punctured at each erase position are shredded in both regions, or the first position whose keys
/// are not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok ==> forall|i: int| 0 <= i < positions@.len() ==> (#[trigger] positions@[i]).1,
        out matches Err(position) ==> exists|i: int| 0 <= i < positions@.len()
            && (#[trigger] positions@[i]) == (position, false)
            && (forall|j: int| 0 <= j < i ==> (#[trigger] positions@[j]).1),
))]
pub(super) fn shredded(positions: &[(u64, bool)]) -> Result<(), u64> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= positions@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] positions@[j]).1,
        decreases positions@.len() - i,
    ))]
    while i < positions.len() {
        let (position, settled) = positions[i];
        if !settled { return Err(position); }
        i += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NONE: Member = Member { retired: false, claimed: false, disposed: false, staged: false };

    #[test]
    fn only_a_later_covering_position_can_lend_a_claim() {
        for named in [false, true] {
            for covers in [false, true] {
                assert!(attributed(0, 0, named, covers));
                assert!(!attributed(u64::MAX, 0, named, covers));
                assert_eq!(attributed(0, u64::MAX, named, covers), named && covers);
            }
        }
    }

    #[test]
    fn a_claim_never_discharges_a_retired_database() {
        assert_eq!(judge(Member { retired: true, claimed: true, ..NONE }), Err(Debt::Disposal));
        assert_eq!(judge(Member { retired: true, claimed: true, disposed: true, ..NONE }), Ok(Way::Disposed));
        assert_eq!(judge(Member { claimed: true, staged: true, ..NONE }), Ok(Way::Claimed), "a later pass found the staging clean");
    }

    #[test]
    fn one_undischarged_database_withholds_every_other() {
        let claimed = Member { claimed: true, ..NONE };
        assert_eq!(discharge(&[NONE, Member { retired: true, staged: true, ..NONE }]), Err((1, Debt::Disposal)));
        assert_eq!(discharge(&[claimed, NONE, claimed]), Err((1, Debt::Rewrite)));
        assert_eq!(discharge(&[NONE, Member { staged: true, ..NONE }]), Err((1, Debt::StagingHeld)));
        assert_eq!(discharge(&[claimed, Member { disposed: true, ..NONE }]), Ok(vec![Way::Claimed, Way::Disposed]));
        assert_eq!(shredded(&[(10, true), (12, false)]), Err(12));
        assert_eq!(shredded(&[(10, true), (12, false), (2, false)]), Err(12));
        assert_eq!(shredded(&[(0, true), (u64::MAX, true)]), Ok(()));
    }
}

/// Only a member named by this particular completed pass can use its work.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named && claim_ready_spec(loss, staged),
))]
pub(super) fn member_claim(named: bool, loss: Option<bool>, staged: bool) -> bool {
    named && claim_ready(loss, staged)
}
