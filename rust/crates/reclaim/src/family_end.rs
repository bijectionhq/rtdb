//! The permission to destroy the lineage key of a fork family.
//!
//! A wrong value makes every database of the family unreadable for good, and a destroyed key is never adopted again. So it
//! is neither `Clone` nor `Copy`, and `rtdb_keys::family_secrets::KeyHomeLineageSecrets::destroy` takes it
//! by value.
//!
//! A family that was imported from a lost region can grow for as long as an image of it can be imported. An import writes
//! its birth, reads the keepers' clock and goes on only while the images have certainly not ended. The disposal lists the
//! family only after a reading by which they certainly have. The two take opposite bounds of the clock, so an import that
//! went on is on that list. `verification/verus/family_end` mounts this file.
#![allow(unexpected_cfgs)]

use rtdb_blob::{Observed, ReadSince};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long databases of one family can still be imported from a lost region: until its last image there ends.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ImportWindow { images_end: Timestamp }

/// What the disposal of one database found out about its family.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FamilyEvidence {
    /// The database founded the family here and its own id is spent, so nothing can join the family.
    FoundedHere,
    Imported {
        founder: DatabaseId,
        window: ImportWindow,
        /// The bounds of a keeper round, and the place at which it had answered.
        lower: Timestamp,
        upper: Timestamp,
        judged: Observed,
        /// Whether another member can still need the key.
        others: OtherMember,
    },
}

/// What the records of one listed member of a family say. An import writes its birth record before its root, and its end spends the
/// id before it takes either of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct MemberSeen {
    /// The id has ended for good.
    pub spent: bool,
    /// The birth record stands.
    pub recorded: bool,
    /// A root object is stored, which says that the member was born, also where the birth record was lost.
    pub rooted: bool,
    /// Its lineage register says something. A member that is not born yet has none.
    pub begun: bool,
}

/// Whether a family has another member that can still need its key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OtherMember {
    Stands,
    /// The list changed while it was read, or a member began here and its other records are gone. A record that is absent isn't one
    /// that nobody needs.
    NotKnown,
    Nobody(NobodyElse),
}

/// No other member of the family can need its key. Only [`OtherMember::judge`] makes this value, and it says from when the list is.
///
/// ```compile_fail,E0451
/// fn made_up(listed: rtdb_blob::ReadSince) -> rtdb_reclaim::NobodyElse { rtdb_reclaim::NobodyElse { listed } }
/// ```
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct NobodyElse { listed: ReadSince }

/// Why the lineage key stays.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FamilyKept {
    /// A database of the family can still be imported.
    ImportsOpen,
    /// The members were read before the imports had ended.
    ListedEarly,
    /// Another member can need the key. Its own disposal comes back to this question.
    Members,
    /// Nobody can tell yet whether another member needs the key.
    NotKnown,
}

/// Authority to destroy the lineage key of one family, after its last member here ended.
///
/// ```compile_fail,E0451
/// use rtdb_storage_encoding::coord::DatabaseId;
/// let condemned = rtdb_reclaim::CondemnedFamily { founder: DatabaseId([1; 16]), last: DatabaseId([1; 16]) };
/// ```
///
/// ```compile_fail,E0382
/// fn twice(condemned: rtdb_reclaim::CondemnedFamily) -> (rtdb_reclaim::CondemnedFamily, rtdb_reclaim::CondemnedFamily) {
///     (condemned, condemned)
/// }
/// ```
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CondemnedFamily { founder: DatabaseId, last: DatabaseId }

#[cfg(verus_keep_ghost)]
verus! {
    impl ImportWindow {
        pub closed spec fn end(self) -> int { self.images_end.0 as int }
    }

    impl NobodyElse {
        /// The place at which the list began.
        pub closed spec fn place(self) -> u64 { self.listed.place() }
    }

    /// The member was born here and has not ended.
    pub open spec fn needs_key(member: MemberSeen) -> bool { !member.spent && (member.recorded || member.rooted) }

    /// The member began here, and nothing says whether it was born.
    pub open spec fn unjudged(member: MemberSeen) -> bool { !member.spent && !member.recorded && !member.rooted && member.begun }

    impl CondemnedFamily {
        pub closed spec fn of_founder(&self) -> DatabaseId { self.founder }
        pub closed spec fn of_last(&self) -> DatabaseId { self.last }
    }

    /// What keeps the key, in the order in which it is asked.
    pub open spec fn family_kept(evidence: FamilyEvidence) -> Option<FamilyKept> {
        match evidence {
            FamilyEvidence::FoundedHere => None,
            FamilyEvidence::Imported { founder, window, lower, upper, judged, others } =>
                if window.end() > lower.0 { Some(FamilyKept::ImportsOpen) }
                else {
                    match others {
                        OtherMember::Stands => Some(FamilyKept::Members),
                        OtherMember::NotKnown => Some(FamilyKept::NotKnown),
                        OtherMember::Nobody(list) => if list.place() <= judged.place() { Some(FamilyKept::ListedEarly) } else { None },
                    }
                },
        }
    }

    pub open spec fn founder_of(last: DatabaseId, evidence: FamilyEvidence) -> DatabaseId {
        match evidence {
            FamilyEvidence::FoundedHere => last,
            FamilyEvidence::Imported { founder, .. } => founder,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ImportWindow {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.end() == images_end.0))]
    pub fn until(images_end: Timestamp) -> Self { Self { images_end } }

    /// Whether an import can go on by a keeper round begun at `asked`. Its birth record had answered at `recorded`, and a round
    /// that did not begin after that admits nothing. It can go on only while the images had certainly not ended when the
    /// round began: `upper` bounds that moment from above.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (asked.place() > recorded.place() && upper.0 < self.end()),
    ))]
    pub fn admits(self, recorded: Observed, asked: ReadSince, lower: Timestamp, upper: Timestamp) -> bool {
        let _ = lower;
        asked.follows(recorded) && upper.0 < self.images_end.0
    }

    /// Whether the images had certainly ended when a keeper round answered: `lower` bounds that moment from below. From then
    /// on no import is admitted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.end() <= lower.0)))]
    pub fn has_ended(self, lower: Timestamp, upper: Timestamp) -> bool {
        let _ = upper;
        self.images_end.0 <= lower.0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OtherMember {
    /// Judges the `members` that a reading begun at `listed` found, without the one that ends. `whole` says that the list did not
    /// change until each of them was read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Stands ==> exists|i: int| 0 <= i < members@.len() && needs_key(#[trigger] members@[i]),
        out is NotKnown ==> !whole || exists|i: int| 0 <= i < members@.len() && unjudged(#[trigger] members@[i]),
        out matches OtherMember::Nobody(list) ==> whole && list.place() == listed.place()
            && forall|i: int| 0 <= i < members@.len() ==> !needs_key(#[trigger] members@[i]) && !unjudged(members@[i]),
    ))]
    #[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
    pub fn judge(members: &[MemberSeen], whole: bool, listed: ReadSince) -> Self {
        let mut known = whole;
        let mut next: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= members@.len(), known ==> whole,
                forall|i: int| 0 <= i < next ==> !needs_key(#[trigger] members@[i]),
                known ==> forall|i: int| 0 <= i < next ==> !unjudged(#[trigger] members@[i]),
                !known ==> !whole || exists|i: int| 0 <= i < next && unjudged(#[trigger] members@[i]),
            decreases members@.len() - next,
        ))]
        while next < members.len() {
            let member = members[next];
            if !member.spent {
                if member.recorded || member.rooted { return Self::Stands; }
                if member.begun { known = false; }
            }
            next += 1;
        }
        if known { Self::Nobody(NobodyElse { listed }) } else { Self::NotKnown }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CondemnedFamily {
    /// The one constructor. That the evidence was read of the family of `last`, and that `last` spent its id before, is for
    /// the disposal that calls it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (family_kept(evidence) is None),
        out matches Ok(condemned) ==> condemned.of_last() == last && condemned.of_founder() == founder_of(last, evidence),
        out matches Err(kept) ==> family_kept(evidence) == Some(kept),
    ))]
    pub fn decide(last: DatabaseId, evidence: FamilyEvidence) -> Result<Self, FamilyKept> {
        match evidence {
            FamilyEvidence::FoundedHere => Ok(Self { founder: last, last }),
            FamilyEvidence::Imported { founder, window, lower, upper, judged, others } => {
                if !window.has_ended(lower, upper) { return Err(FamilyKept::ImportsOpen); }
                match others {
                    OtherMember::Stands => Err(FamilyKept::Members),
                    OtherMember::NotKnown => Err(FamilyKept::NotKnown),
                    OtherMember::Nobody(list) if !list.listed.follows(judged) => Err(FamilyKept::ListedEarly),
                    OtherMember::Nobody(_) => Ok(Self { founder, last }),
                }
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of_founder()))]
    pub fn founder(&self) -> DatabaseId { self.founder }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of_last()))]
    pub fn last(&self) -> DatabaseId { self.last }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::dated;

    const LAST: DatabaseId = DatabaseId([1; 16]);
    const FOUNDER: DatabaseId = DatabaseId([2; 16]);

    #[test]
    fn an_import_goes_on_only_before_the_end_and_the_key_goes_only_after_it() {
        let window = ImportWindow::until(Timestamp(100));
        let recorded = Observed::now();
        let asked = dated(()).since();
        let admits = |lower, upper| window.admits(recorded, asked, Timestamp(lower), Timestamp(upper));
        // The round straddles the end: neither side may act.
        assert!(!admits(90, 110) && !window.has_ended(Timestamp(90), Timestamp(110)));
        assert!(admits(80, 99) && !admits(80, 100));
        assert!(window.has_ended(Timestamp(100), Timestamp(120)) && !window.has_ended(Timestamp(99), Timestamp(120)));
    }

    #[test]
    fn a_round_begun_before_the_birth_was_recorded_admits_no_import() {
        let early = dated(()).since();
        let recorded = Observed::now();
        let late = dated(()).since();
        let admits = |asked| ImportWindow::until(Timestamp(100)).admits(recorded, asked, Timestamp(10), Timestamp(20));
        assert!(!admits(early) && admits(late));
    }

    #[test]
    fn the_key_goes_only_by_a_list_read_after_the_imports_ended() {
        let early = dated(()).since();
        let judged = Observed::now();
        let late = dated(()).since();
        let decide = |now, others| CondemnedFamily::decide(LAST, FamilyEvidence::Imported {
            founder: FOUNDER, window: ImportWindow::until(Timestamp(100)), lower: Timestamp(now), upper: Timestamp(now),
            judged, others,
        });
        let nobody = |listed| OtherMember::judge(&[], true, listed);
        assert_eq!(decide(99, nobody(late)), Err(FamilyKept::ImportsOpen));
        assert_eq!(decide(100, nobody(early)), Err(FamilyKept::ListedEarly));
        assert_eq!(decide(100, OtherMember::Stands), Err(FamilyKept::Members));
        assert_eq!(decide(100, OtherMember::NotKnown), Err(FamilyKept::NotKnown));
        let condemned = decide(100, nobody(late)).unwrap();
        assert_eq!((condemned.founder(), condemned.last()), (FOUNDER, LAST));
        let own = CondemnedFamily::decide(LAST, FamilyEvidence::FoundedHere).unwrap();
        assert_eq!((own.founder(), own.last()), (LAST, LAST));
    }
    /// Two databases were imported from a lost region. The birth record of the second is lost and it lives on. The first is dropped,
    /// spends its id and asks.
    #[test]
    fn a_member_that_lost_its_birth_record_stands_and_one_that_cannot_be_judged_is_not_nobody() {
        let listed = dated(()).since();
        let judge = |member, whole| OtherMember::judge(&[member], whole, listed);
        let lives = MemberSeen { spent: false, recorded: true, rooted: true, begun: true };
        assert_eq!(judge(lives, true), OtherMember::Stands);
        assert_eq!(judge(MemberSeen { recorded: false, ..lives }, true), OtherMember::Stands);
        let unjudged = MemberSeen { recorded: false, rooted: false, ..lives };
        assert_eq!(judge(unjudged, true), OtherMember::NotKnown);
        assert_eq!(OtherMember::judge(&[unjudged, lives], true, listed), OtherMember::Stands);
        for gone in [MemberSeen { spent: true, ..lives }, MemberSeen { begun: false, ..unjudged }] {
            assert!(matches!(judge(gone, true), OtherMember::Nobody(_)));
            assert_eq!(judge(gone, false), OtherMember::NotKnown, "the list changed");
        }
    }
}
