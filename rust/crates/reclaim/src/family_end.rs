//! The permission to destroy the lineage key of a fork family.
//!
//! A wrong value makes every database of the family unreadable for good, and a destroyed key is never adopted again. So it
//! is neither `Clone` nor `Copy`, and `rtdb_lineage::lineage_secrets::KeyHomeLineageSecrets::destroy_last_member` takes it
//! by value.
//!
//! A family that was imported from a lost region can grow for as long as an image of it can be imported. An import writes
//! its birth, reads the keepers' clock and goes on only while the images have certainly not ended. The disposal lists the
//! family only after a reading by which they certainly have. The two take opposite bounds of the clock, so an import that
//! went on is on that list. `verification/verus/family_end` mounts this file.
#![allow(unexpected_cfgs)]

use rtdb_blob::{Observed, ReadSince};
use rtdb_value::{coord::DatabaseId, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long databases of one family can still be imported from a lost region: until its last image there ends.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct ImportWindow { images_end: Timestamp }

/// What the disposal of one database found out about its family.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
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
        /// Whether another member can still need the key, by a reading that began at `listed`.
        others: bool,
        listed: ReadSince,
    },
}

/// Why the lineage key stays.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum FamilyKept {
    /// A database of the family can still be imported.
    ImportsOpen,
    /// The members were read before the imports had ended.
    ListedEarly,
    /// Another member can need the key. Its own disposal comes back to this question.
    Members,
}

/// Authority to destroy the lineage key of one family, after its last member here ended.
///
/// ```compile_fail,E0451
/// use rtdb_value::coord::DatabaseId;
/// let condemned = rtdb_reclaim::CondemnedFamily { founder: DatabaseId([1; 16]), last: DatabaseId([1; 16]) };
/// ```
///
/// ```compile_fail,E0382
/// fn twice(condemned: rtdb_reclaim::CondemnedFamily) -> (rtdb_reclaim::CondemnedFamily, rtdb_reclaim::CondemnedFamily) {
///     (condemned, condemned)
/// }
/// ```
#[must_use]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub struct CondemnedFamily { founder: DatabaseId, last: DatabaseId }

#[cfg(verus_keep_ghost)]
verus! {
    impl ImportWindow {
        pub closed spec fn end(self) -> int { self.images_end.0 as int }
    }

    impl CondemnedFamily {
        pub closed spec fn of_founder(&self) -> DatabaseId { self.founder }
        pub closed spec fn of_last(&self) -> DatabaseId { self.last }
    }

    /// What keeps the key, in the order in which it is asked.
    pub open spec fn family_kept(evidence: FamilyEvidence) -> Option<FamilyKept> {
        match evidence {
            FamilyEvidence::FoundedHere => None,
            FamilyEvidence::Imported { founder, window, lower, upper, judged, others, listed } =>
                if window.end() > lower.0 { Some(FamilyKept::ImportsOpen) }
                else if listed.place() <= judged.place() { Some(FamilyKept::ListedEarly) }
                else if others { Some(FamilyKept::Members) }
                else { None },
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
            FamilyEvidence::Imported { founder, window, lower, upper, judged, others, listed } => {
                if !window.has_ended(lower, upper) { return Err(FamilyKept::ImportsOpen); }
                if !listed.follows(judged) { return Err(FamilyKept::ListedEarly); }
                if others { return Err(FamilyKept::Members); }
                Ok(Self { founder, last })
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
        let decide = |now, others, listed| CondemnedFamily::decide(LAST, FamilyEvidence::Imported {
            founder: FOUNDER, window: ImportWindow::until(Timestamp(100)), lower: Timestamp(now), upper: Timestamp(now),
            judged, others, listed,
        });
        assert_eq!(decide(99, false, late), Err(FamilyKept::ImportsOpen));
        assert_eq!(decide(100, false, early), Err(FamilyKept::ListedEarly));
        assert_eq!(decide(100, true, late), Err(FamilyKept::Members));
        let condemned = decide(100, false, late).unwrap();
        assert_eq!((condemned.founder(), condemned.last()), (FOUNDER, LAST));
        let own = CondemnedFamily::decide(LAST, FamilyEvidence::FoundedHere).unwrap();
        assert_eq!((own.founder(), own.last()), (LAST, LAST));
    }
}
