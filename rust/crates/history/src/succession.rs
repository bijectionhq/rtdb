//! What becomes of each thing that a database owes when history goes on from a cut: in a fork, in the successor of a loss, in
//! the replacement of a lost region, or in the same database after a restore.
//!
//! [`inherit`] answers for every kind of debt, and the caller only carries the answer out. A new kind of debt has to answer
//! for every succession before anything compiles. The registers of a head are not listed here: `IndexHead` matches each of
//! its fields itself. Neither is a timer that asks about one step of a birth, a move or a disposal, which nobody inherits.
//! Verus area `succession`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How history goes on from the cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Succession {
    /// A fork beside its parent, which lives on.
    Branch,
    /// A fork that takes its parent's place. The parent lives until its terminal seal.
    Continue,
    /// The successor of a database declared lost in its own Cell.
    Loss,
    /// The replacement, in another Cell, of a database whose region was lost.
    Region,
    /// The same database, restored in place.
    Restore,
}

/// What a database can owe to somebody at the cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Owed {
    /// Row deadlines, armed or fired, and the wakes of ordinary wakeups, which stand in the same slots.
    RowDeadlines,
    /// The wakes and cursors of keyed wakeup lanes. A lane that lost changes says so in its own page.
    KeyedWakes,
    /// Pending wakes of a lane layout that has been replaced, which are to be converted.
    WakeConversions,
    /// The removal of rows whose expiry time passes.
    RowExpiry,
    /// The end of each index that is prepared under a lease.
    IndexStages,
    /// The erases of the family, which mask what the cut still holds.
    FamilyErases,
    /// The receipt of an erase that is not confirmed yet.
    EraseReceipts,
    /// The rewrite of a file that an ancestor's erase condemned and this database reads.
    CondemnedRewrites,
    /// The retirement of a router model that an erased row trained.
    RouterRetirements,
    /// Copies under a retention hold whose erase is not closed.
    HeldCopies,
    /// The bounds that a retention authority put on the commits above the cut.
    LogHolds,
    /// A place in the family's one hold-fence slot.
    FamilySlot,
    HistoryPins,
    ScopedHolds,
    /// The parent's root that a living fork is born on.
    ForkPins,
    OwnerCounters,
    /// The recorded answer to a retry key.
    RecordedAnswers,
    Reservations,
    StagedPublications,
    /// Revocations and the floors of the write fences.
    FenceFloors,
    /// The reclamation of receipts whose retry horizon passed.
    ReceiptReclamation,
    /// The collection of retired files.
    Collection,
}

/// From where a debt is taken over.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Form {
    /// As it stood at the cut. What came after the cut is gone.
    AtCut,
    /// As it stands at the head, also where it came after the cut.
    AtHead,
    /// Made anew from the rows and files of the one that takes over.
    Anew,
}

/// Who asks for a debt that was taken over.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Timer {
    /// One timer for each armed slot, and an entry for each fired one.
    Deadlines,
    Conversions,
    /// A timer for the first row that expires. The writer that it wakes names the next one.
    FirstExpiry,
    /// One timer for each prepared index.
    IndexStages,
    /// The general due report of the birth or of the first writer.
    Report,
    /// The follow-up timer of the predecessor, which passes to its successor.
    FollowUp,
    /// The timer that the same database already has.
    Stands,
    /// No time ends the debt: a write, a read or another database's pass does.
    Unneeded,
}

/// The refusal that tells the one who asked.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Told {
    /// `RetryHistoryLost`.
    RetryHistoryLost,
    /// `ReservationSucceeded`.
    ReservationSucceeded,
    /// `ReservationRestored`.
    ReservationRestored,
    /// The restore records the release of every part that it undoes.
    PublicationReleased,
}

/// Why nobody has to take a debt over.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reason {
    /// The parent lives and pays it.
    ParentPays,
    /// The lineage link of each child keeps it, whether or not the parent lives.
    LinkKeeps,
    /// A claim ends with the database it was made on. Its holder has to claim again.
    ClaimEnds,
    /// The erase masks what it was about.
    Masked,
    /// The custodian decides before the log of a lost region is destroyed.
    Custodian,
    /// The collection pass over the lost database frees it.
    Freed,
    /// It cannot stand in this succession.
    NoneStands,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fate {
    TakenOver { form: Form, timer: Timer },
    Lost(Told),
    Ended(Reason),
    /// The succession does not complete while the debt stands.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `timer` pays `owed`. A debt that waits for no time names none.
pub open spec fn pays(timer: Timer, owed: Owed) -> bool {
    match owed {
        Owed::RowDeadlines | Owed::KeyedWakes => timer is Deadlines,
        Owed::WakeConversions => timer is Conversions,
        Owed::RowExpiry => timer is FirstExpiry,
        Owed::IndexStages => timer is IndexStages,
        Owed::CondemnedRewrites => timer is FollowUp || timer is Stands,
        Owed::HeldCopies | Owed::HistoryPins | Owed::ReceiptReclamation | Owed::Collection => timer is Report || timer is Stands,
        _ => timer is Unneeded || timer is Stands,
    }
}

/// It stands in the rows and definitions that everyone holds who goes on from the cut.
pub open spec fn stands_in_rows(owed: Owed) -> bool { owed is RowExpiry || owed is IndexStages }

/// It leads to work outside the database, so only one database at a time may own it.
pub open spec fn leads_outside(owed: Owed) -> bool {
    owed is RowDeadlines || owed is KeyedWakes || owed is WakeConversions || owed is OwnerCounters
}

/// No restore and no birth may take it back.
pub open spec fn is_final(owed: Owed) -> bool { owed is FamilyErases || owed is FenceFloors || owed is HeldCopies }

/// Somebody holds its name and asks for it again.
pub open spec fn asked_by_name(owed: Owed) -> bool {
    owed is EraseReceipts || owed is RecordedAnswers || owed is Reservations || owed is StagedPublications
}

pub open spec fn parent_lives(succession: Succession) -> bool { succession is Branch || succession is Continue }

}

/// What becomes of `owed`.
#[cfg_attr(verus_keep_ghost, verus_spec(fate => ensures
    // Whatever is taken over has the timer that pays it, and only the same database can rely on one that it already has.
    fate matches Fate::TakenOver { timer, .. } ==> pays(timer, owed) && (timer is Stands ==> succession is Restore),
    // Everyone who holds a row takes over what stands in it.
    stands_in_rows(owed) ==> fate is TakenOver,
    // A branch does nothing outside that its parent still does, and anyone else goes on with it or does not begin.
    leads_outside(owed) && succession is Branch ==> !(fate is TakenOver),
    leads_outside(owed) && !(succession is Branch) ==> fate is TakenOver || fate is Refused,
    // Only a parent that lives can be said to pay.
    fate matches Fate::Ended(reason) ==> (reason is ParentPays ==> parent_lives(succession)),
    // What is final holds as it stands at the head, whatever the cut.
    is_final(owed) ==> (fate matches Fate::TakenOver { form, .. } && form is AtHead),
    // Who asks by name gets the answer or a refusal that says why, unless the living parent answers.
    asked_by_name(owed) && !parent_lives(succession) ==> fate is TakenOver || fate is Lost,
    // Only the seal of a parent can wait for a debt.
    fate is Refused ==> succession is Continue && owed is OwnerCounters,
))]
pub fn inherit(succession: Succession, owed: Owed) -> Fate {
    use Fate::{Ended, Lost, Refused, TakenOver};
    use Reason::{ClaimEnds, Custodian, Freed, LinkKeeps, Masked, NoneStands, ParentPays};
    use Succession::{Branch, Continue, Loss, Region, Restore};

    match owed {
        Owed::RowDeadlines | Owed::KeyedWakes => match succession {
            Branch => Ended(ParentPays),
            Continue | Loss | Region | Restore => TakenOver { form: Form::AtCut, timer: Timer::Deadlines },
        },
        Owed::WakeConversions => match succession {
            Branch => Ended(ParentPays),
            Continue | Loss | Region | Restore => TakenOver { form: Form::AtCut, timer: Timer::Conversions },
        },
        Owed::RowExpiry => match succession {
            Branch | Continue | Loss | Region | Restore => TakenOver { form: Form::Anew, timer: Timer::FirstExpiry },
        },
        Owed::IndexStages => match succession {
            Branch | Continue | Loss | Region | Restore => TakenOver { form: Form::AtCut, timer: Timer::IndexStages },
        },
        // The issuer's own passes destroy the bytes, and the ledger tells each member of the family.
        Owed::FamilyErases => match succession {
            Branch | Continue | Loss | Region | Restore => TakenOver { form: Form::AtHead, timer: Timer::Unneeded },
        },
        Owed::EraseReceipts => match succession {
            Branch | Continue => Ended(ParentPays),
            // The passes over the lost parent make the receipt or record what has no proof, and the successor answers with it.
            Loss => TakenOver { form: Form::AtHead, timer: Timer::Unneeded },
            // The image names each erase without a receipt, and the statement about the lost region settles it.
            Region => TakenOver { form: Form::AtCut, timer: Timer::Unneeded },
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::CondemnedRewrites => match succession {
            // Each reader of a condemned file has a timer of its own.
            Branch | Continue => Ended(ParentPays),
            Loss => TakenOver { form: Form::AtHead, timer: Timer::FollowUp },
            // An import writes files of its own.
            Region => Ended(NoneStands),
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::RouterRetirements => match succession {
            Branch | Continue => Ended(ParentPays),
            Loss | Region => Ended(Masked),
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::HeldCopies => match succession {
            Branch | Continue | Loss | Region => TakenOver { form: Form::AtHead, timer: Timer::Report },
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::LogHolds => match succession {
            Branch | Continue | Restore => Ended(NoneStands),
            // The cut of the loss names the lost pins, and their authority hears of them from it.
            Loss => Ended(ClaimEnds),
            Region => Ended(Custodian),
        },
        Owed::FamilySlot => match succession {
            Branch | Continue => Ended(ParentPays),
            Loss => Ended(Freed),
            // The replacement's family starts with an empty slot in its own Cell.
            Region => Ended(NoneStands),
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::HistoryPins => match succession {
            Branch | Continue => Ended(ParentPays),
            Loss => Ended(ClaimEnds),
            Region => TakenOver { form: Form::AtCut, timer: Timer::Report },
            Restore => TakenOver { form: Form::AtCut, timer: Timer::Stands },
        },
        Owed::ScopedHolds => match succession {
            Branch | Continue => Ended(ParentPays),
            Loss | Region => Ended(ClaimEnds),
            Restore => TakenOver { form: Form::AtCut, timer: Timer::Stands },
        },
        Owed::ForkPins => match succession {
            Branch | Continue | Loss => Ended(LinkKeeps),
            Region => Ended(NoneStands),
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::OwnerCounters => match succession {
            Branch => Ended(ParentPays),
            // The parent delivers them until its terminal seal, which is refused while one is pending.
            Continue => Refused,
            Loss | Region | Restore => TakenOver { form: Form::AtCut, timer: Timer::Unneeded },
        },
        // A filtered fork takes none, because the rows that an answer tells of can be missing there.
        Owed::RecordedAnswers => match succession {
            Branch | Continue | Loss | Region => TakenOver { form: Form::AtCut, timer: Timer::Unneeded },
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Unneeded },
        },
        Owed::Reservations => match succession {
            Branch | Continue | Loss | Region => Lost(Told::ReservationSucceeded),
            Restore => Lost(Told::ReservationRestored),
        },
        Owed::StagedPublications => match succession {
            Branch | Continue => Ended(ParentPays),
            Loss | Region => Lost(Told::RetryHistoryLost),
            Restore => Lost(Told::PublicationReleased),
        },
        Owed::FenceFloors => match succession {
            Branch | Continue | Loss | Region | Restore => TakenOver { form: Form::AtHead, timer: Timer::Unneeded },
        },
        Owed::ReceiptReclamation => match succession {
            Branch | Continue | Loss | Region => TakenOver { form: Form::AtCut, timer: Timer::Report },
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
        Owed::Collection => match succession {
            Branch | Continue | Loss | Region => TakenOver { form: Form::Anew, timer: Timer::Report },
            Restore => TakenOver { form: Form::AtHead, timer: Timer::Stands },
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Succession {
    /// Whether `owed` passes to the one who goes on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        leads_outside(owed) && self is Branch ==> !out,
        leads_outside(owed) && !(self is Branch) && !(owed is OwnerCounters) ==> out,
    ))]
    pub fn takes_over(self, owed: Owed) -> bool {
        match inherit(self, owed) {
            Fate::TakenOver { .. } => true,
            Fate::Lost(_) | Fate::Ended(_) | Fate::Refused => false,
        }
    }

    /// A fork takes the parent's place or stands beside it, as its birth says.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if purpose == crate::lineage::ForkPurpose::Continue { Self::Continue } else { Self::Branch },
    ))]
    pub fn for_fork(purpose: crate::lineage::ForkPurpose) -> Self {
        match purpose {
            crate::lineage::ForkPurpose::Branch => Self::Branch,
            crate::lineage::ForkPurpose::Continue => Self::Continue,
        }
    }
}

#[cfg(all(verus_keep_ghost, feature = "verus"))]
verus! {

/// A fork takes the parent's place or stands beside it, as its birth says.
impl vstd::std_specs::convert::FromSpecImpl<crate::lineage::ForkPurpose> for Succession {
    open spec fn obeys_from_spec() -> bool { true }

    open spec fn from_spec(purpose: crate::lineage::ForkPurpose) -> Self {
        if purpose == crate::lineage::ForkPurpose::Continue { Self::Continue } else { Self::Branch }
    }
}

} // verus!

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl From<crate::lineage::ForkPurpose> for Succession {
    fn from(purpose: crate::lineage::ForkPurpose) -> Self {
        Self::for_fork(purpose)
    }
}

/// The timers that a succession has to arm. A caller names every field, so a new timer compiles nowhere before each caller
/// arms it or says who does.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Timers {
    pub deadlines: bool,
    pub conversions: bool,
    pub first_expiry: bool,
    pub index_stages: bool,
    pub report: bool,
    pub follow_up: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Timers {
    /// With the timer that `fate` asks for, if it asks for one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.deadlines == (self.deadlines || (fate matches Fate::TakenOver { timer, .. } && timer is Deadlines)),
        out.conversions == (self.conversions || (fate matches Fate::TakenOver { timer, .. } && timer is Conversions)),
        out.first_expiry == (self.first_expiry || (fate matches Fate::TakenOver { timer, .. } && timer is FirstExpiry)),
        out.index_stages == (self.index_stages || (fate matches Fate::TakenOver { timer, .. } && timer is IndexStages)),
        out.report == (self.report || (fate matches Fate::TakenOver { timer, .. } && timer is Report)),
        out.follow_up == (self.follow_up || (fate matches Fate::TakenOver { timer, .. } && timer is FollowUp)),
    ))]
    fn with(self, fate: Fate) -> Self {
        let Fate::TakenOver { form: _, timer } = fate else { return self; };
        match timer {
            Timer::Deadlines => Self { deadlines: true, ..self },
            Timer::Conversions => Self { conversions: true, ..self },
            Timer::FirstExpiry => Self { first_expiry: true, ..self },
            Timer::IndexStages => Self { index_stages: true, ..self },
            Timer::Report => Self { report: true, ..self },
            Timer::FollowUp => Self { follow_up: true, ..self },
            Timer::Stands | Timer::Unneeded => self,
        }
    }
}

/// The timers of every debt that `succession` takes over.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.first_expiry && out.index_stages,
    !(succession is Branch) ==> out.deadlines && out.conversions,
))]
pub fn timers(succession: Succession) -> Timers {
    let none = Timers {
        deadlines: false, conversions: false, first_expiry: false, index_stages: false, report: false, follow_up: false,
    };
    none
        .with(inherit(succession, Owed::RowDeadlines))
        .with(inherit(succession, Owed::KeyedWakes))
        .with(inherit(succession, Owed::WakeConversions))
        .with(inherit(succession, Owed::RowExpiry))
        .with(inherit(succession, Owed::IndexStages))
        .with(inherit(succession, Owed::FamilyErases))
        .with(inherit(succession, Owed::EraseReceipts))
        .with(inherit(succession, Owed::CondemnedRewrites))
        .with(inherit(succession, Owed::RouterRetirements))
        .with(inherit(succession, Owed::HeldCopies))
        .with(inherit(succession, Owed::LogHolds))
        .with(inherit(succession, Owed::FamilySlot))
        .with(inherit(succession, Owed::HistoryPins))
        .with(inherit(succession, Owed::ScopedHolds))
        .with(inherit(succession, Owed::ForkPins))
        .with(inherit(succession, Owed::OwnerCounters))
        .with(inherit(succession, Owed::RecordedAnswers))
        .with(inherit(succession, Owed::Reservations))
        .with(inherit(succession, Owed::StagedPublications))
        .with(inherit(succession, Owed::FenceFloors))
        .with(inherit(succession, Owed::ReceiptReclamation))
        .with(inherit(succession, Owed::Collection))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [Succession; 5] = [
        Succession::Branch, Succession::Continue, Succession::Loss, Succession::Region, Succession::Restore,
    ];

    #[test]
    fn every_newborn_gets_the_timers_of_what_stands_in_its_rows() {
        for succession in ALL {
            let timers = timers(succession);
            assert!(timers.first_expiry && timers.index_stages, "{succession:?}");
            assert_eq!(timers.deadlines && timers.conversions, succession != Succession::Branch, "{succession:?}");
            assert_eq!(timers.report, succession != Succession::Restore, "{succession:?}");
            assert_eq!(timers.follow_up, succession == Succession::Loss, "{succession:?}");
        }
    }

    #[test]
    fn owner_counters_have_one_owner() {
        let fate = |succession| inherit(succession, Owed::OwnerCounters);
        assert_eq!(fate(Succession::Branch), Fate::Ended(Reason::ParentPays));
        assert_eq!(fate(Succession::Continue), Fate::Refused);
        for succession in [Succession::Loss, Succession::Region, Succession::Restore] {
            assert_eq!(fate(succession), Fate::TakenOver { form: Form::AtCut, timer: Timer::Unneeded });
        }
    }
}
