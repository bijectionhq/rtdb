//! What a restore says of a cut and of a stored receipt, over facts that were read before.
//!
//! `verification/verus/restore_judge` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What was read of the cut that a restore goes to. `position` lies at or below the frontier of the head.
#[derive(Clone, Copy)]
pub struct CutFacts {
    pub position: u64,
    /// The lowest position that can be restored.
    pub floor: u64,
    /// The floor came with the proof of the birth or of a declared loss.
    pub floor_proof: bool,
    /// The cut lies in the history that the database took over at its birth.
    pub at_birth: bool,
    /// The head stands at the cut already.
    pub at_head: bool,
}

/// What proves the cut, or why nothing does.
#[derive(Clone, Copy)]
pub enum CutEvidence {
    /// The proof that came with the floor.
    Floor,
    /// The beginning of a database that took nothing over. It has no record.
    Genesis,
    /// The restore undoes nothing, so there is nothing to prove.
    Head,
    /// The original frame of the record at the cut, which is read now.
    Frame,
    /// The cut lies in another database's log and is not the one that this database was born from. Refused.
    Foreign,
    /// The cut is the one that this database was born from, and the evidence of the birth is missing. Refused.
    BirthMissing,
}

/// What stands under the key of a restore that hides a head.
#[derive(Clone, Copy)]
pub enum StoredWord {
    Absent,
    /// Its bytes or its seal are damaged, or its key is destroyed. None of them changes again.
    Damaged,
    /// Whole bytes in a format that this build does not know. Another build can read them, so they prove nothing.
    OtherFormat,
    GivenUp,
    Stamp,
    /// Whether its end is the one of the private segment. `None` where there is no segment to compare with.
    Rewind { fits: Option<bool> },
}

/// What becomes of a restore that hides a head.
#[derive(Clone, Copy)]
pub enum HiddenVerdict {
    /// Whoever settles it can finish it or release it.
    Settles,
    /// The keepers of its segment are needed.
    NeedsKeepers,
    /// Nobody can finish it.
    Lost,
    /// What stands there was not read, so nothing is known of it.
    Unread,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `cut` is one that carries its own proof or needs none.
pub open spec fn stands_alone(cut: CutFacts) -> bool {
    ||| cut.position == cut.floor && cut.floor_proof
    ||| cut.position == 0 && !cut.at_birth
    ||| cut.position == cut.floor && cut.at_birth && cut.at_head
}

/// The receipt that every finisher needs is not there, and it never will be. The private head is parked only after its
/// receipt was stored, and a receipt is stored once.
pub open spec fn unfinishable(word: StoredWord, parked: bool) -> bool {
    match word {
        StoredWord::Absent => parked,
        StoredWord::Damaged => true,
        StoredWord::OtherFormat => false,
        StoredWord::GivenUp => false,
        StoredWord::Stamp => false,
        StoredWord::Rewind { fits } => !parked && fits == Some(false),
    }
}

} // verus!

/// A cut that the database took over is proven by its birth alone, and every other one by the record at it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            CutEvidence::Floor => cut.position == cut.floor && cut.floor_proof,
            CutEvidence::Genesis => cut.position == 0 && !cut.at_birth,
            CutEvidence::Head => cut.position == cut.floor && cut.at_birth && cut.at_head,
            CutEvidence::Frame => cut.position > 0 && !cut.at_birth,
            CutEvidence::Foreign => cut.at_birth && cut.position != cut.floor,
            CutEvidence::BirthMissing => cut.at_birth && cut.position == cut.floor && !cut.floor_proof && !cut.at_head,
        },
        out is Foreign || out is BirthMissing || out is Frame ==> !stands_alone(cut),
))]
pub fn evidence(cut: CutFacts) -> CutEvidence {
    let at_floor = cut.position == cut.floor && (cut.at_birth || cut.floor_proof);
    if at_floor && cut.floor_proof {
        CutEvidence::Floor
    } else if cut.position == 0 && !cut.at_birth {
        CutEvidence::Genesis
    } else if at_floor && cut.at_head {
        CutEvidence::Head
    } else if !cut.at_birth {
        CutEvidence::Frame
    } else if !at_floor {
        CutEvidence::Foreign
    } else {
        CutEvidence::BirthMissing
    }
}

/// Whether the history of `position` is still kept over `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor <= position)))]
pub fn kept(floor: u64, position: u64) -> bool { floor <= position }

/// `parked` says that the private head is parked on the restored root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Lost <==> unfinishable(word, parked),
        out is NeedsKeepers <==> word is Stamp && !parked,
        out is Unread <==> word is OtherFormat,
))]
pub fn hidden(word: StoredWord, parked: bool) -> HiddenVerdict {
    match word {
        StoredWord::Absent => if parked { HiddenVerdict::Lost } else { HiddenVerdict::Settles },
        StoredWord::Damaged => HiddenVerdict::Lost,
        StoredWord::OtherFormat => HiddenVerdict::Unread,
        StoredWord::GivenUp => HiddenVerdict::Settles,
        StoredWord::Stamp => if parked { HiddenVerdict::Settles } else { HiddenVerdict::NeedsKeepers },
        StoredWord::Rewind { fits: Some(false) } => if parked { HiddenVerdict::Settles } else { HiddenVerdict::Lost },
        StoredWord::Rewind { .. } => HiddenVerdict::Settles,
    }
}
