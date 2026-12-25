//! The permission to destroy a whole keyring.
//!
//! A keyring opens every object that was sealed under it, and its tombstone is never taken back. So a wrong value makes all of
//! them unreadable for good. It is neither `Clone` nor `Copy`, and only `rtdb_keys::keyrings::RingInventory::condemn` asks for
//! it, for the ring and the revision that the inventory read. `verification/verus/ring_end` mounts this file.
//!
//! An uploader claims its object, then the keyring names the object, and then the claim may go. The claims are therefore read
//! before the names: an upload whose claim was gone is among the names. A later upload under a name that the keyring does not
//! have changes the revision, and the retirement writes only over the revision that it read. One under a name that it has
//! changes nothing, so the revision does not show it. Each name is therefore closed to uploads, given up, or punctured.
#![allow(unexpected_cfgs)]

use rtdb_blob::{Observed, ReadSince};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a complete list of the claims says of one keyring.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RingClaims { others: bool, answered: Observed }

/// What one look at the storage told.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Look { Found, Absent, NotKnown }

/// What was found of one object that the keyring names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum NameEvidence {
    /// The store answered that it holds no such object. The keyring does not open it, or nobody needs it and its name takes no
    /// upload any more.
    Missing,
    /// The store holds no such object, but the keyring opens it and a root, a fork or a recovery point needs it. A copy that is
    /// put back needs the key.
    Needed,
    /// The store holds no such object and nobody needs it, but its name is open. An upload that seals under this keyring can
    /// still arrive, and the revision of the keyring would not tell it.
    Open,
    /// Its owner gave the object up: the name is closed to uploads, the writer ended for good, or its key is destroyed.
    GivenUp,
    /// It is stored. A damaged object is stored too.
    Stored,
    /// Nobody asked, or nobody answered.
    Unread,
}

/// Why the keyring stays, and so what it waits for. A number is the place of the name in the keyring.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RingKept {
    /// Another upload under the keyring has a claim.
    Claimed,
    /// The names were read before the claims had answered.
    NamesReadEarly,
    /// The object with this name is stored.
    Stored(usize),
    /// The object with this name is lost, and somebody needs it.
    Needed(usize),
    /// The object with this name is absent, and an upload of it can still arrive.
    Open(usize),
    /// Nothing is known of the object with this name.
    Unread(usize),
}

/// Authority to destroy the keyring whose names were judged.
///
/// ```compile_fail,E0423
/// let ended = rtdb_reclaim::RingEnded(());
/// ```
///
/// ```compile_fail,E0382
/// fn twice(ended: rtdb_reclaim::RingEnded) -> (rtdb_reclaim::RingEnded, rtdb_reclaim::RingEnded) { (ended, ended) }
/// ```
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RingEnded(());

#[cfg(verus_keep_ghost)]
verus! {
    impl RingClaims {
        pub closed spec fn others_stand(self) -> bool { self.others }
        pub closed spec fn answered_at(self) -> int { self.answered.place() as int }
    }

    pub open spec fn needs_no_key(name: NameEvidence) -> bool { name is Missing || name is GivenUp }

    /// Nothing keeps the keyring.
    pub open spec fn ring_ended(claims: RingClaims, inventory: ReadSince, names: Seq<NameEvidence>) -> bool {
        &&& !claims.others_stand()
        &&& claims.answered_at() < inventory.place()
        &&& forall|i: int| 0 <= i < names.len() ==> needs_no_key(#[trigger] names[i])
    }

    /// The refusal is true of what was read.
    pub open spec fn is_reason(kept: RingKept, claims: RingClaims, inventory: ReadSince, names: Seq<NameEvidence>) -> bool {
        match kept {
            RingKept::Claimed => claims.others_stand(),
            RingKept::NamesReadEarly => inventory.place() <= claims.answered_at(),
            RingKept::Stored(at) => at < names.len() && names[at as int] is Stored,
            RingKept::Needed(at) => at < names.len() && names[at as int] is Needed,
            RingKept::Open(at) => at < names.len() && names[at as int] is Open,
            RingKept::Unread(at) => at < names.len() && names[at as int] is Unread,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RingClaims {
    /// `others`: whether a claim that the caller does not end itself names the keyring, in a whole list that had answered at
    /// `answered`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.others_stand() == others, out.answered_at() == answered.place(),
    ))]
    pub fn read(others: bool, answered: Observed) -> Self { Self { others, answered } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NameEvidence {
    /// `stored` is the answer of the store, and `opens` says that the keyring still opens the object. `needed` is the answer of
    /// the roots, forks and recovery points, and counts only for an object that is absent and still opens. `closed` says that
    /// the name takes no upload any more, which nothing takes back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Missing <==> stored is Absent && (!opens || (needed is Absent && closed)),
        out is Open <==> stored is Absent && opens && needed is Absent && !closed,
        out is Needed <==> stored is Absent && opens && needed is Found,
        out is Stored <==> stored is Found,
        !(out is GivenUp),
    ))]
    pub fn judge(stored: Look, opens: bool, needed: Look, closed: bool) -> Self {
        match stored {
            Look::Found => Self::Stored,
            Look::NotKnown => Self::Unread,
            Look::Absent if !opens => Self::Missing,
            Look::Absent => match needed {
                Look::Absent if closed => Self::Missing,
                Look::Absent => Self::Open,
                Look::Found => Self::Needed,
                Look::NotKnown => Self::Unread,
            },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RingEnded {
    /// The one constructor. That `names` has one entry for each name of the inventory is for `RingInventory::condemn`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == ring_ended(claims, inventory, names@),
        out matches Err(kept) ==> is_reason(kept, claims, inventory, names@),
    ))]
    pub fn decide(claims: RingClaims, inventory: ReadSince, names: &[NameEvidence]) -> Result<Self, RingKept> {
        if claims.others { return Err(RingKept::Claimed); }
        if !inventory.follows(claims.answered) { return Err(RingKept::NamesReadEarly); }
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= names@.len(),
                forall|i: int| 0 <= i < at ==> needs_no_key(#[trigger] names@[i]),
            decreases names@.len() - at,
        ))]
        while at < names.len() {
            match names[at] {
                NameEvidence::Missing | NameEvidence::GivenUp => {}
                NameEvidence::Stored => return Err(RingKept::Stored(at)),
                NameEvidence::Needed => return Err(RingKept::Needed(at)),
                NameEvidence::Open => return Err(RingKept::Open(at)),
                NameEvidence::Unread => return Err(RingKept::Unread(at)),
            }
            at += 1;
        }
        Ok(Self(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::dated;

    #[test]
    fn a_keyring_ends_only_when_every_reason_to_keep_it_was_answered() {
        let early = dated(()).since();
        let answered = Observed::now();
        let late = dated(()).since();
        let decide = |others, inventory, names: &[NameEvidence]| RingEnded::decide(RingClaims::read(others, answered), inventory, names);
        let gone = [NameEvidence::Missing, NameEvidence::GivenUp];
        assert!(decide(false, late, &gone).is_ok() && decide(false, late, &[]).is_ok());
        assert_eq!(decide(true, late, &gone), Err(RingKept::Claimed));
        assert_eq!(decide(false, early, &gone), Err(RingKept::NamesReadEarly));
        assert_eq!(decide(false, late, &[NameEvidence::Missing, NameEvidence::Stored]), Err(RingKept::Stored(1)));
        assert_eq!(decide(false, late, &[NameEvidence::Unread, NameEvidence::Stored]), Err(RingKept::Unread(0)));
        assert_eq!(decide(false, late, &[NameEvidence::GivenUp, NameEvidence::Needed]), Err(RingKept::Needed(1)));
        assert_eq!(decide(false, late, &[NameEvidence::Open]), Err(RingKept::Open(0)));
    }

    #[test]
    fn a_lost_object_keeps_its_key_while_somebody_needs_it() {
        use Look::{Absent, Found, NotKnown};
        assert_eq!(NameEvidence::judge(Absent, true, Absent, true), NameEvidence::Missing);
        assert_eq!(NameEvidence::judge(Absent, true, Absent, false), NameEvidence::Open);
        assert_eq!(NameEvidence::judge(Absent, true, Found, true), NameEvidence::Needed);
        assert_eq!(NameEvidence::judge(Absent, true, NotKnown, true), NameEvidence::Unread);
        assert_eq!(NameEvidence::judge(Absent, false, NotKnown, false), NameEvidence::Missing);
        assert_eq!(NameEvidence::judge(Found, false, Absent, true), NameEvidence::Stored);
        assert_eq!(NameEvidence::judge(NotKnown, false, Absent, true), NameEvidence::Unread);
    }
}
