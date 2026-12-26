//! Which databases of a fork family a scan reads, and whether a member may be read without its writer.
//!
//! The walk over a family follows the edges from each parent to its children. A member that is asked for alone is followed
//! upwards instead, to the root whose right the caller has. The Verus area `family_walk` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_walk = RTDB.Read.FamilyIntake.holdsHead
pub open spec fn prefix_confirmed(answered: Option<u64>, recorded: u64) -> bool {
    match answered {
        Some(through) => through == recorded,
        None => false,
    }
}

// lean-link: family_walk = RTDB.Cell.FamilyWalk.admitsEvidence
pub open spec fn admits_evidence(required: bool, observed: Option<bool>) -> bool {
    match observed {
        Some(allowed) => allowed,
        None => !required,
    }
}
}

/// A roster collected under one root cannot be continued under another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == asked)))]
// lean-link: family_walk = RTDB.Read.FamilyIntake.namesMember
pub(super) fn resumes_roster(held: u128, asked: u128) -> bool {
    held == asked
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Evidence {
    /// Coverage is measured only for a binding whose audience admitted the caller.
    Coverage(Option<bool>),
    /// An absent route leaves the local head to be checked.
    Route(Option<bool>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    evidence matches Evidence::Coverage(covered) ==> (out == admits_evidence(true, covered) && (out <==> covered == Some(true))),
    evidence matches Evidence::Route(local) ==> (out == admits_evidence(false, local) && (out <==> local != Some(false))),
))]
pub(super) fn member_gate(evidence: Evidence) -> bool {
    match evidence {
        Evidence::Coverage(covered) => matches!(covered, Some(true)),
        Evidence::Route(local) => !matches!(local, Some(false)),
    }
}

/// What the walk found of a member.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Met {
    /// The database that the scan was asked for.
    Root,
    /// Its disposal is over.
    Disposed,
    /// Its disposal was admitted. Its roots can be swept already, and children of it can still live.
    Disposing,
    Live,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Takes {
    Nothing,
    /// Its children are looked at, and it is not read itself.
    Children,
    /// It is read, and its children are looked at.
    Both,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> met is Disposed,
        out is Both <==> met is Root || met is Live,
))]
pub(super) fn takes(met: Met) -> Takes {
    match met {
        Met::Root | Met::Live => Takes::Both,
        Met::Disposing => Takes::Children,
        Met::Disposed => Takes::Nothing,
    }
}

/// What the head register names, and what a quorum round after that read answered.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rest {
    Awake,
    /// Parked with everything through `recorded`. `answered` is what the round names, and `None` where it names no parked root.
    Parked { recorded: u64, answered: Option<u64> },
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Prefix {
    Recorded,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReadBy {
    /// Its writer answers for it.
    Writer,
    /// The prefix that the register names, on any node.
    Prefix(Prefix),
    /// Nobody yet: the head moves.
    Nobody,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rest matches Rest::Parked { recorded, answered } ==> (out is Prefix <==> prefix_confirmed(answered, recorded)),
        out is Writer <==> rest is Awake,
        out is Prefix ==> (rest matches Rest::Parked { recorded, answered } ==> answered == Some(recorded)),
        out == ReadBy::Prefix(Prefix::Ended) <==> rest is Ended,
        out == ReadBy::Prefix(Prefix::Recorded) <==> rest is Parked && out is Prefix,
        rest is Ended ==> out is Prefix,
        rest matches Rest::Parked { recorded, answered } ==> (answered == Some(recorded) ==> out is Prefix),
))]
pub(super) fn read_by(rest: Rest) -> ReadBy {
    match rest {
        Rest::Awake => ReadBy::Writer,
        Rest::Ended => ReadBy::Prefix(Prefix::Ended),
        Rest::Parked { recorded, answered: Some(answered) } => {
            if answered == recorded { ReadBy::Prefix(Prefix::Recorded) } else { ReadBy::Nobody }
        }
        Rest::Parked { answered: None, .. } => ReadBy::Nobody,
    }
}

/// What the records say of the database that a climb stands at. A record that cannot be read, or that lost the birth it should
/// tell of, is none of these: the driver ends the climb with that error.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rung {
    /// Its disposal is over.
    Disposed,
    /// It is certain that no database bore it.
    Founder,
    /// `parent` bore it. `listed` says that `parent` lists it too, alive or under disposal.
    Child { parent: u128, listed: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rise {
    On,
    /// The root bore the database that the climb stood at.
    Reached,
    Refused,
}

/// A climb from a member of a family to its root.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Climb {
    /// The member, and then each parent up to the database that the climb stands at.
    pub(super) path: Vec<u128>,
    /// How long the path may get.
    pub(super) most: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Climb {
    /// The climb stands somewhere, and it was nowhere twice.
    pub(super) open spec fn is_sound(&self) -> bool {
        &&& self.path@.len() > 0
        &&& forall|i: int, j: int| 0 <= i < j < self.path@.len() ==> #[trigger] self.path@[i] != #[trigger] self.path@[j]
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Climb {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.is_sound(), out.path@ == seq![member], out.most == most))]
    pub(super) fn from(member: u128, most: usize) -> Self {
        let mut path = Vec::new();
        path.push(member);
        Self { path, most }
    }

    /// The database whose records are read next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.is_sound(), ensures out == self.path@.last()))]
    pub(super) fn at(&self) -> u128 { self.path[self.path.len() - 1] }

    /// Goes one step up from [`Self::at`], of which the records say `rung`. A step counts only where both sides record the
    /// birth. A parent where the climb was before, or a path that is too long, refuses.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).is_sound(),
        ensures
            final(self).is_sound(), final(self).most == old(self).most,
            out is Reached <==> rung == (Rung::Child { parent: root, listed: true }),
            out is On ==> old(self).path@.len() < old(self).most
                && (rung matches Rung::Child { parent, listed: true } && final(self).path@ == old(self).path@.push(parent)),
            !(out is On) ==> final(self).path@ == old(self).path@,
            rung matches Rung::Child { parent, listed: true } ==> !old(self).path@.contains(parent) && parent != root
                && old(self).path@.len() < old(self).most ==> out is On,
    ))]
    pub(super) fn rise(&mut self, rung: Rung, root: u128) -> Rise {
        let parent = match rung {
            Rung::Child { parent, listed: true } => parent,
            Rung::Child { listed: false, .. } | Rung::Disposed | Rung::Founder => return Rise::Refused,
        };
        if parent == root { return Rise::Reached; }
        if self.path.len() >= self.most { return Rise::Refused; }
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.path@.len(),
                old(self).is_sound(),
                self.path@ == old(self).path@, self.most == old(self).most,
                self.path@.len() < self.most,
                rung == (Rung::Child { parent, listed: true }), parent != root,
                forall|i: int| 0 <= i < at ==> #[trigger] self.path@[i] != parent,
            decreases self.path@.len() - at,
        ))]
        while at < self.path.len() {
            if self.path[at] == parent { return Rise::Refused; }
            at += 1;
        }
        self.path.push(parent);
        Rise::On
    }
}

/// What the walk above the root of a scan says at one ancestor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Passes {
    On,
    /// The ancestor still lives, so the family is read from there.
    HasLiveAncestor,
}

/// `ended` is what the head of an ancestor says, and `None` stands for the database that the scan was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is HasLiveAncestor <==> ended == Some(false)))]
pub(super) fn passes(ended: Option<bool>) -> Passes {
    match ended {
        Some(false) => Passes::HasLiveAncestor,
        Some(true) | None => Passes::On,
    }
}
