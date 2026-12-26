//! The access bits of an assigned chain, and which rights they leave of a leaf.
//!
//! An access gives no right. It keeps a right of the leaf only where the matching bit is signed too. A right that waits for a
//! birth applies only where the birth names it. The Verus area `leaf_rights` proves both, right by right.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{access_step::{self, AccessVerb, Reach}, rights::{Right, RightSet}};
#[cfg(verus_keep_ghost)]
use crate::access_step::{admitted, held, lifecycle_admitted};

/// Access bits: Read 1, Write 2, Shape 4, Recover 8, Erase 16, Export 32, and one for each act on one database: Suspend 64,
/// ReadSuspension 128, Resume 256, Restore 512, Drop 1024, DecideLossHolds 2048, Split 4096,
/// ReadLossHolds 8192, RaiseFloor 16384.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Access(u16);

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const KNOWN_BITS: u16 = 0x7fff;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Access {
    pub const READ: Self = Self(access_step::READ);
    pub const WRITE: Self = Self(access_step::WRITE);
    pub const SHAPE: Self = Self(access_step::SHAPE);
    pub const RECOVER: Self = Self(access_step::RECOVER);
    pub const ERASE: Self = Self(access_step::ERASE);
    pub const EXPORT: Self = Self(access_step::EXPORT);
    pub const SUSPEND: Self = Self(access_step::SUSPEND);
    pub const READ_SUSPENSION: Self = Self(access_step::READ_SUSPENSION);
    pub const RESUME: Self = Self(access_step::RESUME);
    pub const RESTORE: Self = Self(access_step::RESTORE);
    pub const DROP: Self = Self(access_step::DROP);
    pub const DECIDE_LOSS_HOLDS: Self = Self(access_step::DECIDE_LOSS_HOLDS);
    pub const SPLIT: Self = Self(access_step::SPLIT);
    pub const READ_LOSS_HOLDS: Self = Self(access_step::READ_LOSS_HOLDS);
    pub const RAISE_FLOOR: Self = Self(access_step::RAISE_FLOOR);
}

#[cfg(verus_keep_ghost)]
verus! {

impl Access {
    pub closed spec fn mask(self) -> u16 { self.0 }
}

/// The access bit without which an assigned chain does not keep `right` on a database. A right that is none on a database has no bit.
pub open spec fn bit_of(right: Right) -> u16 {
    match right {
        Right::Read | Right::ReadFootprint | Right::ReadProtected => 1,
        Right::Write | Right::HandoffWriter => 2,
        Right::Erase => 0x10,
        Right::Export => 0x20,
        Right::Span | Right::RetirePool => 0,
    }
}

pub open spec fn keeps(bits: u16, right: Right) -> bool { bits & bit_of(right) != 0 }

/// What a leaf may do on a database as far as its access goes: only an assigned chain has one.
pub open spec fn kept(access: Option<Access>, right: Right) -> bool {
    match access { Some(access) => keeps(access.mask(), right), None => true }
}

proof fn nothing_meets_no_bit(bits: u16)
    ensures bits & 0u16 == 0,
{
    assert(bits & 0u16 == 0) by (bit_vector);
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Access {
    /// The access whose bits are `bits`, nonempty and within the known vocabulary.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(access) ==> access.mask() == bits,
            out is Some <==> bits != 0 && bits & !0x7fffu16 == 0,
    ))]
    pub const fn from_bits(bits: u16) -> Option<Self> {
        if bits != 0 && bits & !KNOWN_BITS == 0 { Some(Self(bits)) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.mask()))]
    pub const fn bits(self) -> u16 { self.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.mask() == self.mask() | other.mask()))]
    pub const fn union(self, other: Self) -> Self { Self(self.0 | other.0) }

    /// Whether it holds every bit of `other`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.mask() & other.mask() == other.mask())))]
    pub const fn contains(self, other: Self) -> bool { self.0 & other.0 == other.0 }

    /// Whether this access admits `verb`.
    /// Read admits reads and feeds; Write admits appends; Shape admits forks and feeds of a range;
    /// Recover admits lifecycle Create and Fork. Each act on one database has a bit of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(self.mask(), verb)))]
    pub const fn admits(self, verb: AccessVerb) -> bool { access_step::admits(self.0, verb) }

    /// Whether this access admits the lifecycle `verb` for a chain of this `reach` with these signed `rights`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lifecycle_admitted(reach, rights.mask(), self.mask(), verb)))]
    pub(crate) const fn admits_lifecycle(self, reach: Reach, rights: RightSet, verb: AccessVerb) -> bool {
        access_step::lifecycle_admits(reach, rights.bits(), self.0, verb)
    }

    /// Whether this access holds the lifecycle `verb` for a chain with these signed `rights`, over whatever it covers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(rights.mask(), self.mask(), verb)))]
    pub(crate) const fn holds_lifecycle(self, rights: RightSet, verb: AccessVerb) -> bool {
        access_step::lifecycle_holds(rights.bits(), self.0, verb)
    }

    /// A fresh audience uses source Read, and Shape for the history that the copy inherits. It needs neither
    /// Recover nor the right of any act, so a copy grant ends and stops nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.mask() & 1 != 0 && self.mask() & 4 != 0 && self.mask() & 0x20 != 0),
    ))]
    pub const fn admits_copy_export(self) -> bool {
        self.0 & access_step::READ != 0 && self.0 & access_step::SHAPE != 0 && self.0 & access_step::EXPORT != 0
    }

    /// Data rights are limited by the matching signed access bit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==> rights.holds(right) && keeps(self.mask(), right),
    ))]
    pub const fn database_rights(self, rights: RightSet) -> RightSet {
        let mut kept = RightSet::empty();
        if self.0 & access_step::READ != 0 {
            kept = kept.with(Right::Read).with(Right::ReadFootprint).with(Right::ReadProtected);
        }
        if self.0 & access_step::WRITE != 0 {
            kept = kept.with(Right::Write).with(Right::HandoffWriter);
        }
        if self.0 & access_step::ERASE != 0 {
            kept = kept.with(Right::Erase);
        }
        if self.0 & access_step::EXPORT != 0 {
            kept = kept.with(Right::Export);
        }
        #[cfg(verus_keep_ghost)]
        proof! { nothing_meets_no_bit(self.0); }
        rights.intersection(kept)
    }

    /// The rights this access leaves of `rights` on a feed: Read or Shape keeps Read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==>
            right == Right::Read && rights.holds(right) && (self.mask() & 1 != 0 || self.mask() & 4 != 0),
    ))]
    pub const fn feed_rights(self, rights: RightSet) -> RightSet {
        if self.admits(AccessVerb::Feed) { rights.intersection(RightSet::only(Right::Read)) } else { RightSet::empty() }
    }
}

/// What a request asks of a leaf without naming a birth.
#[derive(Clone, Copy)]
pub(crate) enum Asked {
    /// Something that the leaf does not cover.
    Beyond,
    Feed,
    /// A database, a pool or the cell.
    Other,
}

/// What a verified leaf holds: the rights that were signed, its access, and which of the rights wait for a birth.
#[derive(Clone, Copy)]
pub(crate) struct LeafRights {
    pub(crate) signed: RightSet,
    pub(crate) access: Option<Access>,
    pub(crate) gated: RightSet,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeafRights {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==> rights.holds(right) && kept(self.access, right),
    ))]
    const fn within_access(self, rights: RightSet) -> RightSet {
        match self.access {
            Some(access) => access.database_rights(rights),
            None => rights,
        }
    }

    /// Every right that the leaf holds at some birth. It answers whether an actor can have a right at all, and grants none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==> self.signed.holds(right) && kept(self.access, right),
    ))]
    pub(crate) const fn at_some_birth(self) -> RightSet { self.within_access(self.signed) }

    /// The rights at a birth that extends Erase or Export to the key of the chain, or neither. A gated right applies only where
    /// the birth extends exactly this one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==> {
            &&& self.signed.holds(right)
            &&& kept(self.access, right)
            &&& self.gated.holds(right) ==> (right == Right::Erase && erase) || (right == Right::Export && export)
        },
    ))]
    pub(crate) const fn at_birth(self, erase: bool, export: bool) -> RightSet {
        let mut waiting = self.gated;
        if erase { waiting = waiting.without(RightSet::only(Right::Erase)); }
        if export { waiting = waiting.without(RightSet::only(Right::Export)); }
        self.within_access(self.signed.without(waiting))
    }

    /// The rights on what is asked without a birth. What the leaf does not cover gets none, and no gated right applies.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            asked is Beyond ==> forall|right: Right| !#[trigger] out.holds(right),
            asked is Feed ==> forall|right: Right| #[trigger] out.holds(right) <==> {
                &&& self.signed.holds(right) && !self.gated.holds(right)
                &&& self.access matches Some(access) ==> right == Right::Read && admitted(access.mask(), AccessVerb::Feed)
            },
            asked is Other ==> forall|right: Right| #[trigger] out.holds(right) <==>
                self.signed.holds(right) && !self.gated.holds(right) && kept(self.access, right),
    ))]
    pub(crate) const fn on(self, asked: Asked) -> RightSet {
        let rights = self.signed.without(self.gated);
        match (asked, self.access) {
            (Asked::Beyond, _) => RightSet::empty(),
            (Asked::Feed, Some(access)) => access.feed_rights(rights),
            (Asked::Feed | Asked::Other, _) => self.within_access(rights),
        }
    }

    /// Whether the leaf retires a pool that its ceiling names. The leaf covers the whole cell, holds that very right, and under
    /// the assignment root the access Recover too. It asks for no other right, so it needs no word on what waits for a birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (names_pool && whole_cell && signed.holds(Right::RetirePool)
            && (access matches Some(access) ==> access.mask() & 8 != 0)),
    ))]
    pub(crate) const fn retires_pool(signed: RightSet, access: Option<Access>, names_pool: bool, whole_cell: bool) -> bool {
        names_pool && whole_cell && signed.contains(Right::RetirePool) && match access {
            Some(access) => access.0 & access_step::RECOVER != 0,
            None => true,
        }
    }
}
