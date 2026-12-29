//! The access bits of an assigned role, and which rights they leave of a role.
//!
//! An access gives no right. It keeps a right of the role only where the matching bit is signed too. A right that waits for a
//! birth applies only where the birth names it. The Verus area `leaf_rights` proves both, right by right.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::{access_step::{self, AccessVerb, Reach}, rights::{Right, RightSet}};
#[cfg(verus_keep_ghost)]
use crate::access_step::{admitted, held, lifecycle_admitted};

/// Access bits: Read 1, Write 2, Shape 4, Recover 8, Erase 16, Export 32, and one for each act on one database: Suspend 64,
/// ReadSuspension 128, Resume 256, Restore 512, Drop 1024, Split 4096, RaiseFloor 16384. The bits
/// 2048 and 8192 mean nothing, and a grant with one of them is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Access(u16);

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const KNOWN_BITS: u16 = 0x57ff;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Access {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::READ.mask() == 1))]
    pub const READ: Self = Self(access_step::READ);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::WRITE.mask() == 2))]
    pub const WRITE: Self = Self(access_step::WRITE);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::SHAPE.mask() == 4))]
    pub const SHAPE: Self = Self(access_step::SHAPE);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::RECOVER.mask() == 8))]
    pub const RECOVER: Self = Self(access_step::RECOVER);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::ERASE.mask() == 0x10))]
    pub const ERASE: Self = Self(access_step::ERASE);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::EXPORT.mask() == 0x20))]
    pub const EXPORT: Self = Self(access_step::EXPORT);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::SUSPEND.mask() == 0x40))]
    pub const SUSPEND: Self = Self(access_step::SUSPEND);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::READ_SUSPENSION.mask() == 0x80))]
    pub const READ_SUSPENSION: Self = Self(access_step::READ_SUSPENSION);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::RESUME.mask() == 0x100))]
    pub const RESUME: Self = Self(access_step::RESUME);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::RESTORE.mask() == 0x200))]
    pub const RESTORE: Self = Self(access_step::RESTORE);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::DROP.mask() == 0x400))]
    pub const DROP: Self = Self(access_step::DROP);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::SPLIT.mask() == 0x1000))]
    pub const SPLIT: Self = Self(access_step::SPLIT);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures Access::RAISE_FLOOR.mask() == 0x4000))]
    pub const RAISE_FLOOR: Self = Self(access_step::RAISE_FLOOR);
}

#[cfg(verus_keep_ghost)]
verus! {

impl Access {
    pub closed spec fn mask(self) -> u16 { self.0 }
}

/// The access bit without which an assigned role does not keep `right` on a database. A right that is none on a database has no bit.
pub open spec fn bit_of(right: Right) -> u16 {
    match right {
        Right::Read | Right::ReadFootprint => 1,
        Right::Write | Right::HandoffWriter => 2,
        Right::Erase => 0x10,
        Right::Export => 0x20,
        Right::RetirePool => 0,
    }
}

pub open spec fn keeps(bits: u16, right: Right) -> bool { bits & bit_of(right) != 0 }

/// What a role may do on a database as far as its access goes: only an assigned role has one.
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
            out is Some <==> bits != 0 && bits & !0x57ffu16 == 0,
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

    /// A copy grant authorizes Fork and DiscardFork at the source without Recover.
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
            kept = kept.with(Right::Read).with(Right::ReadFootprint);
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

/// What a request asks of a role without naming a birth.
#[derive(Clone, Copy)]
pub(crate) enum Asked {
    /// Something that the role does not cover.
    Beyond,
    Feed,
    /// A database, a pool or the cell.
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asked {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Beyond <==> !covered,
        out is Feed <==> covered && feed,
        out is Other <==> covered && !feed,
    ))]
    pub(crate) fn for_target(covered: bool, feed: bool) -> Self {
        if !covered { Self::Beyond } else if feed { Self::Feed } else { Self::Other }
    }
}

/// What a verified role holds: the rights that were signed, its access, and which of the rights wait for a birth.
#[derive(Clone, Copy)]
pub(crate) struct RoleRights {
    pub(crate) signed: RightSet,
    pub(crate) access: Option<Access>,
    pub(crate) gated: RightSet,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RoleRights {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.signed == signed,
        out.access == access,
        forall|right: Right| #[trigger] out.gated.holds(right) <==> right == Right::Erase || right == Right::Export,
    ))]
    pub(crate) fn assigned(signed: RightSet, access: Option<Access>) -> Self {
        let gated = RightSet::only(Right::Erase).with(Right::Export);
        Self { signed, access, gated }
    }

    /// Only an assigned role can order a lifecycle verb, within the reach of its coverage.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (self.access matches Some(access) && lifecycle_admitted(reach, self.signed.mask(), access.mask(), verb)),
    ))]
    pub(crate) const fn admits_lifecycle(self, reach: Reach, verb: AccessVerb) -> bool {
        match self.access {
            Some(access) => access_step::lifecycle_admits(reach, self.signed.bits(), access.bits(), verb),
            None => false,
        }
    }

    /// Possession of a lifecycle verb alone does not establish coverage of its target.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (self.access matches Some(access) && held(self.signed.mask(), access.mask(), verb)),
    ))]
    pub(crate) const fn holds_lifecycle(self, verb: AccessVerb) -> bool {
        match self.access {
            Some(access) => access_step::lifecycle_holds(self.signed.bits(), access.bits(), verb),
            None => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==> rights.holds(right) && kept(self.access, right),
    ))]
    const fn within_access(self, rights: RightSet) -> RightSet {
        match self.access {
            Some(access) => access.database_rights(rights),
            None => rights,
        }
    }

    /// Every right that the role holds at some birth. It answers whether an actor can have a right at all, and grants none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|right: Right| #[trigger] out.holds(right) <==> self.signed.holds(right) && kept(self.access, right),
    ))]
    pub(crate) const fn at_some_birth(self) -> RightSet { self.within_access(self.signed) }

    /// The rights at a birth that extends Erase or Export to the key of the role, or neither. A gated right applies only where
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

    /// The rights on what is asked without a birth. What the role does not cover gets none, and no gated right applies.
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
}
