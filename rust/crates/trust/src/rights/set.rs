//! The rights of a grant, as one set of bits.
//!
//! What a set holds is stated by right, never by bit, so a caller relies on no number. `verification/verus/write_rights`
//! mounts this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a configured grant answers to a request.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grant {
    /// It holds every right that the request needs.
    Whole,
    /// It may read and may not write, and the request needs Write. The refusal says so.
    ReadOnly,
    /// The refusal tells nothing of the rights that it holds.
    Refused,
}

/// The path by which a write reaches its database.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: write_rights
pub enum WritePath {
    /// Native Transact, which names its effects. One without effects only validates.
    Native,
    /// A session's SQL and document operations, which the session resolves to effects.
    Session,
    /// Typed Submit, which names its effects.
    Typed,
}

/// What a write does, as far as its rights depend on it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: write_rights
pub struct WriteUse {
    /// An effect of either branch erases.
    pub erases: bool,
    /// An effect of either branch does something else.
    pub writes: bool,
    /// The resolution or the decision reads stored rows that the caller did not supply.
    pub reads: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriteUse {
    /// What a write can do whose statements are not known when it opens: anything but an erase. The client can also read
    /// through it. An erase is judged at the statement that asks for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (WriteUse { erases: false, writes: true, reads: true })))]
    pub fn unknown() -> Self { Self { erases: false, writes: true, reads: true } }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[repr(u8)]
pub enum Right {
    Read = 0,
    Write = 1,
    HandoffWriter = 2,
    ReadFootprint = 3,
    // Ordinals 4 and 5 are reserved.
    RetirePool = 6,
    // Ordinals 7 and 8 are reserved.
    Erase = 9,
    Export = 10,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Right {
    /// The order in which a grant lists its rights on the wire.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        Right::ALL@.len() == 7,
        Right::ALL@[0] == Right::Read,
        Right::ALL@[1] == Right::Write,
        Right::ALL@[2] == Right::HandoffWriter,
        Right::ALL@[3] == Right::ReadFootprint,
        Right::ALL@[4] == Right::RetirePool,
        Right::ALL@[5] == Right::Erase,
        Right::ALL@[6] == Right::Export,
    ))]
    pub const ALL: [Self; 7] = [
        Self::Read,
        Self::Write,
        Self::HandoffWriter,
        Self::ReadFootprint,
        Self::RetirePool,
        Self::Erase,
        Self::Export,
    ];
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RightSet(u16);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RightSet {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.mask() == 0,
        forall|right: Right| !#[trigger] out.holds(right),
    ))]
    fn default() -> Self { Self::empty() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RightSet {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures RightSet::NONE.mask() == 0))]
    pub const NONE: Self = Self(0);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures RightSet::ALL.mask() == 0x4f))]
    pub const ALL: Self = Self(0x4f);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures RightSet::DATABASE_ALL.mask() == 0x0b))]
    pub const DATABASE_ALL: Self = Self(0x0b);
}

/// The bits of all rights that there are: ordinals 0 to 3, 6, 9 and 10.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures KNOWN_BITS == 0x64f))]
const KNOWN_BITS: u16 = 0x64f;

#[cfg_attr(verus_keep_ghost, verus_spec(ensures ALL_WITH_EXPLICIT_RIGHTS_IS_COMPLETE))]
const ALL_WITH_EXPLICIT_RIGHTS_IS_COMPLETE: bool = {
    #[cfg(verus_keep_ghost)]
    proof! { assert(((0x4fu16 | (1u16 << 9u16)) | (1u16 << 10u16)) == 0x64fu16) by (bit_vector); }
    KNOWN_BITS == RightSet::ALL.with(Right::Erase).with(Right::Export).bits()
};

#[cfg_attr(verus_keep_ghost, verus_spec(ensures DATABASE_ALL_IS_EXACT))]
const DATABASE_ALL_IS_EXACT: bool = {
    #[cfg(verus_keep_ghost)]
    proof! { assert((((1u16 << 0u16) | (1u16 << 1u16)) | (1u16 << 3u16)) == 0x0bu16) by (bit_vector); }
    RightSet::DATABASE_ALL.bits()
        == RightSet::only(Right::Read).with(Right::Write).with(Right::ReadFootprint).bits()
};

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
const _: () = {
    assert!(ALL_WITH_EXPLICIT_RIGHTS_IS_COMPLETE);
    assert!(DATABASE_ALL_IS_EXACT);
};

#[cfg(verus_keep_ghost)]
verus! {

impl Right {
    pub open spec fn place(self) -> u16 {
        match self {
            Self::Read => 0,
            Self::Write => 1,
            Self::HandoffWriter => 2,
            Self::ReadFootprint => 3,
            Self::RetirePool => 6,
            Self::Erase => 9,
            Self::Export => 10,
        }
    }
}

impl RightSet {
    pub closed spec fn mask(self) -> u16 { self.0 }

    pub closed spec fn holds(self, right: Right) -> bool {
        self.0 & (1u16 << right.place()) == 1u16 << right.place()
    }

    /// It holds all that `needed` holds.
    pub closed spec fn covers(self, needed: Self) -> bool { self.0 & needed.0 == needed.0 }
}

impl RightSet {
    /// A set that covers another holds each right of it.
    pub(crate) proof fn covered_holds(self, needed: Self, right: Right)
        requires self.covers(needed), needed.holds(right),
        ensures self.holds(right),
    {
        let (held, wanted, at) = (self.0, needed.0, right.place());
        assert(held & (1u16 << at) == 1u16 << at) by (bit_vector)
            requires held & wanted == wanted, wanted & (1u16 << at) == 1u16 << at, at < 16u16;
    }
}

proof fn joined(held: u16, more: u16, at: u16)
    requires at < 16,
    ensures
        (held | more) & (1u16 << at) == 1u16 << at
            <==> held & (1u16 << at) == 1u16 << at || more & (1u16 << at) == 1u16 << at,
{
    assert((held | more) & (1u16 << at) == 1u16 << at
        <==> held & (1u16 << at) == 1u16 << at || more & (1u16 << at) == 1u16 << at) by (bit_vector)
        requires at < 16u16;
}

proof fn shared(held: u16, more: u16, at: u16)
    requires at < 16,
    ensures
        (held & more) & (1u16 << at) == 1u16 << at
            <==> held & (1u16 << at) == 1u16 << at && more & (1u16 << at) == 1u16 << at,
{
    assert((held & more) & (1u16 << at) == 1u16 << at
        <==> held & (1u16 << at) == 1u16 << at && more & (1u16 << at) == 1u16 << at) by (bit_vector)
        requires at < 16u16;
}

proof fn taken(held: u16, less: u16, at: u16)
    requires at < 16,
    ensures
        (held & !less) & (1u16 << at) == 1u16 << at
            <==> held & (1u16 << at) == 1u16 << at && less & (1u16 << at) != 1u16 << at,
{
    assert((held & !less) & (1u16 << at) == 1u16 << at
        <==> held & (1u16 << at) == 1u16 << at && less & (1u16 << at) != 1u16 << at) by (bit_vector)
        requires at < 16u16;
}

proof fn single(one: u16, at: u16)
    requires one < 16, at < 16,
    ensures
        (1u16 << one) & (1u16 << at) == 1u16 << at <==> one == at,
        1u16 << one != 0,
{
    assert(((1u16 << one) & (1u16 << at) == 1u16 << at <==> one == at) && 1u16 << one != 0) by (bit_vector)
        requires one < 16u16, at < 16u16;
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Right {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.place(), out < 16))]
    const fn ordinal(self) -> u16 {
        match self {
            Self::Read => 0,
            Self::Write => 1,
            Self::HandoffWriter => 2,
            Self::ReadFootprint => 3,
            Self::RetirePool => 6,
            Self::Erase => 9,
            Self::Export => 10,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RightSet {
    /// Every right that a write needs on its path. Native Transact, a session and typed Submit all ask here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.mask() == 0 <==> path is Typed && !used.erases && !used.writes && !used.reads,
            forall|held: Self| #[trigger] held.covers(out) <==> {
                &&& used.erases ==> held.holds(Right::Erase)
                &&& used.writes || path is Session ==> held.holds(Right::Write)
                &&& used.reads || (path is Native && !used.erases && !used.writes) ==> held.holds(Right::Read)
            },
    ))]
    pub fn of_write(path: WritePath, used: WriteUse) -> Self {
        let mut needed = Self::empty();
        if used.erases { needed = needed.with(Right::Erase); }
        if used.writes || matches!(path, WritePath::Session) { needed = needed.with(Right::Write); }
        if used.reads || (matches!(path, WritePath::Native) && !used.erases && !used.writes) {
            needed = needed.with(Right::Read);
        }
        needed
    }

    /// What a configured grant of these rights answers to a request that needs all of `needed`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Whole <==> self.covers(needed) && needed.mask() != 0,
            self.mask() == 0 ==> out is Refused,
            out is ReadOnly <==> self.holds(Right::Read) && !self.holds(Right::Write) && needed.holds(Right::Write),
    ))]
    pub fn grant(self, needed: Self) -> Grant {
        #[cfg(verus_keep_ghost)]
        proof! {
            if self.covers(needed) && needed.holds(Right::Write) {
                self.covered_holds(needed, Right::Write);
            }
            if self.0 == 0 {
                let wanted = needed.0;
                assert(0u16 & wanted == wanted ==> wanted == 0) by (bit_vector);
                assert(0u16 & (1u16 << 0u16) != 1u16 << 0u16) by (bit_vector);
            }
        }
        if !needed.is_empty() && needed.is_subset_of(self) {
            Grant::Whole
        } else if needed.contains(Right::Write) && !self.contains(Right::Write) && self.contains(Right::Read) {
            Grant::ReadOnly
        } else {
            Grant::Refused
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.mask() == 1u16 << right.place(),
            out.mask() != 0,
            forall|other: Right| #[trigger] out.holds(other) <==> other == right,
    ))]
    pub const fn only(right: Right) -> Self {
        let at = right.ordinal();
        #[cfg(verus_keep_ghost)]
        proof! {
            single(at, at);
            assert forall|other: Right| (1u16 << at) & (1u16 << #[trigger] other.place()) == 1u16 << other.place()
                <==> other == right by { single(at, other.place()); }
        }
        Self(1u16 << at)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.mask() == (self.mask() | (1u16 << right.place())),
            out.mask() != 0,
            forall|held: Self| #[trigger] held.covers(out) <==> held.covers(self) && held.holds(right),
            forall|other: Right| #[trigger] out.holds(other) <==> self.holds(other) || other == right,
    ))]
    pub const fn with(self, right: Right) -> Self { self.union(Self::only(right)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.mask() == (self.mask() | other.mask()),
            out.mask() == 0 <==> self.mask() == 0 && other.mask() == 0,
            forall|held: Self| #[trigger] held.covers(out) <==> held.covers(self) && held.covers(other),
            forall|right: Right| #[trigger] out.holds(right) <==> self.holds(right) || other.holds(right),
    ))]
    pub const fn union(self, other: Self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (a, b) = (self.0, other.0);
            assert((a | b) == 0u16 <==> a == 0u16 && b == 0u16) by (bit_vector);
            assert forall|held: Self| #[trigger] held.covers(Self(a | b)) <==> held.covers(self) && held.covers(other) by {
                let h = held.0;
                assert((h & (a | b)) == (a | b) <==> (h & a) == a && (h & b) == b) by (bit_vector);
            };
            assert forall|right: Right| (self.0 | other.0) & (1u16 << #[trigger] right.place()) == 1u16 << right.place()
                <==> self.holds(right) || other.holds(right) by { joined(self.0, other.0, right.place()); }
        }
        Self(self.0 | other.0)
    }

    /// The set that holds no right.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.mask() == 0,
        forall|held: Self| #[trigger] held.covers(out),
        forall|right: Right| !#[trigger] out.holds(right),
    ))]
    pub const fn empty() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|held: Self| #[trigger] held.covers(Self(0)) by {
                let h = held.0;
                assert((h & 0u16) == 0u16) by (bit_vector);
            };
            assert forall|right: Right| 0u16 & (1u16 << #[trigger] right.place()) != 1u16 << right.place() by {
                single(right.place(), right.place());
                let bit = 1u16 << right.place();
                assert(0u16 & bit == 0u16) by (bit_vector);
            }
        }
        Self(0)
    }

    /// The set that a mask names. A bit that is no right makes no set, so a right that this version does not know refuses.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(set) ==> set.mask() == bits,
            out is Some <==> bits & !0x64fu16 == 0,
    ))]
    pub const fn from_bits(bits: u16) -> Option<Self> {
        if bits & !KNOWN_BITS == 0 { Some(Self(bits)) } else { None }
    }

    /// The rights that both sets hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.mask() == (self.mask() & other.mask()),
            forall|right: Right| #[trigger] out.holds(right) <==> self.holds(right) && other.holds(right),
    ))]
    pub const fn intersection(self, other: Self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|right: Right| (self.0 & other.0) & (1u16 << #[trigger] right.place()) == 1u16 << right.place()
                <==> self.holds(right) && other.holds(right) by { shared(self.0, other.0, right.place()); }
        }
        Self(self.0 & other.0)
    }

    /// The rights of this set that `other` does not hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.mask() == (self.mask() & !other.mask()),
            forall|right: Right| #[trigger] out.holds(right) <==> self.holds(right) && !other.holds(right),
    ))]
    pub const fn without(self, other: Self) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|right: Right| (self.0 & !other.0) & (1u16 << #[trigger] right.place()) == 1u16 << right.place()
                <==> self.holds(right) && !other.holds(right) by { taken(self.0, other.0, right.place()); }
        }
        Self(self.0 & !other.0)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.mask()))]
    pub const fn bits(self) -> u16 { self.0 }

    /// Whether it holds no right.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.mask() == 0)))]
    pub const fn is_empty(self) -> bool { self.0 == 0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(right)))]
    pub const fn contains(self, right: Right) -> bool { Self::only(right).is_subset_of(self) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ceiling.covers(self)))]
    pub const fn is_subset_of(self, ceiling: Self) -> bool { ceiling.0 & self.0 == self.0 }

    /// Once a wire sequence repeats a right, no later element can restore distinctness.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        prefix is None ==> out is None,
        prefix matches Some(set) ==> {
            &&& (out is Some <==> !set.holds(right))
            &&& (out matches Some(next) ==> (forall|r: Right| #[trigger] next.holds(r)
                <==> set.holds(r) || r == right))
        },
    ))]
    pub(super) fn extend_distinct(prefix: Option<Self>, right: Right) -> Option<Self> {
        match prefix {
            None => None,
            Some(set) => if set.contains(right) { None } else { Some(set.with(right)) },
        }
    }

    /// Builds a right set from a list of distinct rights, refusing any duplicate right.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> (forall|i: int, j: int| 0 <= i < j < rights@.len() ==> #[trigger] rights@[i] != #[trigger] rights@[j]),
            out matches Some(set) ==> (forall|r: Right| #[trigger] set.holds(r)
                <==> exists|k: int| 0 <= k < rights@.len() && #[trigger] rights@[k] == r),
    ))]
    pub fn from_distinct(rights: &[Right]) -> Option<Self> {
        let mut set = Self::empty();
        let mut i: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= rights@.len(),
                forall|a: int, b: int| 0 <= a < b < i ==> #[trigger] rights@[a] != #[trigger] rights@[b],
                forall|r: Right| #[trigger] set.holds(r) <==> exists|k: int| 0 <= k < i && #[trigger] rights@[k] == r,
            decreases rights@.len() - i,
        ))]
        while i < rights.len() {
            let right = rights[i];
            if set.contains(right) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let k = choose|k: int| 0 <= k < i && rights@[k] == right;
                    assert(0 <= k && k < i as int && (i as int) < rights@.len() && rights@[k] == rights@[i as int]);
                }
                return None;
            }
            let next = set.with(right);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|a: int, b: int| 0 <= a < b < i + 1 implies #[trigger] rights@[a] != #[trigger] rights@[b] by {
                    if b == i as int && rights@[a] == right {
                        assert(0 <= a < i && rights@[a] == right);
                        assert(set.holds(right));
                    }
                };
                assert forall|r: Right| #[trigger] next.holds(r) <==> exists|k: int| 0 <= k < i + 1 && #[trigger] rights@[k] == r by {
                    if set.holds(r) {
                        let k = choose|k: int| 0 <= k < i && rights@[k] == r;
                        assert(0 <= k && k < i + 1 && rights@[k] == r);
                    } else if r == right {
                        assert(0 <= i as int && (i as int) < i + 1 && rights@[i as int] == r);
                    }
                    if exists|k: int| 0 <= k < i + 1 && #[trigger] rights@[k] == r {
                        let k = choose|k: int| 0 <= k < i + 1 && rights@[k] == r;
                        if k < i {
                            assert(set.holds(r));
                        } else {
                            assert(k == i as int && r == right);
                        }
                    }
                };
            }
            set = next;
            i += 1;
        }
        Some(set)
    }
}
