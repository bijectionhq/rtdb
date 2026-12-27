//! Which database a birth names, and which history the newborn continues.
//!
//! A child never continues its own history, and an imported birth has one unfiltered predecessor at a nonempty cut. Both hold
//! for every fork, because the two constructors are the only way to one. The Verus area is `signed_header`.

#![allow(unexpected_cfgs)]

use rtdb_value::{
    coord::{Cut, DatabaseId, TimedCut, WriterEpoch},
    error::Result,
    timestamp::Timestamp,
};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};

use super::{imported::{self, Imported}, statement::{AudienceDigest, BirthStatement, BirthTerms}};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the first frame of a database stands on its version line, as the frame itself says it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LinePlace {
    /// Home's stream holds the frame.
    pub home: bool,
    /// Its version, less its log position.
    pub offset: i64,
    pub ordinal: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

impl LinePlace {
    /// Home's only stream while no shard was split from it, on a line that never runs behind the log.
    pub open spec fn one_line(self) -> bool { self.home && self.ordinal == 0 && self.offset >= 0 }
}

} // verus!

/// The lineage policy a database is created with, signed in its birth and fixed for its life.
///
/// A database of immutable lineage is never forked, restored, rewound or succeeded from surviving history.
/// Erasure, reads, writes and capability admission treat it as any other database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum LineagePolicy {
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), default)]
    Mutable,
    Immutable,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum Birth {
    Created { database: DatabaseId, writer_epoch: WriterEpoch, lineage_policy: LineagePolicy, terms: BirthTerms },
    Forked(ForkedBirth),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct ForkedBirth {
    start: ForkStart,
    terms: BirthTerms,
}

/// A checked import cannot acquire a second predecessor, lose its root,
/// or be combined with a branch, empty loss or filtered cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
enum ForkStart {
    Ordinary { child: DatabaseId, origin: ForkOrigin },
    Imported(Imported),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum ForkOrigin {
    Branch { from: ForkPoint },
    SucceedsLoss { lost: DatabaseId, start: LossStart },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum LossStart {
    Empty,
    At(ForkPoint),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct ForkPoint {
    pub cut: TimedCut,
    pub filter: Option<FilterDigest>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, PartialEq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct FilterDigest(pub [u8; 32]);

#[cfg(verus_keep_ghost)]
verus! {

impl ForkOrigin {
    /// The cut that the child starts from, `None` where all history was lost.
    pub open spec fn cut_at(self) -> Option<ForkPoint> {
        match self {
            Self::Branch { from } => Some(from),
            Self::SucceedsLoss { start: LossStart::At(from), .. } => Some(from),
            Self::SucceedsLoss { start: LossStart::Empty, .. } => None,
        }
    }

    /// Whether this origin leads to the history of `database`.
    pub open spec fn continues(self, database: DatabaseId) -> bool {
        ||| self matches Self::SucceedsLoss { lost, .. } && lost == database
        ||| self.cut_at() matches Some(point) && point.cut.basis.database == database
    }

    /// The origin of an import from `lost` at `version` and `time`, which no filter narrows.
    pub open spec fn imports(self, lost: Seq<u8>, version: u64, time: i64) -> bool {
        self matches Self::SucceedsLoss { lost: source, start: LossStart::At(point) }
            && source.0@ == lost && point.cut.basis.database == source && point.cut.basis.version.0 == version
            && point.cut.system_time.0 == time && point.filter is None
    }
}

/// An import has one origin.
proof fn one_import(one: ForkOrigin, other: ForkOrigin, lost: Seq<u8>, version: u64, time: i64)
    requires one.imports(lost, version, time), other.imports(lost, version, time),
    ensures one == other,
{
    if let (ForkOrigin::SucceedsLoss { lost: a, .. }, ForkOrigin::SucceedsLoss { lost: b, .. }) = (one, other) {
        assert(a.0 =~= b.0);
    }
}

impl ForkedBirth {
    pub closed spec fn import(self) -> Option<Imported> {
        match self.start {
            ForkStart::Imported(cut) => Some(cut),
            ForkStart::Ordinary { .. } => None,
        }
    }

    pub closed spec fn signs(self) -> BirthTerms { self.terms }

    pub closed spec fn bears(self, child: DatabaseId) -> bool {
        match self.start {
            ForkStart::Ordinary { child: own, .. } => own == child,
            ForkStart::Imported(cut) => cut.identity().1 == child.0@,
        }
    }

    pub closed spec fn comes_from(self, origin: ForkOrigin) -> bool {
        match self.start {
            ForkStart::Ordinary { origin: own, .. } => own == origin,
            ForkStart::Imported(cut) => origin.imports(cut.identity().2, cut.identity().3, cut.identity().4),
        }
    }

    pub proof fn bears_one(self, child: DatabaseId, other: DatabaseId)
        requires self.bears(child), self.bears(other),
        ensures child == other,
    {
        assert(child.0 =~= other.0);
    }

    pub proof fn comes_from_one(self, origin: ForkOrigin, other: ForkOrigin)
        requires self.comes_from(origin), self.comes_from(other),
        ensures origin == other,
    {
        if let ForkStart::Imported(cut) = self.start {
            one_import(origin, other, cut.identity().2, cut.identity().3, cut.identity().4);
        }
    }

    pub proof fn a_branch_imports_nothing(self, origin: ForkOrigin)
        requires self.comes_from(origin),
        ensures origin is Branch ==> self.import() is None,
    {}
}

impl Birth {
    pub open spec fn names(self, child: DatabaseId) -> bool {
        match self {
            Self::Created { database, .. } => database == child,
            Self::Forked(fork) => fork.bears(child),
        }
    }

    pub open spec fn signs(self) -> BirthTerms {
        match self {
            Self::Created { terms, .. } => terms,
            Self::Forked(fork) => fork.signs(),
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkedBirth {
    /// Refuses a child that would continue its own history, by the database that was lost or by the one that the cut names.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == !origin.continues(child),
        out matches Ok(fork) ==> fork.bears(child) && fork.comes_from(origin) && fork.signs() == terms && fork.import() is None,
    ))]
    pub fn new(child: DatabaseId, origin: ForkOrigin, terms: BirthTerms) -> Result<Self> {
        let of_the_lost = match origin {
            ForkOrigin::Branch { .. } => false,
            ForkOrigin::SucceedsLoss { lost, .. } => child.same(lost),
        };
        let of_the_cut = match origin.point() {
            Some(point) => child.same(point.cut.basis.database),
            None => false,
        };
        if of_the_lost || of_the_cut { return Err(super::own_history()); }
        Ok(Self { start: ForkStart::Ordinary { child, origin }, terms })
    }

    /// The birth of a child from the surviving history of a lost database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (root@ != [0u8; 32usize]@ && point.filter is None && point.cut.basis.version.0 > 0
            && point.cut.basis.database.0@ == lost.0@ && child.0@ != lost.0@),
        out matches Ok(fork) ==> {
            &&& fork.bears(child) && fork.signs() == terms
            &&& fork.comes_from(ForkOrigin::SucceedsLoss { lost, start: LossStart::At(point) })
            &&& fork.import() matches Some(cut) && cut.identity()
                == (root@, child.0@, lost.0@, point.cut.basis.version.0, point.cut.system_time.0)
        },
    ))]
    pub fn imported(
        child: DatabaseId, lost: DatabaseId, point: ForkPoint, root: [u8; 32], terms: BirthTerms,
    ) -> Result<Self> {
        let checked = imported::checked(
            root, child.0, lost.0, point.cut.basis.database_id(), point.cut.basis.version.0,
            point.cut.system_time.0, point.filter.is_some(),
        );
        match checked {
            Ok(cut) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(point.cut.basis.database.0 =~= lost.0); }
                Ok(Self { start: ForkStart::Imported(cut), terms })
            }
            Err(imported::Invalid::Cut) => Err(super::unfit_import()),
            Err(imported::Invalid::SelfFork) => Err(super::own_history()),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signs()))]
    pub fn terms(self) -> BirthTerms { self.terms }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.import()))]
    pub fn import_cut(self) -> Option<Imported> {
        match self.start {
            ForkStart::Imported(cut) => Some(cut),
            ForkStart::Ordinary { .. } => None,
        }
    }

    /// Only catalog-free imports start at physical one with the surviving version as offset.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.import() matches Some(cut) && position == 1 && place.one_line()
            && place.offset as int == cut.identity().3 as int),
        out is Some ==> out == self.import(),
    ))]
    pub fn open_import(self, position: u64, place: LinePlace) -> Option<Imported> {
        self.import_cut()?.placed(position, place.home, place.offset, place.ordinal)
    }

    /// Whether the birth of an ordinary child stands first in the child's own log, on a line above every version that the
    /// child inherits. The root that it is born on can cover more than the selected cut, and then the line starts higher.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|origin: ForkOrigin| #[trigger] self.comes_from(origin) ==> out == (self.import() is None && position == 1
            && place.one_line() && match origin.cut_at() {
                Some(point) => place.offset as int >= point.cut.basis.version.0 as int,
                None => place.offset == 0,
            }),
    ))]
    pub fn opens_line(self, position: u64, place: LinePlace) -> bool {
        if self.import_cut().is_some() || position != 1 || place.ordinal != 0 || place.offset < 0
            || !place.home
        {
            return false;
        }
        match self.point() {
            Some(point) => place.offset as u64 >= point.cut.basis.version.0,
            None => place.offset == 0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.import() is Some),
        out matches Some(root) ==> (self.import() matches Some(cut) && root@ == cut.identity().0),
    ))]
    pub fn imported_root(self) -> Option<[u8; 32]> {
        let (root, _, _, _, _) = self.import_cut()?.fields();
        Some(root)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.bears(out)))]
    pub fn child(self) -> DatabaseId {
        match self.start {
            ForkStart::Ordinary { child, .. } => child,
            ForkStart::Imported(cut) => {
                let (_, child, _, _, _) = cut.fields();
                DatabaseId(child)
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.comes_from(out)))]
    pub fn origin(self) -> ForkOrigin {
        match self.start {
            ForkStart::Ordinary { origin, .. } => origin,
            ForkStart::Imported(cut) => {
                let (_, _, lost, version, time) = cut.fields();
                let cut = TimedCut { basis: Cut::new(lost, version), system_time: Timestamp(time) };
                ForkOrigin::SucceedsLoss {
                    lost: DatabaseId(lost), start: LossStart::At(ForkPoint { cut, filter: None }),
                }
            }
        }
    }

    /// The cut that the child starts from.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|origin: ForkOrigin| #[trigger] self.comes_from(origin) ==> out == origin.cut_at(),
    ))]
    pub fn point(self) -> Option<ForkPoint> {
        let from = self.origin();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|origin: ForkOrigin| #[trigger] self.comes_from(origin) implies from == origin by {
                self.comes_from_one(from, origin);
            }
        }
        from.point()
    }

    /// The cut of the live parent that the child branched from. A successor of a loss has no live parent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|origin: ForkOrigin| #[trigger] self.comes_from(origin)
            ==> out == (match origin { ForkOrigin::Branch { from } => Some(from), _ => None }),
    ))]
    pub fn branch(self) -> Option<ForkPoint> {
        let from = self.origin();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|origin: ForkOrigin| #[trigger] self.comes_from(origin) implies from == origin by {
                self.comes_from_one(from, origin);
            }
        }
        match from {
            ForkOrigin::Branch { from } => Some(from),
            ForkOrigin::SucceedsLoss { .. } => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Birth {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.names(out)))]
    pub fn database(self) -> DatabaseId {
        match self {
            Self::Created { database, .. } => database,
            Self::Forked(fork) => fork.child(),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is None) == (self is Forked),
        out matches Some(named) ==> self.names(named.0) && (self matches Self::Created { writer_epoch, .. } && writer_epoch == named.1),
    ))]
    pub fn created(self) -> Option<(DatabaseId, WriterEpoch)> {
        match self {
            Self::Created { database, writer_epoch, .. } => Some((database, writer_epoch)),
            Self::Forked(_) => None,
        }
    }

    /// The lineage policy this birth signs. No immutable lineage is forked or succeeded, so a fork is always mutable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Immutable ==> (self matches Self::Created { lineage_policy, .. } && lineage_policy is Immutable),
        self matches Self::Created { lineage_policy, .. } ==> out == lineage_policy,
    ))]
    pub fn lineage_policy(self) -> LineagePolicy {
        match self {
            Self::Created { lineage_policy, .. } => lineage_policy,
            Self::Forked(_) => LineagePolicy::Mutable,
        }
    }

    /// The statement and the audience digest this birth signs. No later operation changes either.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signs()))]
    pub fn terms(self) -> BirthTerms {
        match self {
            Self::Created { terms, .. } => terms,
            Self::Forked(fork) => fork.terms(),
        }
    }

    /// What the creator stated, which RTDB never interprets.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signs().statement))]
    pub fn statement(self) -> BirthStatement { self.terms().statement }

    /// The digest of whom the database admits ([`super::Audience::digest`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.signs().audience))]
    pub fn audience(self) -> AudienceDigest { self.terms().audience }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self is Forked),
        out matches Some(fork) ==> self == Birth::Forked(fork),
    ))]
    pub fn forked(self) -> Option<ForkedBirth> {
        match self {
            Self::Created { .. } => None,
            Self::Forked(fork) => Some(fork),
        }
    }

    /// The filter that the birth signs, which only a fork at a cut can have.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self is Created ==> out is None,
        self matches Birth::Forked(fork) ==> forall|origin: ForkOrigin| #[trigger] fork.comes_from(origin)
            ==> out == (match origin.cut_at() { Some(point) => point.filter, None => None }),
    ))]
    pub fn filter_digest(self) -> Option<FilterDigest> {
        match self {
            Self::Created { .. } => None,
            Self::Forked(fork) => match fork.point() {
                Some(point) => point.filter,
                None => None,
            },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkPoint {
    /// The time of the cut, `None` where the parent had made no decision yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is None) == (self.cut.system_time.0 == i64::MIN),
        out matches Some(time) ==> time == self.cut.system_time.0,
    ))]
    pub fn time_micros(self) -> Option<i64> {
        if self.cut.system_time.0 == i64::MIN { None } else { Some(self.cut.system_time.0) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkOrigin {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.cut_at()))]
    pub fn point(self) -> Option<ForkPoint> {
        match self {
            Self::Branch { from } => Some(from),
            Self::SucceedsLoss { start: LossStart::At(from), .. } => Some(from),
            Self::SucceedsLoss { start: LossStart::Empty, .. } => None,
        }
    }
}
