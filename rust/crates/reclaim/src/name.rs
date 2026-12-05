use std::collections::BTreeSet;

pub use rtdb_types::kernel::{Digest, DatabaseId, Name, Src};
use {rtdb_value::timestamp::Timestamp, rtdb_types::kernel::Coord};

pub type Position = u64;
pub type Epoch = u64;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SourcePosition(pub(crate) u128);

impl SourcePosition {
    pub const FIRST: Self = Self(0);

    pub fn from_parts(time: i64, ordinal: u64) -> Self {
        let ordered_time = (time as u64) ^ (1 << 63);
        Self((u128::from(ordered_time) << 64) | u128::from(ordinal))
    }

    pub fn parts(self) -> (i64, u64) {
        let ordered_time = (self.0 >> 64) as u64;
        (((ordered_time ^ (1 << 63)) as i64), self.0 as u64)
    }

    pub(crate) fn next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }
}

impl From<Coord> for SourcePosition {
    fn from(coord: Coord) -> Self {
        Self::from_parts(coord.t.0, coord.ord)
    }
}

impl From<SourcePosition> for Coord {
    fn from(position: SourcePosition) -> Self {
        let (time, ord) = position.parts();
        Self {
            t: Timestamp(time),
            ord,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Owner {
    Session(DatabaseId),
    Hold(u128),
    Fork(DatabaseId),
    Recovery(u128),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct RootId(pub u128);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cuts {
    first: Position,
    last: Option<Position>,
}

impl Cuts {
    pub fn point(cut: Position) -> Self {
        Self {
            first: cut,
            last: Some(cut),
        }
    }

    pub fn range(first: Position, last: Position) -> Option<Self> {
        (first <= last).then_some(Self {
            first,
            last: Some(last),
        })
    }

    pub fn suffix(first: Position) -> Self {
        Self { first, last: None }
    }

    pub fn first(self) -> Position {
        self.first
    }

    pub fn last(self) -> Option<Position> {
        self.last
    }

    pub fn covers(self, cut: Position) -> bool {
        self.first <= cut && self.last.is_none_or(|last| cut <= last)
    }

    pub(crate) fn clip(self, first: Position) -> Option<Self> {
        let first = crate::decision::clip_first(self.first, first);
        self.last
            .is_none_or(|last| first <= last)
            .then_some(Self { first, ..self })
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Target {
    pub names: BTreeSet<Name>,
    pub cuts: Option<Cuts>,
    pub from: Option<Position>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reason {
    Released,
    SessionExpired,
    HoldExpired,
    Erased(Position),
    Disposed,
    Floor,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Refusal {
    Ended(Reason),
    Retired(Name),
    Reused(Name),
    ReusedRoot(RootId),
    BelowFloor { floor: Position },
    BeyondHead { head: Position },
    UnknownHistoryFloor,
    InvalidDisposal,
    UnknownRecovery,
    LastRecoveryRoot,
    ForkNeedsRetarget(RootId),
    WrongProducer(Name),
    WrongKeyDomain,
    InvalidTarget,
    InvalidEdge(Name),
    InvalidGrant,
    ClosureConflict(Name),
    RegressedHead,
    NotInstalled { current: Option<Epoch> },
}
