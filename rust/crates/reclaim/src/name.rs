use std::collections::BTreeSet;

pub type Position = u64;
pub type Epoch = u64;
pub type Digest = [u8; 32];

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Incarnation(pub u128);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Src {
    Source,
    External(u128),
}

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

    pub(crate) fn previous(self) -> Option<Self> {
        self.0.checked_sub(1).map(Self)
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Name {
    Obj(Incarnation, u64),
    Pos(Position),
    Src(Src, SourcePosition),
    Cut(Position),
    Key(Incarnation, u64),
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Owner {
    Session(Incarnation),
    Hold(u128),
    Fork(Incarnation),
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    Ended(Reason),
    Retired(Name),
    Reused(Name),
    ReusedRoot(RootId),
    BelowFloor { floor: Position },
    BeyondHead { head: Position },
    UnknownHistoryFloor,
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
