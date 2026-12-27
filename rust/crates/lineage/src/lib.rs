//! The parent snapshot of a database, including the cut and catalog it inherited.
#![forbid(unsafe_code)]

use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// How a database was born of its parent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Birth {
    /// A fork of the parent's publication at position `at`, read as of `as_of` when its cut was a time.
    Fork { at: u64, as_of: Option<i64> },
    /// A bitemporal fork of the parent's publication at position `at`, capped at `(valid_time, as_of)`.
    BitemporalFork { at: u64, as_of: Option<i64>, valid_time: i64 },
    /// The parent's declared-loss successor.
    DeclaredLoss,
}

impl Birth {
    pub const fn fork(at: u64, as_of: Option<i64>, valid_time: Option<i64>) -> Self {
        match valid_time {
            Some(valid_time) => Self::BitemporalFork { at, as_of, valid_time },
            None => Self::Fork { at, as_of },
        }
    }

    pub const fn fork_at(self) -> Option<u64> {
        match self {
            Self::Fork { at, .. } | Self::BitemporalFork { at, .. } => Some(at),
            Self::DeclaredLoss => None,
        }
    }

    pub const fn as_of(self) -> Option<i64> {
        match self {
            Self::Fork { as_of, .. } | Self::BitemporalFork { as_of, .. } => as_of,
            Self::DeclaredLoss => None,
        }
    }

    pub const fn valid_time(self) -> Option<i64> {
        match self {
            Self::BitemporalFork { valid_time, .. } => Some(valid_time),
            Self::Fork { .. } | Self::DeclaredLoss => None,
        }
    }
}

/// A published root: the owner of its catalog, its log position and the digest of its top page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRoot {
    pub owner: Uuid,
    pub at: u64,
    pub digest: [u8; 32],
}

/// Which rows a database had when it was born. An erase of its family judges it by this.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Inherits {
    /// The recorded birth does not say, so nothing proves the database.
    #[default]
    Unstated,
    /// None: the successor of a lost database that never published a root.
    Nothing,
    /// Those of a published root: the one it reads, or the one that its own catalog was projected from.
    Root(NamedRoot),
}

/// The roots that a database was born on, kept with its birth after its birth object and its parent are gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BornOn {
    pub source: Inherits,
    /// The catalog of another database that the child reads until it publishes a root of its own.
    pub borrowed: Option<NamedRoot>,
}

/// The database one was born of, and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parent {
    pub database: Uuid,
    pub birth: Birth,
    /// The last version inherited from this parent, kept with the birth after either root retires.
    pub source_through: u64,
    /// The keeper-witnessed upper bound at birth, where one was recorded.
    pub t_birth_hi: Option<Timestamp>,
    pub born_on: BornOn,
}

impl Parent {
    /// Whether `other` is the same birth. A retry may witness another time, and it changes nothing else.
    pub fn is_birth(self, other: Self) -> bool { Self { t_birth_hi: other.t_birth_hi, ..self } == other }
}
