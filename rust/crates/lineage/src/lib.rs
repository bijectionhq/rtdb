//! The parent snapshot of a database, including the cut and catalog it inherited.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_scalar::timestamp::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lib_w47_step;
pub use lib_w47_step::Birth;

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
    pub fn is_birth(self, other: Self) -> bool {
        let Self { database, birth, source_through, t_birth_hi: _, born_on } = self;
        lib_w47_step::same_birth(
            database == other.database, birth == other.birth, source_through, other.source_through, born_on == other.born_on,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{Birth, BornOn, Inherits, Parent, Timestamp, Uuid};

    #[test]
    fn only_the_keeper_witness_can_change_on_a_birth_retry() {
        let parent = Parent {
            database: Uuid::nil(),
            birth: Birth::fork(7, Some(11), Some(13)),
            source_through: 5,
            t_birth_hi: None,
            born_on: BornOn::default(),
        };
        let retry = Parent { t_birth_hi: Some(Timestamp(17)), ..parent };
        assert!(parent.is_birth(retry));
        assert!(retry.is_birth(parent));
        assert!(!parent.is_birth(Parent { database: Uuid::from_u128(1), ..retry }));
        assert!(!parent.is_birth(Parent { birth: Birth::fork(8, Some(11), Some(13)), ..retry }));
        assert!(!parent.is_birth(Parent { birth: Birth::fork(7, Some(12), Some(13)), ..retry }));
        assert!(!parent.is_birth(Parent { birth: Birth::fork(7, None, Some(13)), ..retry }));
        assert!(!parent.is_birth(Parent { birth: Birth::fork(7, Some(11), Some(14)), ..retry }));
        assert!(!parent.is_birth(Parent { birth: Birth::fork(7, Some(11), None), ..retry }));
        assert!(!parent.is_birth(Parent { birth: Birth::DeclaredLoss, ..retry }));
        assert!(!parent.is_birth(Parent { source_through: 6, ..retry }));
        assert!(!parent.is_birth(Parent { born_on: BornOn { source: Inherits::Nothing, borrowed: None }, ..retry }));
    }
}
