//! Database and table policy values. No credential decoding or issuer selection.
use rtdb_domain::{names::{CellName, PoolName}, scope::{DecisionScope, ScopeFilter, RowWrites}};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::key_range::{KeyRange, MAX_KEY_RANGE_BYTES}};
use rtdb_crypto::KeyDigest;
use serde::{Deserialize, Serialize};
use crate::{access::{Access, RoleRights}, rights::{Right, RightSet}};

pub const MAX_TOKEN_BYTES: usize = 2048;
pub const MAX_COVERAGE_RANGES: usize = 16;

impl RightSet {
    pub fn reader_scope(self) -> ScopeFilter {
        if self.contains(Right::Read) { ScopeFilter::Database } else { ScopeFilter::Denied }
    }

    pub fn decision_visibility(self) -> DecisionScope {
        self.reader_scope().for_decision()
            .with_row_writes(if self.contains(Right::Write) { RowWrites::Given } else { RowWrites::Refused })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Coverage {
    /// Every database of the cell, in whichever of its pools serves it, and every pool-wide target.
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    Cell,
    KeyRanges { ranges: Vec<KeyRange> },
    Database { id: [u8; 16], birth_key: Vec<u8> },
}

impl Coverage {
    pub fn valid(&self) -> bool {
        match self {
            Self::Cell => true,
            Self::KeyRanges { ranges } => !ranges.is_empty() && ranges.len() <= MAX_COVERAGE_RANGES,
            Self::Database { id, birth_key } => *id != [0; 16] && !birth_key.is_empty()
                && birth_key.len() <= MAX_KEY_RANGE_BYTES,
        }
    }

    pub(crate) fn reach(&self) -> crate::access::Reach {
        match self {
            Self::Cell => crate::access::Reach::Cell,
            Self::KeyRanges { .. } => crate::access::Reach::Range,
            Self::Database { .. } => crate::access::Reach::Database,
        }
    }

    pub fn admits(&self, target: AccessTarget<'_>) -> bool {
        match (self, target) {
            (Self::Cell, _) => true,
            (Self::KeyRanges { ranges }, AccessTarget::Feed(asked)) =>
                asked.iter().all(|key| ranges.iter().any(|range| range.covers(key))),
            (Self::KeyRanges { ranges }, AccessTarget::Database { birth_key, .. } | AccessTarget::FeedOf { birth_key, .. }) =>
                ranges.iter().any(|range| range.contains(birth_key)),
            (Self::Database { id, birth_key, .. }, AccessTarget::Database { id: asked, birth_key: key, .. }
                | AccessTarget::FeedOf { id: asked, birth_key: key }) =>
                *id == asked && birth_key == key,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AccessTarget<'a> {
    /// A pool-wide act at the pool that serves it.
    Pool,
    /// A cell-wide read any pool of the cell serves: the cell's route register and its journal, which name every
    /// database of the cell. Only whole-cell coverage admits it.
    Cell,
    Feed(&'a [KeyRange]),
    Database { id: [u8; 16], birth_key: &'a [u8] },
    /// One database's changes delivered by a pool feed: covered as the database is, admitted to feed rights.
    FeedOf { id: [u8; 16], birth_key: &'a [u8] },
}

/// A separate ceiling on logical serving pools, independent of database and feed coverage.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PoolCeiling {
    #[serde(deserialize_with = "rtdb_storage_encoding::bare_variant::alone")]
    CellWide,
    Pools { pools: NonemptyPools },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Vec<PoolName>", into = "Vec<PoolName>")]
pub struct NonemptyPools(Vec<PoolName>);

impl TryFrom<Vec<PoolName>> for NonemptyPools {
    type Error = Anomaly;

    fn try_from(mut pools: Vec<PoolName>) -> Result<Self> {
        pools.sort_unstable();
        if pools.is_empty() || !pools.is_sorted_by(|left, right| left < right) {
            return Err(crate::session::invalid_grant());
        }
        Ok(Self(pools))
    }
}

impl NonemptyPools {
    pub fn names(&self) -> &[PoolName] { &self.0 }
}

impl From<NonemptyPools> for Vec<PoolName> {
    fn from(pools: NonemptyPools) -> Self { pools.0 }
}

impl PoolCeiling {
    pub fn only(pool: PoolName) -> Self {
        Self::Pools { pools: NonemptyPools(vec![pool]) }
    }

    pub fn admits(&self, pool: &PoolName) -> bool {
        match self {
            Self::CellWide => true,
            Self::Pools { pools } => pools.0.contains(pool),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseRole {
    pub cell: CellName,
    pub subject_key: KeyDigest,
    pub pool_ceiling: PoolCeiling,
    pub coverage: Coverage,
    pub rights: RightSet,
    pub expires_at: Timestamp,
    /// Optional lifecycle permissions issued by the cell.
    pub access: Option<Access>,
}

impl DatabaseRole {

    /// The database rights subject to the database birth policy
    /// when evaluating a database role.
    pub(crate) fn held(&self, gated: RightSet) -> RoleRights {
        RoleRights { signed: self.rights, access: self.access, gated }
    }
}
