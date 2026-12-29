//! Database and table policy values. No credential decoding or issuer selection.
use rtdb_domain::{names::{CellName, PoolName}, scope::{DecisionScope, ScopeFilter, RowWrites}};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_crypto::KeyDigest;
use serde::{Deserialize, Serialize};
use crate::{access::Access, rights::{Right, RightSet}};

pub const MAX_TOKEN_BYTES: usize = 2048;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coverage;
pub use coverage::{AccessTarget, Coverage, MAX_COVERAGE_RANGES};

pub(crate) fn invalid_grant() -> Anomaly {
    Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The database role does not admit this operation")
}


impl RightSet {
    pub fn reader_scope(self) -> ScopeFilter {
        if self.contains(Right::Read) { ScopeFilter::Database } else { ScopeFilter::Denied }
    }

    pub fn decision_visibility(self) -> DecisionScope {
        self.reader_scope().for_decision()
            .with_row_writes(if self.contains(Right::Write) { RowWrites::Given } else { RowWrites::Refused })
    }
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
        if !coverage::pool_set_valid(pools.len(), pools.is_sorted_by(|left, right| left < right)) {
            return Err(invalid_grant());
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
        coverage::pool_allowed(match self {
            Self::CellWide => None,
            Self::Pools { pools } => Some(pools.0.contains(pool)),
        })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::access_step::Reach;
    use rtdb_storage_encoding::key_range::KeyRange;

    #[test]
    fn only_a_database_grant_reaches_one_database_and_both_feeds_use_feed_rights() {
        assert_eq!(Coverage::Cell.reach(), Reach::Cell);
        assert_eq!(Coverage::KeyRanges { ranges: vec![KeyRange::bounded(vec![1], vec![4]).unwrap()] }.reach(), Reach::Range);
        assert_eq!(Coverage::Database { id: [1; 16], birth_key: vec![2] }.reach(), Reach::Database);
        assert!(AccessTarget::Feed(&[]).is_feed());
        assert!(AccessTarget::FeedOf { id: [1; 16], birth_key: &[2] }.is_feed());
        assert!(!AccessTarget::Database { id: [1; 16], birth_key: &[2] }.is_feed());
        assert!(!AccessTarget::Pool.is_feed());
        assert!(!AccessTarget::Cell.is_feed());
    }

    #[test]
    fn each_feed_range_needs_a_single_covering_range() {
        let range = |start, end| KeyRange::bounded(vec![start], vec![end]).unwrap();
        let coverage = Coverage::KeyRanges { ranges: vec![range(1, 4), range(4, 8)] };
        assert!(coverage.admits(AccessTarget::Feed(&[])));
        assert!(coverage.admits(AccessTarget::Feed(&[range(2, 4), range(4, 7)])));
        assert!(!coverage.admits(AccessTarget::Feed(&[range(2, 4), range(3, 5)])));
        assert!(coverage.admits(AccessTarget::FeedOf { id: [1; 16], birth_key: &[4] }));
        assert!(!coverage.admits(AccessTarget::Database { id: [1; 16], birth_key: &[8] }));
    }

    #[test]
    fn disposal_uses_only_the_id_but_reads_require_the_exact_birth() {
        let coverage = Coverage::Database { id: [1; 16], birth_key: vec![2] };
        assert!(coverage.valid());
        assert!(coverage.may_cover_database([1; 16]));
        assert!(!coverage.may_cover_database([2; 16]));
        assert!(coverage.admits(AccessTarget::Database { id: [1; 16], birth_key: &[2] }));
        assert!(!coverage.admits(AccessTarget::FeedOf { id: [1; 16], birth_key: &[3] }));
        assert!(!coverage.admits(AccessTarget::Feed(&[])));
    }
}
