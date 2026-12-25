//! The control process's storage-pool requests during declared fence-register loss.

use logkeeper_contract::Lsn;
use rtdb_typed::fence::{FenceIssuer, FenceLineage, FenceNamespace};
use rtdb_value::coord::DatabaseId;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const SCAN_PAGE: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FenceRecoveryRequest {
    Drain { database: DatabaseId, epoch: u64, namespace: FenceNamespace, rebuild: Uuid },
    Resume { database: DatabaseId, epoch: u64, namespace: FenceNamespace, rebuild: Uuid },
    SealAbsent { database: DatabaseId, epoch: u64 },
    Ledger { database: DatabaseId, namespace: FenceNamespace, through: Lsn, after: Option<DatabaseId> },
    /// The answer was read at `through` or above.
    Directory { database: DatabaseId, namespace: FenceNamespace, through: Lsn, after: Option<DatabaseId> },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StampScan {
    pub(crate) issuer: FenceIssuer,
    pub(crate) sealed_below: FenceLineage,
    pub(crate) sealed_ids: Vec<DatabaseId>,
    pub(crate) next: Option<DatabaseId>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LedgerScan {
    pub(crate) through: Lsn,
    pub(crate) floor: Option<FenceIssuer>,
    pub(crate) stamp: Option<StampScan>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FenceRecoveryAnswer {
    Through(Lsn),
    Resumed,
    Ledger(LedgerScan),
    Directory { through: Lsn, ledgers: Vec<DatabaseId>, next: Option<DatabaseId> },
}
