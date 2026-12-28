//! What the lost regions of an imported fork family still owe its erases: each holds its own copies until an operator's
//! statement that its storage is destroyed is on record here, under a signature that the reading node checks.
//!
//! The host registers the trust root that judges the signature (`UnitStore::with_statement_roots`). This module names no
//! signer: it reads checked statements only, and a store without a root ends no wait.

use std::collections::BTreeMap;

use rtdb_recovery_proof::replaced::ReplacedRegion;
use rtdb_unit_store::birth_records::{region_destruction, replaced_regions};
use rtdb_erase_ledger::purge::DestroyedLostRegion;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Every lost region of one family, oldest first in each list. Both are empty for a family founded in this storage domain.
#[derive(Debug, Default)]
pub(crate) struct LostRegions {
    pub(crate) outstanding: Vec<ReplacedRegion>,
    pub(crate) destroyed: Vec<DestroyedLostRegion>,
}

impl LostRegions {
    /// Read afresh, since a statement can be recorded at any time and is never withdrawn.
    pub(crate) async fn read(store: &UnitStore, database: Uuid) -> Result<Self> {
        let mut regions = Self::default();
        for lost in replaced_regions(store, database).await?.iter() {
            match region_destruction(store, lost).await? {
                None => regions.outstanding.push(lost.clone()),
                Some(recorded) => {
                    let statement = serde_json::to_vec(recorded.statement().signed())
                        .map_err(|error| Anomaly::from_code(crate::errors::ERASE_JOB, format!("A region's destruction statement has no bytes: {error}")))?;
                    regions.destroyed.push(DestroyedLostRegion {
                        cell: lost.cell().to_owned(),
                        region: lost.region().to_owned(),
                        loss: lost.loss().into_bytes(),
                        recorded_at: recorded.recorded_at(),
                        statement: Sha256::digest(statement).into(),
                    });
                }
            }
        }
        Ok(regions)
    }
}

/// Each region with an undestroyed loss, with the time of its earliest certified cut.
pub(super) fn outstanding_since(outstanding: Vec<ReplacedRegion>) -> BTreeMap<String, Timestamp> {
    let mut regions = BTreeMap::new();
    for lost in outstanding {
        let since = regions.entry(lost.region().to_owned()).or_insert(lost.since());
        *since = Timestamp(super::settlement_step::earliest_loss(since.0, lost.since().0));
    }
    regions
}
