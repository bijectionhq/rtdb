//! The two authenticated indexes of owners retired by a composed successor.

use std::collections::BTreeSet;

use rtdb_fold_persisted::SuccessorLineage;
use rtdb_unit_store::{
    crypt::lineage::LineageIndex, errors::{LINEAGE_MANIFEST, LINEAGE_MANIFEST_FORMAT},
    passthrough::{framed, unframed}, unit_store::UnitStore,
};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const FORMAT: u8 = 6;
const LOST_OWNERS: &str = "lost-owners";
const RETIRED_OWNERS: &str = "retired-owners";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LostOwner {
    pub(crate) lost: Uuid,
    pub(crate) successor: Uuid,
    pub(crate) cut: u64,
}

pub(crate) struct LossLineage;

fn malformed() -> Anomaly {
    Anomaly::from_code(LINEAGE_MANIFEST, "A retired owner's manifest disagrees with its lineage")
}

async fn read(index: &LineageIndex<'_>, member: Uuid) -> Result<LostOwner> {
    let bytes = index.read(member).await?;
    let body = unframed(&bytes, FORMAT, LINEAGE_MANIFEST_FORMAT, "A lost home's retired owner")?;
    serde_json::from_slice(body).map_err(|_| malformed())
}

#[async_trait::async_trait]
impl SuccessorLineage for LossLineage {
    async fn register_retirements(
        &self, store: &UnitStore, lost: Uuid, successor: Uuid, cut: Version, owners: BTreeSet<Uuid>,
    ) -> Result<()> {
        let body = serde_json::to_vec(&LostOwner { lost, successor, cut: cut.0 }).map_err(|_| malformed())?;
        let retirements = LineageIndex::new(store, successor, RETIRED_OWNERS);
        for owner in owners {
            if owner != lost && owner != successor {
                LineageIndex::new(store, owner, LOST_OWNERS).put(successor, framed(FORMAT, &body)).await?;
                retirements.put(owner, framed(FORMAT, &body)).await?;
            }
        }
        Ok(())
    }

    async fn retired_members(&self, store: &UnitStore, successor: Uuid, lost: Uuid) -> Result<Vec<Uuid>> {
        Ok(retired_owners_of(store, successor, lost).await?.into_iter().map(|(owner, _)| owner).collect())
    }
}

pub(crate) async fn retired_owners_of(store: &UnitStore, successor: Uuid, lost: Uuid) -> Result<Vec<(Uuid, LostOwner)>> {
    let index = LineageIndex::new(store, successor, RETIRED_OWNERS);
    let mut retired = Vec::new();
    for owner in index.members().await? {
        let record = read(&index, owner).await?;
        if record.successor != successor || record.lost != lost || owner == lost || owner == successor
            || read(&LineageIndex::new(store, owner, LOST_OWNERS), successor).await? != record
        {
            return Err(malformed());
        }
        retired.push((owner, record));
    }
    Ok(retired)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn retirement_keeps_exact_format_six_and_refuses_a_missing_reciprocal_record() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let [lost, successor, owner, missing] = [1, 2, 3, 4].map(Uuid::from_u128);
        let owners = BTreeSet::from([lost, successor, owner]);
        LossLineage.register_retirements(&store, lost, successor, Version(30), owners.clone()).await?;
        LossLineage.register_retirements(&store, lost, successor, Version(30), owners).await?;
        let retired = LineageIndex::new(&store, successor, RETIRED_OWNERS);
        let reciprocal = LineageIndex::new(&store, owner, LOST_OWNERS);
        let json = br#"{"lost":"00000000-0000-0000-0000-000000000001","successor":"00000000-0000-0000-0000-000000000002","cut":30}"#;
        assert_eq!(retired.read(owner).await?, framed(6, json));
        assert_eq!(reciprocal.read(successor).await?, framed(6, json));
        assert_eq!(LossLineage.retired_members(&store, successor, lost).await?, vec![owner]);
        assert!(LossLineage.retired_members(&store, lost, successor).await?.is_empty());
        assert_eq!(LossLineage.retired_members(&store, successor, missing).await.unwrap_err().code, LINEAGE_MANIFEST);

        retired.put(missing, framed(6, json)).await?;
        assert!(LossLineage.retired_members(&store, successor, lost).await.is_err());
        Ok(())
    }
}
