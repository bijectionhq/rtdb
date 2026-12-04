//! Birth names carry the database name and declared-loss lineage.

use rtdb_types::{Result, tenant_access::TenantAccess};
use serde::{Deserialize, Serialize};

use super::retry::RetryId;
use super::{Db, Tagged, cas_at, component, read_at};
use crate::directory::{Cell, Pool};
use super::route::Tier;
use crate::directory::store::{ConditionalStore, Put, Tag};

const NAMED_FORMAT: u32 = 3;

/// `named/<cell>/<db>`: the name a database was born under, written by the control plane when it plans a create or a
/// fork, and when a restore's kept fork or a declared loss's successor is born. A hint, like a route (T9): the
/// adapter's lifecycle API names databases by id, and resolves the id through this record to a name whose
/// `name/<pool>/<name>` it then reads; only that name record says whether the name still binds the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRecord {
    pub name: String,
    pub feed_key: Vec<u8>,
    /// The declared loss of this database, recorded before the seal that decides it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<LossRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioned: Option<Provisioned>,
    /// For a loss successor, the lost database whose `loss` names it: a declaration retried once the name binds this
    /// database finds the loss to complete through it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds: Option<Db>,
}

impl NamedRecord {
    pub fn new(name: impl Into<String>) -> Self { Self { name: name.into(), feed_key: Vec::new(), loss: None, provisioned: None, succeeds: None } }
}

/// A caller-reserved database and the decision that owns its birth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provisioned {
    pub owner: RetryId,
    pub request: String,
    pub pool: Pool,
    pub tier: Tier,
    pub history: uuid::Uuid,
    pub access: TenantAccess,
    pub is_fork: bool,
}

/// A declared loss: the successor that continues the history, and the prefix the lost database and the successor
/// share, fixed by the successor's birth root before the seal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossRecord {
    pub successor: Db,
    pub surviving: SurvivingCut,
    pub stage: LossStage,
}

/// Whether the `End{successor, lost}` that decides a [`LossRecord`] is known to be sealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossStage {
    /// Recorded before the seal, which may or may not have happened.
    Pending,
    /// The seal happened, and the name moved to the successor.
    Decided,
}

/// The highest commit position a lost database and its successor share, and the system time of its last batch at or
/// below it. Position zero is the empty prefix, with no time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SurvivingCut {
    pub position: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_micros: Option<i64>,
}

pub struct NamedRegisters<'a> {
    pub(super) store: &'a dyn ConditionalStore,
}

impl NamedRegisters<'_> {
    pub fn named_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("named/{cell}/{db}"))
    }

    /// The name `db` was born under, as the control plane recorded it.
    pub async fn named(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<NamedRecord>>> {
        read_at(self.store, &Self::named_key(cell, db)?, NAMED_FORMAT).await
    }

    pub async fn admits(&self, cell: &Cell, db: Db, principal: Option<&str>) -> Result<bool> {
        Ok(self.named(cell, db).await?.and_then(|named| named.value.provisioned)
            .is_none_or(|provisioned| provisioned.access.admits(principal)))
    }

    /// The control plane's CAS on `named/<cell>/<db>` (absent `observed`: create-only).
    pub async fn put_named(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &NamedRecord) -> Result<Put> {
        component("name", &record.name)?;
        let key = Self::named_key(cell, db)?;
        let mut record = record.clone();
        if record.feed_key.is_empty() {
            record.feed_key = db.0.as_bytes().to_vec();
        }
        if record.feed_key.len() > rtdb_types::feed_key::MAX_FEED_KEY {
            return Err(rtdb_types::Anomaly::incorrect("rtdb.multi/feed-key", "The feed key is too long"));
        }
        if let Some(expected) = observed {
            let Some(current) = self.named(cell, db).await? else { return Ok(Put::Conflict) };
            if &current.tag != expected { return Ok(Put::Conflict); }
            if current.value.feed_key != record.feed_key {
                return Err(rtdb_types::Anomaly::incorrect("rtdb.multi/feed-key", "The birth feed key is immutable"));
            }
        }
        cas_at(self.store, &key, observed, &record, NAMED_FORMAT).await
    }

    /// Deletes `db`'s `named/` record: a loss successor whose declaration was refused, which no name ever bound.
    pub async fn forget_named(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::named_key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[test]
    fn the_birth_record_before_feed_keys_is_refused() {
        let old = br#"{"format":2,"value":{"name":"orders"}}"#;
        assert_eq!(super::super::decode_at::<NamedRecord>(NAMED_FORMAT, old).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn the_birth_feed_key_cannot_change() {
        let registers = registers();
        let cell = Cell::new("c");
        let records = registers.named_records();
        let db = db(1);
        records.put_named(&cell, db, None, &NamedRecord::new("orders")).await.unwrap();
        let mut observed = records.named(&cell, db).await.unwrap().unwrap();
        assert_eq!(observed.value.feed_key, db.0.as_bytes());
        observed.value.feed_key = vec![3];
        assert_eq!(records.put_named(&cell, db, Some(&observed.tag), &observed.value).await.unwrap_err().code, "rtdb.multi/feed-key");
    }

    #[tokio::test]
    async fn a_named_record_is_created_once_and_carries_a_loss() {
        let registers = registers();
        let cell = Cell::new("c");
        registers.named_records().put_named(&cell, db(1), None, &NamedRecord::new("orders")).await.unwrap().applied().unwrap();
        assert_eq!(registers.named_records().put_named(&cell, db(1), None, &NamedRecord::new("other")).await.unwrap(), Put::Conflict);
        let observed = registers.named_records().named(&cell, db(1)).await.unwrap().unwrap();
        let loss = LossRecord { successor: db(2), surviving: SurvivingCut { position: 7, time_micros: Some(70) }, stage: LossStage::Decided };
        let lost = NamedRecord { loss: Some(loss), ..observed.value.clone() };
        registers.named_records().put_named(&cell, db(1), Some(&observed.tag), &lost).await.unwrap().applied().unwrap();
        assert_eq!(registers.named_records().named(&cell, db(1)).await.unwrap().unwrap().value, lost);
    }
}
