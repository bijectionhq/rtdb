//! Birth names carry the database name and declared-loss lineage.

use std::collections::BTreeSet;

use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use super::{retry::RetryId, terminal::TerminalCut};
use super::{Db, Tagged, cas_at, component, read_at};
use crate::directory::{Cell, Pool};
use crate::directory::RegisterObjects;
use crate::{PutOutcome, Tag};


const NAMED_FORMAT: u32 = 7;
const FORK_DISPOSITION_FORMAT: u32 = 1;

/// `named/<cell>/<db>`: a database's birth name and reservation, and the operator's declarations of loss.
/// Readers resolve the name through the route and confirm its binding in the pool's name register.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_source: Option<ForkSource>,
    /// For a loss successor, the lost database whose `loss` names it: a declaration retried once the name binds this
    /// database finds the loss to complete through it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds: Option<Db>,
}

impl NamedRecord {
    pub fn new(name: impl Into<String>) -> Self { Self { name: name.into(), feed_key: Vec::new(), loss: None, provisioned: None, fork_source: None, succeeds: None } }
}

/// A caller-reserved database and the decision that owns its birth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provisioned {
    pub owner: RetryId,
    pub request: String,
    pub pool: Pool,
    pub access: TenantAccess,
    pub is_fork: bool,
}

/// A reserved fork's first attachment in the pool named in its reservation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkName {
    pub name: String,
    pub principals: BTreeSet<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkSource {
    pub parent: Db,
    pub cut: TerminalCut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkDiscard {
    pub reservation: [u8; 32],
    pub decision: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiscardedBirth {
    Sealed(Vec<u8>),
    EndedBeforeSeal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkDiscardFence {
    Unborn(Vec<u8>),
    Born { head_version: u64, position: u64, unreadable_by_micros: i64, birth: DiscardedBirth },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ForkDisposition {
    Attaching { binding: ForkName },
    Attached { binding: ForkName, writer_epoch: u64 },
    Discarding { order: ForkDiscard, fence: Option<ForkDiscardFence> },
    Discarded { order: ForkDiscard, fence: ForkDiscardFence },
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
    pub(super) store: &'a RegisterObjects,
}

impl NamedRegisters<'_> {
    pub fn named_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("named/{cell}/{db}"))
    }

    /// The birth record before applying any fork attachment.
    pub async fn named(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<NamedRecord>>> {
        read_at(self.store, &Self::named_key(cell, db)?, NAMED_FORMAT).await
    }

    pub async fn binding(&self, cell: &Cell, db: Db) -> Result<Option<NamedRecord>> {
        let Some(mut named) = self.named(cell, db).await?.map(|named| named.value) else { return Ok(None) };
        if let Some(reservation) = named.provisioned.as_mut()
            && reservation.is_fork && reservation.access == TenantAccess::Hidden
            && let Some(disposition) = self.fork_disposition(&reservation.pool, db).await?
        {
            match disposition.value {
                ForkDisposition::Attaching { binding } | ForkDisposition::Attached { binding, .. } => {
                    named.name = binding.name;
                    reservation.access = TenantAccess::Granted { principals: binding.principals };
                }
                ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => {}
            }
        }
        Ok(Some(named))
    }

    fn fork_disposition_key(pool: &Pool, db: Db) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("fork-disposition/{pool}/{db}"))
    }

    pub async fn fork_disposition(&self, pool: &Pool, db: Db) -> Result<Option<Tagged<ForkDisposition>>> {
        read_at(self.store, &Self::fork_disposition_key(pool, db)?, FORK_DISPOSITION_FORMAT).await
    }

    pub async fn put_fork_disposition(&self, pool: &Pool, db: Db, prior: Option<&Tag>, disposition: &ForkDisposition) -> Result<PutOutcome> {
        cas_at(self.store, &Self::fork_disposition_key(pool, db)?, prior, disposition, FORK_DISPOSITION_FORMAT).await
    }

    pub async fn admits(&self, cell: &Cell, db: Db, principal: Option<&str>) -> Result<bool> {
        Ok(self.binding(cell, db).await?.and_then(|named| named.provisioned)
            .is_none_or(|provisioned| provisioned.access.admits(principal)))
    }

    pub async fn create_named(&self, cell: &Cell, db: Db, record: &NamedRecord) -> Result<PutOutcome> {
        self.put_named(cell, db, None, record).await
    }

    /// The operator replaces a birth record to record or resolve a declared loss.
    pub async fn replace_named(&self, cell: &Cell, db: Db, observed: &Tag, record: &NamedRecord) -> Result<PutOutcome> {
        self.put_named(cell, db, Some(observed), record).await
    }

    async fn put_named(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &NamedRecord) -> Result<PutOutcome> {
        component("name", &record.name)?;
        let key = Self::named_key(cell, db)?;
        let mut record = record.clone();
        if record.feed_key.is_empty() {
            record.feed_key = db.0.as_bytes().to_vec();
        }
        if record.feed_key.len() > rtdb_log::feed_key::MAX_FEED_KEY {
            return Err(rtdb_value::error::Anomaly::incorrect("rtdb.multi/feed-key", "The feed key is too long"));
        }
        if let Some(expected) = observed {
            let Some(current) = self.named(cell, db).await? else { return Ok(PutOutcome::Conflict) };
            if &current.tag != expected { return Ok(PutOutcome::Conflict); }
            if current.value.feed_key != record.feed_key {
                return Err(rtdb_value::error::Anomaly::incorrect("rtdb.multi/feed-key", "The birth feed key is immutable"));
            }
        }
        cas_at(self.store, &key, observed, &record, NAMED_FORMAT).await
    }

    pub async fn forget_attached_fork(&self, pool: &Pool, db: Db) -> Result<()> {
        if let Some(record) = self.fork_disposition(pool, db).await?
            && matches!(record.value, ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. })
        {
            self.store.delete_tagged(&Self::fork_disposition_key(pool, db)?, &record.tag).await?;
        }
        Ok(())
    }

    /// The operator deletes the birth record once the database has been disposed of.
    pub async fn forget_named(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::named_key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[test]
    fn a_birth_record_from_before_pool_scoped_attachments_is_refused() {
        let old = br#"{"format":3,"value":{"name":"orders","feed_key":[1]}}"#;
        assert_eq!(super::super::decode_at::<NamedRecord>(NAMED_FORMAT, old).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_named_record_with_the_retired_tier_is_refused() {
        let old = br#"{"format":6,"value":{"name":"orders","feed_key":[1]}}"#;
        assert_eq!(super::super::decode_at::<NamedRecord>(NAMED_FORMAT, old).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_named_record_with_the_retired_history_label_is_refused() {
        let old = br#"{"format":5,"value":{"name":"orders","feed_key":[1]}}"#;
        assert_eq!(super::super::decode_at::<NamedRecord>(NAMED_FORMAT, old).unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_fork_disposition_of_an_unknown_format_is_refused() {
        let future = br#"{"format":2,"value":{"name":"orders","principals":["ada"]}}"#;
        assert_eq!(super::super::decode_at::<ForkDisposition>(FORK_DISPOSITION_FORMAT, future).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn the_birth_feed_key_cannot_change() {
        let registers = registers();
        let cell = Cell::new("c");
        let records = registers.named_records();
        let db = db(1);
        records.create_named(&cell, db, &NamedRecord::new("orders")).await.unwrap();
        let mut observed = records.named(&cell, db).await.unwrap().unwrap();
        assert_eq!(observed.value.feed_key, db.0.as_bytes());
        observed.value.feed_key = vec![3];
        assert_eq!(records.replace_named(&cell, db, &observed.tag, &observed.value).await.unwrap_err().code, "rtdb.multi/feed-key");
    }

    #[tokio::test]
    async fn a_named_record_is_created_once_and_carries_a_loss() {
        let registers = registers();
        let cell = Cell::new("c");
        registers.named_records().create_named(&cell, db(1), &NamedRecord::new("orders")).await.unwrap().applied().unwrap();
        assert_eq!(registers.named_records().create_named(&cell, db(1), &NamedRecord::new("other")).await.unwrap(), PutOutcome::Conflict);
        let observed = registers.named_records().named(&cell, db(1)).await.unwrap().unwrap();
        let loss = LossRecord { successor: db(2), surviving: SurvivingCut { position: 7, time_micros: Some(70) }, stage: LossStage::Decided };
        let lost = NamedRecord { loss: Some(loss), ..observed.value.clone() };
        registers.named_records().replace_named(&cell, db(1), &observed.tag, &lost).await.unwrap().applied().unwrap();
        assert_eq!(registers.named_records().named(&cell, db(1)).await.unwrap().unwrap().value, lost);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum TenantAccess {
    Hidden,
    Granted { principals: BTreeSet<String> },
}

impl TenantAccess {
    pub fn admits(&self, principal: Option<&str>) -> bool {
        matches!(self, Self::Granted { principals } if principal.is_some_and(|principal| principals.contains(principal)))
    }
}

#[cfg(test)]
mod tenant_access_tests {
    use super::*;

    #[test]
    fn provisioned_tenant_access_preserves_the_directory_representation() {
        let wire = r#"{"state":"granted","principals":["ada"]}"#;
        let access = serde_json::from_str::<TenantAccess>(wire).unwrap();
        assert!(access.admits(Some("ada")));
        assert!(!access.admits(Some("bea")));
        assert!(!access.admits(None));
        assert_eq!(serde_json::to_string(&access).unwrap(), wire);
        assert_eq!(serde_json::to_string(&TenantAccess::Hidden).unwrap(), r#"{"state":"hidden"}"#);
    }
}
