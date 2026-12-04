//! Birth names carry the database name and declared-loss lineage.

use rtdb_types::Result;
use serde::{Deserialize, Serialize};

use super::retry::RetryId;
use super::{Db, Tagged, cas, component, read};
use crate::Cell;
use crate::store::{ConditionalStore, Put, Tag};

/// `named/<cell>/<db>`: the name a database was born under, written by the control plane when it plans a create or a
/// fork, and when a restore's kept fork or a declared loss's successor is born. A hint, like a route (T9): the
/// adapter's lifecycle API names databases by id, and resolves the id through this record to a name whose
/// `name/<pool>/<name>` it then reads; only that name record says whether the name still binds the database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRecord {
    pub name: String,
    /// The declared loss of this database, recorded before the seal that decides it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<LossRecord>,
    /// The kept retry record of the fork that made this database, which its drop deletes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_decision: Option<RetryId>,
    /// For a loss successor, the lost database whose `loss` names it: a declaration retried once the name binds this
    /// database finds the loss to complete through it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds: Option<Db>,
    /// The legal deadline of this database's drop, in microseconds, written before the drop acts and kept at the
    /// earliest of its drops' deadlines: what its disposal is paged against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unreadable_by_micros: Option<i64>,
}

impl NamedRecord {
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into(), loss: None, fork_decision: None, succeeds: None, unreadable_by_micros: None }
    }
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
        read(self.store, &Self::named_key(cell, db)?).await
    }

    /// The control plane's CAS on `named/<cell>/<db>` (absent `observed`: create-only).
    pub async fn put_named(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &NamedRecord) -> Result<Put> {
        component("name", &record.name)?;
        cas(self.store, &Self::named_key(cell, db)?, observed, record).await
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
