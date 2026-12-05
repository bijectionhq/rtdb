use rtdb_value::error::{Anomaly, AnomalyCategory, Result, WRITER_QUARANTINED};
use serde::{Deserialize, Serialize};

use super::{Db, Tagged, cas, component, read};
use crate::directory::{Cell, RegisterObjects};
use crate::PutOutcome;

/// Evidence for the first reported equivocation of a database. The byte strings use Logkeeper's canonical codecs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineRecord {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
    pub status: QuarantineStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuarantineStatus {
    Pending,
    Verified(QuarantineBound),
    Accepted { bound: QuarantineBound, successor: [u8; 16] },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineBound {
    pub through: u64,
    pub seal: Vec<u8>,
}

impl QuarantineRecord {
    pub fn active(&self) -> bool {
        !matches!(self.status, QuarantineStatus::Accepted { .. })
    }
}

pub fn quarantined(db: Db) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, WRITER_QUARANTINED,
        format!("Database {db} is quarantined after a writer equivocation"))
}

pub struct QuarantineRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl QuarantineRegisters<'_> {
    fn key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("quarantine/{cell}/{db}"))
    }

    pub async fn quarantine(&self, cell: &Cell, db: Db) -> Result<Option<QuarantineRecord>> {
        Ok(self.observe(cell, db).await?.map(|record| record.value))
    }

    pub async fn observe(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<QuarantineRecord>>> {
        read(self.store, &Self::key(cell, db)?).await
    }

    pub async fn require_clear(&self, cell: &Cell, db: Db) -> Result<()> {
        if self.quarantine(cell, db).await?.is_some_and(|record| record.active()) {
            return Err(quarantined(db));
        }
        Ok(())
    }

    pub async fn record(&self, cell: &Cell, db: Db, incident: &QuarantineRecord) -> Result<()> {
        let key = Self::key(cell, db)?;
        for _ in 0..4 {
            let current = read::<QuarantineRecord>(self.store, &key).await?;
            if current.as_ref().is_some_and(|current| current.value.active() || current.value.genesis == incident.genesis) {
                return Ok(());
            }
            if let PutOutcome::Applied(_) = cas(self.store, &key, current.as_ref().map(|current| &current.tag), incident).await? {
                return Ok(());
            }
        }
        Err(quarantined(db))
    }

    pub async fn advance(
        &self, cell: &Cell, db: Db, current: &Tagged<QuarantineRecord>, status: QuarantineStatus,
    ) -> Result<PutOutcome> {
        cas(self.store, &Self::key(cell, db)?, Some(&current.tag), &QuarantineRecord { status, ..current.value.clone() }).await
    }

    pub async fn forget(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn quarantine_keeps_the_first_incident_and_refuses_a_later_attempt() {
        let registers = registers();
        let cell = Cell::new("cell");
        let quarantines = registers.quarantines();
        let incident = QuarantineRecord { genesis: vec![1], held: Some(vec![2]), sent: vec![3], status: QuarantineStatus::Pending };
        quarantines.require_clear(&cell, db(1)).await.unwrap();
        quarantines.record(&cell, db(1), &incident).await.unwrap();
        quarantines.record(&cell, db(1), &QuarantineRecord { held: None, ..incident.clone() }).await.unwrap();
        assert_eq!(quarantines.quarantine(&cell, db(1)).await.unwrap(), Some(incident));
        assert_eq!(quarantines.require_clear(&cell, db(1)).await.unwrap_err().code, WRITER_QUARANTINED);
        quarantines.require_clear(&cell, db(2)).await.unwrap();
    }

    #[tokio::test]
    async fn an_accepted_incident_cannot_be_reopened_by_the_same_segment() {
        let registers = registers();
        let cell = Cell::new("cell");
        let quarantines = registers.quarantines();
        let incident = QuarantineRecord { genesis: vec![1], held: Some(vec![2]), sent: vec![3], status: QuarantineStatus::Pending };
        quarantines.record(&cell, db(1), &incident).await.unwrap();
        let current = quarantines.observe(&cell, db(1)).await.unwrap().unwrap();
        let bound = QuarantineBound { through: 3, seal: vec![2] };
        let status = QuarantineStatus::Accepted { bound, successor: [4; 16] };
        assert!(matches!(quarantines.advance(&cell, db(1), &current, status.clone()).await.unwrap(), PutOutcome::Applied(_)));
        quarantines.record(&cell, db(1), &incident).await.unwrap();
        assert_eq!(quarantines.quarantine(&cell, db(1)).await.unwrap().unwrap().status, status);
        quarantines.require_clear(&cell, db(1)).await.unwrap();
        quarantines.record(&cell, db(1), &QuarantineRecord { genesis: vec![4], ..incident }).await.unwrap();
        assert_eq!(quarantines.require_clear(&cell, db(1)).await.unwrap_err().code, WRITER_QUARANTINED);
    }

    #[test]
    fn a_quarantine_with_an_unknown_register_format_is_refused() {
        let bytes = br#"{"format":0,"value":{"genesis":[1],"held":null,"sent":[2]}}"#;
        let refused = super::super::decode::<QuarantineRecord>(bytes).unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_quarantine_without_a_resolution_state_is_refused() {
        let bytes = br#"{"format":1,"value":{"genesis":[1],"held":null,"sent":[2]}}"#;
        let refused = super::super::decode::<QuarantineRecord>(bytes).unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/codec");
    }
}
