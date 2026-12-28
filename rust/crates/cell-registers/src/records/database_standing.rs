//! Cell-owned lifecycle state. A stale observation cannot edit the standing,
//! including when the same service state has since been restored.
use rtdb_cell_records::records::ControlFamily;
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, Register, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::ControlRecords;
use crate::standing::{Standing, StandingEvent, StandingRefusal};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandingRecord {
    database: Db,
    revision: u64,
    #[serde(with = "crate::byte_text")]
    birth: Option<Vec<u8>>,
    #[serde(with = "crate::byte_text")]
    body: Vec<u8>,
}

impl StandingRecord {
    pub fn birth(&self) -> Option<&[u8]> { self.birth.as_deref() }
    pub fn revision(&self) -> u64 { self.revision }
    pub fn standing(&self) -> Result<Standing> { Standing::decode(&self.body) }

    fn next(&self, event: StandingEvent) -> Result<Self> {
        let revision = self.revision.checked_add(1).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::LOG_EXHAUSTED, "The standing revision is exhausted")
        })?;
        let next = self.standing()?.step(event).map_err(StandingRefusal::into_anomaly)?;
        Ok(Self { database: self.database, birth: self.birth.clone(), revision, body: next.encode()?.to_vec() })
    }
}

fn key(cell: &Cell, db: Db) -> Result<RegisterKey> {
    ControlFamily::DatabaseStanding.key(cell.as_str(), &[&db.to_string()])
}

impl ControlRecords {
    fn standings(&self) -> Register<StandingRecord> {
        self.store.family(ControlFamily::DatabaseStanding.declaration())
    }

    pub async fn create_standing(&self, cell: &Cell, db: Db, birth: Option<Vec<u8>>, initial: &Standing) -> Result<CasOutcome> {
        let record = StandingRecord { database: db, birth, revision: 1, body: initial.encode()?.to_vec() };
        self.standings().create(&key(cell, db)?, &record).await
    }

    pub async fn read_standing(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<StandingRecord>>> {
        let observed = self.standings().read(&key(cell, db)?).await?;
        if let Some(record) = &observed {
            if record.value.database != db || record.value.revision == 0 {
                return Err(Anomaly::from_code(crate::errors::STANDING_STEP, "Misdirected or unnumbered standing"));
            }
            record.value.standing()?;
        }
        Ok(observed)
    }

    pub async fn change_standing(
        &self, cell: &Cell, prior: &Tagged<StandingRecord>, event: StandingEvent,
    ) -> Result<CasOutcome> {
        let key = key(cell, prior.value.database)?;
        let expected = Expected::at(&key, Some(&prior.tag))?;
        let next = prior.value.next(event)?;
        self.standings().cas(expected, &next).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{registers::Registers, standing::TerminalDecision};
    use uuid::Uuid;

    #[tokio::test]
    async fn a_prior_revision_cannot_replace_the_terminal_decision() {
        let records = Registers::in_memory().control_records();
        let db = Db(Uuid::from_u128(1));
        let cell = Cell::new("one");
        assert!(records.read_standing(&cell, db).await.unwrap().is_none());
        let created = records.create_standing(&cell, db, None, &Standing::default()).await.unwrap();
        assert!(matches!(created, CasOutcome::Applied(_)));
        let first = records.read_standing(&cell, db).await.unwrap().unwrap();
        let drop_at = |end_position| StandingEvent::End(TerminalDecision::Dropped { end_position });
        assert!(matches!(records.change_standing(&cell, &first, drop_at(8)).await.unwrap(), CasOutcome::Applied(_)));
        assert!(matches!(records.change_standing(&cell, &first, drop_at(9)).await.unwrap(), CasOutcome::Conflict));
        let end = records.read_standing(&cell, db).await.unwrap().unwrap().value;
        assert_eq!(end.revision(), 2);
        assert_eq!(end.standing().unwrap(), Standing::Ended(TerminalDecision::Dropped { end_position: 8 }));
    }
}
