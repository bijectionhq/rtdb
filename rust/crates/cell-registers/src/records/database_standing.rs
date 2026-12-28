//! Cell-owned lifecycle state. A stale observation cannot edit the standing,
//! including when the same service state has since been restored.
use rtdb_cell_records::records::ControlFamily;
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, Register, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::ControlRecords;
use crate::standing::{Standing, StandingEvent, StandingRefusal, TerminalDecision};

#[path = "database_standing_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_standing_step;
use database_standing_step as step;

/// A retry must resume the same order if the backend did not answer.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossIntent {
    pub successor: Db,
    pub through: u64,
    pub writer_epoch: u64,
    #[serde(with = "crate::byte_text")]
    pub order: Vec<u8>,
}

impl LossIntent {
    /// The one end that the reserved loss leads to.
    fn end(&self) -> StandingEvent {
        StandingEvent::End(TerminalDecision::Lost { successor: self.successor.0, end_position: self.through })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandingRecord {
    database: Db,
    loss: Option<LossIntent>,
    revision: u64,
    #[serde(with = "crate::byte_text")]
    birth: Option<Vec<u8>>,
    #[serde(with = "crate::byte_text")]
    body: Vec<u8>,
}

impl StandingRecord {
    pub fn loss(&self) -> Option<&LossIntent> { self.loss.as_ref() }
    pub fn birth(&self) -> Option<&[u8]> { self.birth.as_deref() }
    pub fn revision(&self) -> u64 { self.revision }
    pub fn standing(&self) -> Result<Standing> { Standing::decode(&self.body) }

    fn next(&self, event: StandingEvent) -> Result<Self> {
        let names = self.loss.as_ref().is_some_and(|intent| event == intent.end());
        let declares_loss = matches!(&event, StandingEvent::End(TerminalDecision::Lost { .. }));
        if !step::takes(self.loss.is_some(), names, declares_loss) { return Err(pending_loss()); }
        let revision = step::next_revision(self.revision).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::LOG_EXHAUSTED, "The standing revision is exhausted")
        })?;
        let next = self.standing()?.step(event).map_err(StandingRefusal::into_anomaly)?;
        Ok(Self { database: self.database, loss: self.loss.clone(), birth: self.birth.clone(), revision, body: next.encode()?.to_vec() })
    }
}

fn pending_loss() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_BUSY, "A declared loss requires its original order")
}

fn key(cell: &Cell, db: Db) -> Result<RegisterKey> {
    ControlFamily::DatabaseStanding.key(cell.as_str(), &[&db.to_string()])
}

impl ControlRecords {
    fn standings(&self) -> Register<StandingRecord> {
        self.store.family(ControlFamily::DatabaseStanding.declaration())
    }

    pub async fn create_standing(&self, cell: &Cell, db: Db, birth: Option<Vec<u8>>, initial: &Standing) -> Result<CasOutcome> {
        let record = StandingRecord { database: db, loss: None, birth, revision: 1, body: initial.encode()?.to_vec() };
        self.standings().create(&key(cell, db)?, &record).await
    }

    pub async fn read_standing(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<StandingRecord>>> {
        let observed = self.standings().read(&key(cell, db)?).await?;
        if let Some(record) = &observed {
            if !step::is_addressed(record.value.database == db, record.value.revision) {
                return Err(Anomaly::from_code(crate::errors::STANDING_STEP, "Misdirected or unnumbered standing"));
            }
            record.value.standing()?;
        }
        Ok(observed)
    }

    /// Reserve the exact order before sending the irreversible declaration.
    /// Keep the standing revision unchanged until the backend confirms the cut.
    pub async fn reserve_loss(
        &self, cell: &Cell, prior: &Tagged<StandingRecord>, intent: LossIntent,
    ) -> Result<CasOutcome> {
        if !step::may_reserve(prior.value.loss.is_some(), intent.order.len(), intent.successor == prior.value.database) {
            return Err(pending_loss());
        }
        let mut next = prior.value.clone();
        let end = intent.end();
        next.loss = Some(intent);
        next.next(end)?;
        let key = key(cell, next.database)?;
        let expected = Expected::at(&key, Some(&prior.tag))?;
        self.standings().cas(expected, &next).await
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
    async fn a_reserved_loss_blocks_competing_decisions_across_a_restart() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let db = Db(Uuid::from_u128(1));
        let cell = Cell::new("one");
        records.create_standing(&cell, db, None, &Standing::default()).await.unwrap();
        let first = records.read_standing(&cell, db).await.unwrap().unwrap();
        let intent = LossIntent { successor: Db(Uuid::from_u128(2)), through: 9, writer_epoch: 7, order: vec![1] };
        assert!(records.reserve_loss(&cell, &first, intent.clone()).await.unwrap().applied().is_some());
        assert_eq!(records.reserve_loss(&cell, &first, intent.clone()).await.unwrap(), CasOutcome::Conflict);
        let reopened = registers.control_records();
        let pending = reopened.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!(pending.value.loss(), Some(&intent));
        let loss = |end_position| StandingEvent::End(TerminalDecision::Lost { successor: intent.successor.0, end_position });
        assert!(reopened.change_standing(&cell, &pending, loss(8)).await.is_err());
        assert!(reopened.change_standing(&cell, &pending, StandingEvent::End(TerminalDecision::Dropped { end_position: 9 })).await.is_err());
        assert!(reopened.change_standing(&cell, &pending, loss(9)).await.unwrap().applied().is_some());
        let sealed = reopened.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!(sealed.value.revision(), 2);
        assert!(sealed.value.standing().unwrap().is_ended());
        assert_eq!(sealed.value.loss(), Some(&intent));
    }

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
