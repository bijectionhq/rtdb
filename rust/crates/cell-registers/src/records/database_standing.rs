//! Cell-owned lifecycle state. A stale observation cannot edit the standing,
//! including when the same service state has since been restored.
use rtdb_cell_records::records::ControlFamily;
use rtdb_register_schema::register::RegisterKey;
use rtdb_log::Generation;
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, NodeId, Register, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use rtdb_domain::time::TimeWindow;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::timestamp::Timestamp;

use super::{ControlRecords, last_restore::{CommittedRestore, LastRestore}, retained_history::{RecordedFloor, RetainedHistory}};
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

/// The node that opened the writer of one log generation. The log alone decides who may append. This names whom to ask or to
/// succeed, and only while the log is still on that generation.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeatedWriter {
    pub node: NodeId,
    /// The key that the node advertises to its peers.
    #[serde(with = "crate::byte_text")]
    pub key: [u8; 32],
    epoch: u64,
    #[serde(with = "crate::byte_text")]
    generation: Vec<u8>,
}

impl SeatedWriter {
    pub fn new(node: NodeId, key: [u8; 32], generation: Generation) -> Self {
        Self { node, key, epoch: generation.epoch().0, generation: generation.bytes().to_vec() }
    }

    pub fn epoch(&self) -> u64 { self.epoch }

    /// Whether this node opened the writer that the log is on at `generation`.
    pub fn holds(&self, generation: Generation) -> bool {
        step::same_generation(self.epoch, generation.epoch().0, self.generation == generation.bytes())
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
    retained: RetainedHistory,
    restore: LastRestore,
    /// `None` until a writer opens, and once it parked.
    seat: Option<SeatedWriter>,
    #[serde(with = "crate::byte_text")]
    body: Vec<u8>,
}

/// One change of the retained history.
#[derive(Clone, Copy, Debug)]
pub enum RetentionEdit {
    /// `image_through` is the end of the installed image of a parked database.
    Raise { floor: RecordedFloor, image_through: Option<Lsn> },
    Collect { candidate: u64, now: TimeWindow, lease_end: Timestamp },
    Stamp { namespace: [u8; 32] },
}

/// What an edit of the retained history, the last restore or the seat did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recorded {
    /// The record stated it before.
    Stands,
    Written(CasOutcome),
}

impl StandingRecord {
    pub fn loss(&self) -> Option<&LossIntent> { self.loss.as_ref() }
    pub fn birth(&self) -> Option<&[u8]> { self.birth.as_deref() }
    pub fn revision(&self) -> u64 { self.revision }
    pub fn standing(&self) -> Result<Standing> { Standing::decode(&self.body) }
    pub fn retained(&self) -> &RetainedHistory { &self.retained }
    pub fn last_restore(&self) -> &LastRestore { &self.restore }

    /// The writer of the log generation that was read, where this record names it.
    pub fn writer_of(&self, generation: Generation) -> Option<&SeatedWriter> {
        self.seat.as_ref().filter(|seat| seat.holds(generation))
    }

    /// The record with the writer `seat`, or `None` where it has it. An ended database has no writer, and an older generation
    /// never replaces a newer one.
    fn seated(&self, seat: SeatedWriter) -> Result<Option<Self>> {
        if self.seat.as_ref() == Some(&seat) { return Ok(None); }
        if !step::may_seat(self.standing()?.is_ended(), self.seat.as_ref().map(SeatedWriter::epoch), seat.epoch()) {
            return Err(rtdb_log::StorageRefusal::Fenced.anomaly());
        }
        self.with_seat(Some(seat)).map(Some)
    }

    /// The record without the writer of `parked`, or `None` where it names another one or none.
    fn vacated(&self, parked: Generation) -> Result<Option<Self>> {
        if self.writer_of(parked).is_none() { return Ok(None); }
        self.with_seat(None).map(Some)
    }

    fn with_seat(&self, seat: Option<SeatedWriter>) -> Result<Self> {
        if self.loss.is_some() { return Err(pending_loss()); }
        Ok(Self { seat, revision: self.following()?, ..self.clone() })
    }

    fn following(&self) -> Result<u64> {
        step::next_revision(self.revision).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::LOG_EXHAUSTED, "The standing revision is exhausted")
        })
    }

    /// The record after `edit`, or `None` where it changes nothing. A reserved loss fixed the revision that it ends.
    fn retaining(&self, edit: RetentionEdit) -> Result<Option<Self>> {
        let ended = self.standing()?.is_ended();
        let next = match edit {
            RetentionEdit::Raise { floor, image_through } => self.retained.raised(floor, ended, image_through),
            RetentionEdit::Collect { candidate, now, lease_end } => self.retained.collected(candidate, now, lease_end),
            RetentionEdit::Stamp { namespace } => self.retained.stamped(namespace),
        }?;
        let Some(retained) = next else { return Ok(None) };
        if self.loss.is_some() { return Err(pending_loss()); }
        Ok(Some(Self { retained, revision: self.following()?, ..self.clone() }))
    }

    /// The record with the section `restore`, or `None` where nothing changed.
    fn with_restore(&self, restore: Option<LastRestore>) -> Result<Option<Self>> {
        let Some(restore) = restore else { return Ok(None) };
        if self.loss.is_some() { return Err(pending_loss()); }
        Ok(Some(Self { restore, revision: self.following()?, ..self.clone() }))
    }

    fn next(&self, event: StandingEvent) -> Result<Self> {
        let names = self.loss.as_ref().is_some_and(|intent| event == intent.end());
        let declares_loss = matches!(&event, StandingEvent::End(TerminalDecision::Lost { .. }));
        if !step::takes(self.loss.is_some(), names, declares_loss) { return Err(pending_loss()); }
        let revision = self.following()?;
        let next = self.standing()?.step(event).map_err(StandingRefusal::into_anomaly)?;
        Ok(Self { revision, body: next.encode()?.to_vec(), ..self.clone() })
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
        let record = StandingRecord {
            database: db, loss: None, birth, retained: RetainedHistory::default(), restore: LastRestore::default(), seat: None, revision: 1, body: initial.encode()?.to_vec(),
        };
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

    /// Records what the log of the database or a finished collection pass decided about its history.
    pub async fn retain(&self, cell: &Cell, prior: &Tagged<StandingRecord>, edit: RetentionEdit) -> Result<Recorded> {
        self.record(cell, prior, prior.value.retaining(edit)?).await
    }

    /// Records a restore whose frame the log holds. A later one stands.
    pub async fn record_restore(&self, cell: &Cell, prior: &Tagged<StandingRecord>, restore: CommittedRestore) -> Result<Recorded> {
        let next = prior.value.restore.projected(restore, prior.value.standing()?.is_ended())?;
        self.record(cell, prior, prior.value.with_restore(next)?).await
    }

    /// Records that nobody commits the restore of `retry` any more.
    pub async fn give_up_restore(&self, cell: &Cell, prior: &Tagged<StandingRecord>, retry: [u8; 32]) -> Result<Recorded> {
        let next = prior.value.restore.without(retry, prior.value.standing()?.is_ended())?;
        self.record(cell, prior, prior.value.with_restore(next)?).await
    }

    /// Records the writer that opened. Only its holder may call this.
    pub async fn seat_writer(&self, cell: &Cell, prior: &Tagged<StandingRecord>, seat: SeatedWriter) -> Result<Recorded> {
        self.record(cell, prior, prior.value.seated(seat)?).await
    }

    /// Records that the writer of `parked` ended. The record of a later writer stands.
    pub async fn vacate_writer(&self, cell: &Cell, prior: &Tagged<StandingRecord>, parked: Generation) -> Result<Recorded> {
        self.record(cell, prior, prior.value.vacated(parked)?).await
    }

    async fn record(&self, cell: &Cell, prior: &Tagged<StandingRecord>, next: Option<StandingRecord>) -> Result<Recorded> {
        let Some(next) = next else { return Ok(Recorded::Stands) };
        let key = key(cell, next.database)?;
        let expected = Expected::at(&key, Some(&prior.tag))?;
        Ok(Recorded::Written(self.standings().cas(expected, &next).await?))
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

    #[tokio::test]
    async fn a_floor_is_kept_across_lifecycle_changes_and_a_stale_reader_cannot_write_it() {
        let records = Registers::in_memory().control_records();
        let db = Db(Uuid::from_u128(1));
        let cell = Cell::new("one");
        records.create_standing(&cell, db, None, &Standing::default()).await.unwrap();
        let first = records.read_standing(&cell, db).await.unwrap().unwrap();
        let floor = RecordedFloor { position: 4, time_micros: Some(7), frame: Some(9) };
        let raise = RetentionEdit::Raise { floor, image_through: None };
        assert!(matches!(records.retain(&cell, &first, raise).await.unwrap(), Recorded::Written(CasOutcome::Applied(_))));
        assert_eq!(records.retain(&cell, &first, raise).await.unwrap(), Recorded::Written(CasOutcome::Conflict));
        let raised = records.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!((raised.value.revision(), raised.value.retained().floor), (2, floor));
        assert_eq!(records.retain(&cell, &raised, raise).await.unwrap(), Recorded::Stands);
        let dropped = StandingEvent::End(TerminalDecision::Dropped { end_position: 9 });
        records.change_standing(&cell, &raised, dropped).await.unwrap();
        let ended = records.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!(ended.value.retained().floor, floor);
        let higher = RetentionEdit::Raise { floor: RecordedFloor { position: 5, ..floor }, image_through: None };
        assert!(records.retain(&cell, &ended, higher).await.is_err());
    }
}
