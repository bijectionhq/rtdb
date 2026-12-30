//! Cell-owned lifecycle state. A stale observation cannot edit the standing,
//! including when the same service state has since been restored.
use rtdb_cell_records::records::ControlFamily;
use rtdb_register_schema::register::RegisterKey;
use rtdb_log::{CommitProof, CommittedPacket, LostCut, ProofKind};
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, NodeId, Pool, Register, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_domain::time::TimeWindow;
use rtdb_storage_encoding::coord::{Lsn, Version, WriterEpoch};
use rtdb_value::timestamp::Timestamp;

use super::{ControlRecords, ending_order::EndingOrder, last_restore::{CommittedRestore, LastRestore}, pending_move::{self, PendingMove, WriterRequest}, retained_history::{RecordedFloor, RetainedHistory}};
use crate::standing::{Standing, StandingEvent, StandingRefusal, TerminalDecision};

#[path = "database_standing_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_standing_step;
use database_standing_step::{self as step, MoveCompletion, Replacement, Retention, StandingKind, WriterBirth};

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

/// The writer that opened the log last and recorded it. The log alone decides who may append. This names whom to ask or to
/// succeed, and only while a writer has the log.
///
/// The epoch at which the writer opened names its tenure. The log gives a new one to every opening. The generation of the log
/// would not do, since a writer takes a new one each time it rolls.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeatedWriter {
    pub node: NodeId,
    /// The key that the node advertises to its peers.
    #[serde(with = "crate::byte_text")]
    pub key: [u8; 32],
    epoch: u64,
    /// The last record of the log as this writer found it. What lies above was written under its epoch.
    opened_at: u64,
}

impl SeatedWriter {
    /// `epoch` is that of the generation which the writer opened.
    pub fn new(node: NodeId, key: [u8; 32], epoch: WriterEpoch, opened_at: Lsn) -> Self {
        Self { node, key, epoch: epoch.0, opened_at: opened_at.0 }
    }

    pub fn epoch(&self) -> u64 { self.epoch }

    pub fn opened_at(&self) -> Lsn { Lsn(self.opened_at) }
}

/// What a writer that opened states of itself. `birth` is the packet with the first record of the log, where this writer
/// appended it. The first one on record stands.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Opening {
    pub seat: SeatedWriter,
    pub birth: Option<CommittedPacket>,
}

impl Opening {
    fn birth_bytes(&self) -> Result<Option<Vec<u8>>> {
        let Some(packet) = &self.birth else { return Ok(None) };
        packet.encode().map(|bytes| Some(bytes.to_vec())).map_err(rtdb_log::StorageRefusal::anomaly)
    }
}

/// What the writer that parked a database says of its last record. The log decides where it is parked, so this counts only
/// while the log is parked at `through` ([`StandingRecord::parked_at`]).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParkedEnd {
    pub through: u64,
    /// The version of the record at `through`, which is what callers are told.
    pub version: Version,
    pub time_micros: Option<i64>,
    /// The last record that masks an earlier one.
    pub last_masking: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StandingRecord {
    database: Db,
    loss: Option<LossIntent>,
    /// What the log gave for the declared loss. It stands exactly where the database ended as lost.
    #[serde(with = "crate::byte_text")]
    loss_proof: Option<Vec<u8>>,
    /// The order that ended the parked database. It stands exactly where the end is a drop or a terminal decision.
    end_order: Option<EndingOrder>,
    revision: u64,
    #[serde(with = "crate::byte_text")]
    birth: Option<Vec<u8>>,
    retained: RetainedHistory,
    restore: LastRestore,
    moving: Option<PendingMove>,
    /// The pool that has the database since its last move ended, whether it was made or refused. `None` before the first one and
    /// while one is pending. A destination can still take the log over after its move ended, and this pool then takes it back.
    home: Option<Pool>,
    /// The epoch of the last writer that had the seat, and zero before the first. It outlives that writer, so no older one
    /// takes the seat after it.
    epoch: u64,
    /// `None` until a writer opens, and once it parked.
    seat: Option<SeatedWriter>,
    /// `None` while a writer has the seat, and before the first one parked.
    parked: Option<ParkedEnd>,
    #[serde(with = "crate::byte_text")]
    body: Vec<u8>,
}

/// One change of what the record says of the history.
#[derive(Clone, Copy, Debug)]
pub enum RetentionEdit {
    /// `image_through` is the end of the installed image of a parked database.
    Raise { floor: RecordedFloor, image_through: Option<Lsn> },
    Collect { candidate: u64, now: TimeWindow, lease_end: Timestamp },
    Stamp { namespace: [u8; 32] },
    /// The log holds the frame of this restore. A later one on record stands.
    Restore(CommittedRestore),
    /// Nobody commits the restore of `retry` any more.
    GiveUpRestore { retry: [u8; 32] },
}

/// What an edit of the retained history, the last restore or the seat did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Recorded {
    /// The record stated it before.
    Stands,
    Written(CasOutcome),
}

impl StandingRecord {
    /// The key of the object that holds the record of `db`, for a reader of the bucket that opens no register store.
    pub fn object_key(cell: &Cell, db: Db) -> Result<rtdb_unit_contract::key::ObjectKey> {
        let mount = rtdb_blob::RegisterSpace::physical_prefix(&rtdb_unit_contract::StorageRoot::root())?;
        Ok(mount.join(&rtdb_unit_contract::key::ObjectKey::new(key(cell, db)?.as_str())?)?)
    }

    /// The record of `db` in the object at [`Self::object_key`].
    pub fn from_object(db: Db, bytes: &[u8]) -> Result<Self> {
        let record: Self = rtdb_store::register::decode_envelope(ControlFamily::DatabaseStanding.declaration().format(), bytes)?;
        record.check(db)?;
        Ok(record)
    }

    /// Refuses a record of another database, and one whose end and evidence disagree.
    fn check(&self, db: Db) -> Result<()> {
        if !step::is_addressed(self.database == db, self.revision) {
            return Err(Anomaly::from_code(crate::errors::STANDING_STEP, "Misdirected or unnumbered standing"));
        }
        let kind = match self.standing()? {
            Standing::Live { .. } => StandingKind::Live,
            Standing::Ended(TerminalDecision::Unborn) => StandingKind::Unborn,
            Standing::Ended(TerminalDecision::Dropped { .. }) => StandingKind::Dropped,
            Standing::Ended(TerminalDecision::Sealed { .. }) => StandingKind::Sealed,
            Standing::Ended(TerminalDecision::Lost { .. }) => StandingKind::Lost,
        };
        if !step::is_evidenced(step::needs(kind), self.loss_proof.is_some(), self.end_order.is_some()) {
            return Err(Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "The end of the standing and its evidence disagree"));
        }
        Ok(())
    }

    pub fn loss(&self) -> Option<&LossIntent> { self.loss.as_ref() }
    /// What proves the declared loss to the log, once the database ended by it.
    pub fn loss_proof(&self) -> Option<CommitProof> {
        self.loss_proof.as_ref().map(|bytes| CommitProof { kind: ProofKind::Loss, bytes: bytes.clone().into() })
    }
    /// The order that ended the database, for a drop or a terminal decision.
    pub fn end_order(&self) -> Option<&EndingOrder> { self.end_order.as_ref() }
    /// The packet with the first record of the log, encoded. `None` until the writer that appended it has the seat.
    pub fn birth(&self) -> Option<&[u8]> { self.birth.as_deref() }
    pub fn revision(&self) -> u64 { self.revision }
    pub fn standing(&self) -> Result<Standing> { Standing::decode(&self.body) }
    /// The epoch of the last writer that had the seat, and zero before the first.
    pub fn last_epoch(&self) -> u64 { self.epoch }
    pub fn retained(&self) -> &RetainedHistory { &self.retained }
    pub fn moving(&self) -> Option<&PendingMove> { self.moving.as_ref() }

    /// The pool that has the database since its last move ended.
    pub fn home(&self) -> Option<&Pool> { self.home.as_ref() }

    /// Refuses whoever has to wait for the move that holds the database.
    pub fn require_not_moving(&self) -> Result<()> {
        if step::move_clear(self.moving.is_some()) { Ok(()) } else { Err(pending_move::moving(self.database)) }
    }

    pub fn last_restore(&self) -> &LastRestore { &self.restore }

    /// What was recorded of the end of a log that was read as parked at `through`. `None` where the writer that parked it
    /// did not live to say so. The parked image tells it then.
    pub fn parked_at(&self, through: Lsn) -> Option<&ParkedEnd> {
        self.parked.as_ref().filter(|end| step::is_parked_at(end.through, through.0))
    }

    /// The writer that has the seat, while a writer has the log. One that opened since and did not take the seat has
    /// acknowledged nothing.
    pub fn seat(&self) -> Option<&SeatedWriter> { self.seat.as_ref() }

    /// Whether a writer that was judged over `judged` may take the seat here: only facts of the history changed since.
    pub fn seats_as(&self, judged: &Self) -> bool {
        step::same_seating_basis(
            self.body == judged.body, self.seat == judged.seat, self.epoch, judged.epoch,
            self.moving == judged.moving, self.home == judged.home, self.loss == judged.loss,
        )
    }

    /// The record with the writer `seat`, or `None` where it has it. An ended database has no writer, and an older one never
    /// replaces a newer one.
    fn seated(&self, opening: &Opening) -> Result<Option<Self>> {
        if self.seat.as_ref() == Some(&opening.seat) { return Ok(None); }
        let request = WriterRequest::Open { resuming: self.standing()?.is_resuming() };
        PendingMove::require_writer(self.database, self.moving.as_ref(), request)?;
        self.with_writer(opening).map(Some)
    }

    /// The record with the writer that a pending Resume waited for. One write seats it and completes the Resume, so the
    /// database never has a writer under an unfinished one.
    fn resumed(&self, opening: &Opening) -> Result<Self> {
        PendingMove::require_writer(self.database, self.moving.as_ref(), WriterRequest::CompleteResume)?;
        let next = self.with_writer(opening)?;
        let completed = StandingEvent::CompleteResume { successor_epoch: opening.seat.epoch(), completion_version: next.revision };
        let standing = self.standing()?.step(completed).map_err(StandingRefusal::into_anomaly)?;
        Ok(Self { body: standing.encode()?.to_vec(), ..next })
    }

    fn with_writer(&self, opening: &Opening) -> Result<Self> {
        let epoch = opening.seat.epoch();
        let birth = match step::writer_birth(self.standing()?.is_ended(), self.epoch, epoch, self.birth.as_ref()) {
            WriterBirth::Fenced => return Err(rtdb_log::StorageRefusal::Fenced.anomaly()),
            WriterBirth::Keep(packet) => Some(packet.clone()),
            WriterBirth::FromOpening => opening.birth_bytes()?,
        };
        Self { epoch, parked: None, birth, ..self.clone() }.with_seat(Some(opening.seat.clone()))
    }

    /// The record without the writer that opened at `parked`, or `None` where it names another one or none.
    fn vacated(&self, parked: WriterEpoch, end: ParkedEnd) -> Result<Option<Self>> {
        if !step::has_seat(self.seat.as_ref().map(SeatedWriter::epoch), parked.0) { return Ok(None); }
        Self { parked: Some(end), ..self.clone() }.with_seat(None).map(Some)
    }

    fn with_seat(&self, seat: Option<SeatedWriter>) -> Result<Self> {
        if !step::takes(self.loss.is_some(), false) { return Err(pending_loss()); }
        Ok(Self { seat, revision: self.following()?, ..self.clone() })
    }

    fn following(&self) -> Result<u64> {
        step::next_revision(self.revision).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::LOG_EXHAUSTED, "The standing revision is exhausted")
        })
    }

    /// Whether `edit` would change nothing here.
    pub fn states(&self, edit: RetentionEdit) -> Result<bool> { self.retaining(edit).map(|next| next.is_none()) }

    /// The record after `edit`, or `None` where it changes nothing. A reserved loss fixed the revision that it ends.
    fn retaining(&self, edit: RetentionEdit) -> Result<Option<Self>> {
        let ended = self.standing()?.is_ended();
        let retained = |retained| Self { retained, ..self.clone() };
        let restore = |restore| Self { restore, ..self.clone() };
        let next = match edit {
            RetentionEdit::Raise { floor, image_through } => self.retained.raised(floor, ended, image_through)?.map(retained),
            RetentionEdit::Collect { candidate, now, lease_end } => self.retained.collected(candidate, now, lease_end)?.map(retained),
            RetentionEdit::Stamp { namespace } => self.retained.stamped(namespace)?.map(retained),
            RetentionEdit::Restore(committed) => self.restore.projected(committed, ended)?.map(restore),
            RetentionEdit::GiveUpRestore { retry } => self.restore.without(retry, ended)?.map(restore),
        };
        match step::retention(next, self.loss.is_some(), self.moving.is_some()) {
            Retention::Stands => Ok(None),
            Retention::Loss => Err(pending_loss()),
            Retention::Moving => Err(pending_move::moving(self.database)),
            Retention::Write(record) => Ok(Some(Self { revision: self.following()?, ..record })),
        }
    }

    fn beginning(&self, next: PendingMove) -> Result<Option<Self>> {
        if !step::takes(self.loss.is_some(), false) { return Err(pending_loss()); }
        let ended = self.standing()?.is_ended();
        if !PendingMove::begins(self.database, self.moving.as_ref(), &next, ended)? { return Ok(None); }
        Ok(Some(Self { moving: Some(next), home: None, seat: None, revision: self.following()?, ..self.clone() }))
    }

    /// The record after the destination made the move `id`, or `None` where no move is recorded.
    fn moved(&self, id: Uuid) -> Result<Option<Self>> {
        let held = self.moving.as_ref().map(|m| (m.id().as_u128(), &m.destination));
        match step::complete_move(held, id.as_u128(), self.loss.is_some()) {
            MoveCompletion::Stands => Ok(None),
            MoveCompletion::Other => Err(pending_move::moving(self.database)),
            MoveCompletion::Loss => Err(pending_loss()),
            MoveCompletion::Install(destination) => {
                let home = Some(destination.clone());
                Ok(Some(Self { moving: None, home, revision: self.following()?, ..self.clone() }))
            }
        }
    }

    fn next(&self, event: StandingEvent) -> Result<Self> {
        if !step::takes(self.loss.is_some(), matches!(&event, StandingEvent::End(_))) { return Err(pending_loss()); }
        self.stepped(event)
    }

    /// The record with `next` in place of the standing. An end has an order or a proof, and takes none of these ways.
    fn restanding(&self, next: &Standing) -> Result<Self> {
        if !step::takes(self.loss.is_some(), false) { return Err(pending_loss()); }
        let current = match self.standing()? {
            Standing::Ended(decision) => Some(decision),
            Standing::Live { .. } => None,
        };
        match step::replace_live(current, next.is_ended()) {
            Replacement::Ended(decision) => Err(StandingRefusal::Ended(decision).into_anomaly()),
            Replacement::NeedsEvidence => Err(StandingRefusal::InvalidState { expected: "a live successor" }.into_anomaly()),
            Replacement::Live => Ok(Self { revision: self.following()?, body: next.encode()?.to_vec(), ..self.clone() }),
        }
    }

    /// The record after the move `id` was refused for good. Its destination is refused its seat then, also where the log went
    /// over to it, and acknowledges nothing. The pool that the database stays in takes the log back.
    fn move_refused(&self, id: Uuid) -> Result<Self> {
        let recorded = self.moving.as_ref().map(PendingMove::id);
        if !step::may_refuse_move(recorded.map(|held| held.as_u128()), id.as_u128()) { return Err(pending_move::moving(self.database)); }
        let next = self.standing()?.step(StandingEvent::RetireMove { id, fenced: recorded }).map_err(StandingRefusal::into_anomaly)?;
        let home = self.moving.as_ref().map(|held| held.source.clone()).or_else(|| self.home.clone());
        Ok(Self { moving: None, home, ..self.restanding(&next)? })
    }

    /// The record of a log that ends at `through` after `order` ended it. A loss ends by its proof.
    fn ended(&self, through: u64, order: EndingOrder) -> Result<Self> {
        if !step::takes(self.loss.is_some(), false) { return Err(pending_loss()); }
        let event = StandingEvent::End(order.decision(through));
        Ok(Self { end_order: Some(order), seat: None, ..self.stepped(event)? })
    }

    /// The record after its reserved loss, which `proof` proves for the log of `database` up to `through`.
    fn lost(&self, database: Uuid, through: u64, proof: &CommitProof) -> Result<Self> {
        let Some(intent) = &self.loss else { return Err(pending_loss()) };
        let same = database == self.database.0;
        if !step::proves_loss(same, through, intent.through, proof.kind == ProofKind::Loss, proof.bytes.len()) {
            return Err(Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "The proof is not of the reserved loss"));
        }
        Ok(Self { loss_proof: Some(proof.bytes.to_vec()), seat: None, ..self.stepped(intent.end())? })
    }

    fn stepped(&self, event: StandingEvent) -> Result<Self> {
        PendingMove::require_event(self.database, self.moving.as_ref(), matches!(&event, StandingEvent::End(_)))?;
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

    pub async fn create_standing(&self, cell: &Cell, db: Db, initial: &Standing) -> Result<CasOutcome> {
        self.create(cell, StandingRecord {
            database: db, loss: None, loss_proof: None, end_order: None, birth: None, retained: RetainedHistory::default(), restore: LastRestore::default(), moving: None, home: None, epoch: 0, seat: None, parked: None, revision: 1, body: initial.encode()?.to_vec(),
        }).await
    }

    async fn create(&self, cell: &Cell, record: StandingRecord) -> Result<CasOutcome> {
        self.standings().create(&key(cell, record.database)?, &record).await
    }

    /// Retires an id that has no record, so that no birth takes it any more. A birth writes its log first and is then
    /// refused its record. [`CasOutcome::Conflict`] where the id has a record.
    pub async fn retire_unborn(&self, cell: &Cell, db: Db) -> Result<CasOutcome> {
        self.create_standing(cell, db, &Standing::Ended(TerminalDecision::Unborn)).await
    }

    pub async fn read_standing(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<StandingRecord>>> {
        let observed = self.standings().read(&key(cell, db)?).await?;
        if let Some(record) = &observed { record.value.check(db)?; }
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
        next.stepped(end)?;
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

    /// Puts `next` in place of the standing that `prior` has. The caller judged the step from the one to the other.
    pub async fn replace_standing(&self, cell: &Cell, prior: &Tagged<StandingRecord>, next: &Standing) -> Result<CasOutcome> {
        let next = prior.value.restanding(next)?;
        let key = key(cell, prior.value.database)?;
        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await
    }

    /// Refuses the move `id` for good, whether it is recorded or not.
    pub async fn refuse_move(&self, cell: &Cell, prior: &Tagged<StandingRecord>, id: Uuid) -> Result<CasOutcome> {
        let next = prior.value.move_refused(id)?;
        let key = key(cell, prior.value.database)?;
        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await
    }

    /// Ends the database at `through`. The caller read `prior` first. Then it read that the log is parked there, or it took the
    /// log over from its writer and read its last record. A writer that opened since has changed the record, or is refused its
    /// seat before it acknowledges anything.
    pub async fn end_at(
        &self, cell: &Cell, prior: &Tagged<StandingRecord>, through: u64, order: EndingOrder,
    ) -> Result<CasOutcome> {
        let next = prior.value.ended(through, order)?;
        let key = key(cell, prior.value.database)?;
        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await
    }

    /// Ends the database by its reserved loss. The caller verified `cut` with the log.
    pub async fn confirm_loss(&self, cell: &Cell, prior: &Tagged<StandingRecord>, cut: &LostCut) -> Result<CasOutcome> {
        let cursor = cut.cursor();
        self.end_lost(cell, prior, cursor.database().uuid(), cursor.through().0, cut.proof()).await
    }

    async fn end_lost(
        &self, cell: &Cell, prior: &Tagged<StandingRecord>, database: Uuid, through: u64, proof: &CommitProof,
    ) -> Result<CasOutcome> {
        let next = prior.value.lost(database, through, proof)?;
        let key = key(cell, prior.value.database)?;
        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await
    }

    /// Records what the log of the database, a finished collection pass or a restore order decided about its history.
    pub async fn retain(&self, cell: &Cell, prior: &Tagged<StandingRecord>, edit: RetentionEdit) -> Result<Recorded> {
        self.record(cell, prior, prior.value.retaining(edit)?).await
    }

    /// Records the writer that opened. Only its holder may call this.
    pub async fn seat_writer(&self, cell: &Cell, prior: &Tagged<StandingRecord>, opening: &Opening) -> Result<Recorded> {
        self.record(cell, prior, prior.value.seated(opening)?).await
    }

    /// Records the writer that opened for the pending Resume, and completes the Resume. Only its holder may call this.
    pub async fn seat_resumed(&self, cell: &Cell, prior: &Tagged<StandingRecord>, opening: &Opening) -> Result<Recorded> {
        self.record(cell, prior, Some(prior.value.resumed(opening)?)).await
    }

    /// Records that the writer that opened at `parked` parked the log at `end`. The record of a later writer stands.
    pub async fn vacate_writer(
        &self, cell: &Cell, prior: &Tagged<StandingRecord>, parked: WriterEpoch, end: ParkedEnd,
    ) -> Result<Recorded> {
        self.record(cell, prior, prior.value.vacated(parked, end)?).await
    }

    /// [`Self::vacate_writer`] in one write with `next`, the suspension at the parked end. [`CasOutcome::Conflict`] where the
    /// record names another writer or none.
    pub async fn vacate_standing(
        &self, cell: &Cell, prior: &Tagged<StandingRecord>, parked: WriterEpoch, end: ParkedEnd, next: &Standing,
    ) -> Result<CasOutcome> {
        let Some(vacated) = prior.value.vacated(parked, end)? else { return Ok(CasOutcome::Conflict) };
        let next = StandingRecord { revision: vacated.revision, ..vacated.restanding(next)? };
        let key = key(cell, prior.value.database)?;
        self.standings().cas(Expected::at(&key, Some(&prior.tag))?, &next).await
    }

    /// Records that `next` holds the parked database. The caller read `prior` first and then the log, which was parked. So a
    /// writer that opened since has changed the record or is refused its seat, and the seat on record is of the one that parked.
    pub async fn begin_move(&self, cell: &Cell, prior: &Tagged<StandingRecord>, next: PendingMove) -> Result<Recorded> {
        self.record(cell, prior, prior.value.beginning(next)?).await
    }

    /// Records that the destination made the move `id`. The caller has read that its pool owns the log, which is parked there.
    pub async fn finish_move(&self, cell: &Cell, prior: &Tagged<StandingRecord>, id: Uuid) -> Result<Recorded> {
        self.record(cell, prior, prior.value.moved(id)?).await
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
    use crate::{records::{DropBasis, DropCounters, DropOrder, DropOrigin, DropRecord}, registers::Registers, standing::TerminalDecision};

    fn opened(epoch: u64, at: u64) -> Opening {
        Opening { seat: SeatedWriter::new(NodeId::new("n1"), [1; 32], WriterEpoch(epoch), Lsn(at)), birth: None }
    }

    fn dropped() -> EndingOrder {
        EndingOrder::Drop(DropOrder {
            name: Some("orders".into()), quarantine: None, last_masking: 3,
            record: DropRecord {
                unreadable_by_micros: 90, admitted_at_micros: Some(30), origin: DropOrigin::default(),
                basis: DropBasis::Ordered { expected_version: 1 }, counters: DropCounters::default(),
            },
        })
    }

    #[tokio::test]
    async fn a_reserved_loss_blocks_competing_decisions_across_a_restart() {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let db = Db(Uuid::from_u128(1));
        let cell = Cell::new("one");
        records.create_standing(&cell, db, &Standing::default()).await.unwrap();
        let first = records.read_standing(&cell, db).await.unwrap().unwrap();
        let intent = LossIntent { successor: Db(Uuid::from_u128(2)), through: 9, writer_epoch: 7, order: vec![1] };
        assert!(records.reserve_loss(&cell, &first, intent.clone()).await.unwrap().applied().is_some());
        assert_eq!(records.reserve_loss(&cell, &first, intent.clone()).await.unwrap(), CasOutcome::Conflict);
        let reopened = registers.control_records();
        let pending = reopened.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!(pending.value.loss(), Some(&intent));
        let loss = |end_position| StandingEvent::End(TerminalDecision::Lost { successor: intent.successor.0, end_position });
        assert!(reopened.change_standing(&cell, &pending, loss(9)).await.is_err());
        assert!(reopened.end_at(&cell, &pending, 9, dropped()).await.is_err());
        let proof = |kind, bytes: &'static [u8]| CommitProof { kind, bytes: bytes.into() };
        let of_loss = proof(ProofKind::Loss, b"lost");
        assert!(reopened.end_lost(&cell, &pending, db.0, 8, &of_loss).await.is_err());
        assert!(reopened.end_lost(&cell, &pending, intent.successor.0, 9, &of_loss).await.is_err());
        assert!(reopened.end_lost(&cell, &pending, db.0, 9, &proof(ProofKind::Append, b"lost")).await.is_err());
        assert!(reopened.end_lost(&cell, &pending, db.0, 9, &proof(ProofKind::Loss, b"")).await.is_err());
        assert_eq!(pending.value.loss_proof(), None);
        assert!(reopened.end_lost(&cell, &pending, db.0, 9, &of_loss).await.unwrap().applied().is_some());
        let sealed = reopened.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!(sealed.value.revision(), 2);
        assert!(sealed.value.standing().unwrap().is_ended());
        assert_eq!((sealed.value.loss(), sealed.value.loss_proof()), (Some(&intent), Some(of_loss)));
    }

    #[tokio::test]
    async fn a_prior_revision_cannot_replace_the_terminal_decision() {
        let records = Registers::in_memory().control_records();
        let db = Db(Uuid::from_u128(1));
        let cell = Cell::new("one");
        assert!(records.read_standing(&cell, db).await.unwrap().is_none());
        let created = records.create_standing(&cell, db, &Standing::default()).await.unwrap();
        assert!(matches!(created, CasOutcome::Applied(_)));
        let first = records.read_standing(&cell, db).await.unwrap().unwrap();
        let unordered = StandingEvent::End(TerminalDecision::Dropped { end_position: 8 });
        assert!(records.change_standing(&cell, &first, unordered).await.is_err());
        assert!(matches!(records.end_at(&cell, &first, 8, dropped()).await.unwrap(), CasOutcome::Applied(_)));
        assert!(matches!(records.end_at(&cell, &first, 9, dropped()).await.unwrap(), CasOutcome::Conflict));
        let end = records.read_standing(&cell, db).await.unwrap().unwrap().value;
        assert_eq!((end.revision(), end.end_order()), (2, Some(&dropped())));
        assert_eq!(end.standing().unwrap(), Standing::Ended(TerminalDecision::Dropped { end_position: 8 }));
    }

    #[tokio::test]
    async fn a_floor_is_kept_across_lifecycle_changes_and_a_stale_reader_cannot_write_it() {
        let records = Registers::in_memory().control_records();
        let db = Db(Uuid::from_u128(1));
        let cell = Cell::new("one");
        records.create_standing(&cell, db, &Standing::default()).await.unwrap();
        let first = records.read_standing(&cell, db).await.unwrap().unwrap();
        let floor = RecordedFloor { position: 4, time_micros: Some(7), frame: Some(9) };
        let raise = RetentionEdit::Raise { floor, image_through: None };
        assert!(matches!(records.retain(&cell, &first, raise).await.unwrap(), Recorded::Written(CasOutcome::Applied(_))));
        assert_eq!(records.retain(&cell, &first, raise).await.unwrap(), Recorded::Written(CasOutcome::Conflict));
        let raised = records.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!((raised.value.revision(), raised.value.retained().floor), (2, floor));
        assert_eq!(records.retain(&cell, &raised, raise).await.unwrap(), Recorded::Stands);
        records.end_at(&cell, &raised, 9, dropped()).await.unwrap();
        let ended = records.read_standing(&cell, db).await.unwrap().unwrap();
        assert_eq!(ended.value.retained().floor, floor);
        let higher = RetentionEdit::Raise { floor: RecordedFloor { position: 5, ..floor }, image_through: None };
        assert!(records.retain(&cell, &ended, higher).await.is_err());
    }
    #[tokio::test]
    async fn a_move_that_ended_says_which_pool_has_the_database() {
        let records = Registers::in_memory().control_records();
        let (db, cell) = (Db(Uuid::from_u128(1)), Cell::new("one"));
        records.create_standing(&cell, db, &Standing::default()).await.unwrap();
        let read = || async { records.read_standing(&cell, db).await.unwrap().unwrap() };
        let authority = crate::records::MoveAuthority::Route(crate::records::RouteMoveAdmission {
            source: crate::records::RouteStamp { incarnation: Uuid::from_u128(5), generation: crate::records::RouteGeneration::FIRST },
            destination: Uuid::from_u128(7),
        });
        let pool = rtdb_store::register::Pool::new;
        let moving = PendingMove { source: pool("a"), destination: pool("b"), authority, through: 4 };
        let id = moving.id();
        records.begin_move(&cell, &read().await, moving).await.unwrap();
        let begun = read().await;
        assert!(records.refuse_move(&cell, &begun, Uuid::from_u128(8)).await.is_err());
        assert!(records.refuse_move(&cell, &begun, id).await.unwrap().applied().is_some());
        let refused = read().await;
        assert_eq!((refused.value.moving(), refused.value.standing().unwrap().retired_move(id)), (None, true));
        assert_eq!(refused.value.home(), Some(&pool("a")));
        assert_eq!(records.finish_move(&cell, &refused, id).await.unwrap(), Recorded::Stands, "nobody makes a refused move");
        records.seat_writer(&cell, &refused, &opened(3, 4)).await.unwrap();
        assert_eq!(read().await.value.home(), Some(&pool("a")), "a late destination does not get the log for good");
        assert!(records.replace_standing(&cell, &begun, &Standing::default()).await.unwrap().applied().is_none());
        let authority = crate::records::MoveAuthority::Route(crate::records::RouteMoveAdmission {
            source: crate::records::RouteStamp { incarnation: Uuid::from_u128(5), generation: crate::records::RouteGeneration::FIRST },
            destination: Uuid::from_u128(9),
        });
        let next = PendingMove { source: pool("a"), destination: pool("c"), authority, through: 6 };
        let id = next.id();
        records.begin_move(&cell, &read().await, next).await.unwrap();
        assert_eq!(read().await.value.home(), None);
        assert!(records.finish_move(&cell, &read().await, Uuid::from_u128(7)).await.is_err(), "another move is pending");
        records.finish_move(&cell, &read().await, id).await.unwrap();
        assert_eq!((read().await.value.home(), read().await.value.moving()), (Some(&pool("c")), None));
        let ended = Standing::Ended(TerminalDecision::Dropped { end_position: 4 });
        assert!(records.replace_standing(&cell, &refused, &ended).await.is_err());
    }

    #[tokio::test]
    async fn no_older_writer_takes_the_seat_after_a_later_one_left_it() {
        let records = Registers::in_memory().control_records();
        let (db, cell) = (Db(Uuid::from_u128(1)), Cell::new("one"));
        records.create_standing(&cell, db, &Standing::default()).await.unwrap();
        let seat = |epoch| opened(epoch, 0);
        let mut record = records.read_standing(&cell, db).await.unwrap().unwrap().value;
        record = record.seated(&seat(5)).unwrap().unwrap();
        let end = ParkedEnd { through: 9, version: Version(4), time_micros: Some(7), last_masking: 3 };
        assert_eq!(record.vacated(WriterEpoch(4), end).unwrap(), None);
        record = record.vacated(WriterEpoch(5), end).unwrap().unwrap();
        assert_eq!((record.last_epoch(), record.seat.as_ref()), (5, None));
        assert_eq!((record.parked_at(Lsn(9)), record.parked_at(Lsn(10))), (Some(&end), None));
        assert!(record.seated(&seat(4)).is_err());
        let later = record.seated(&seat(6)).unwrap().unwrap();
        assert_eq!((later.last_epoch(), later.parked_at(Lsn(9))), (6, None));
    }

    #[tokio::test]
    async fn the_first_birth_on_record_stands() {
        use rtdb_storage_encoding::coord::Cut;
        let packet = |body: &'static [u8]| {
            let frame = rtdb_log::Frame { cut: Cut::new([1; 16], 0), epoch: WriterEpoch(1), body: body.into() };
            CommittedPacket::new(Lsn(1), vec![frame], CommitProof { kind: ProofKind::Append, bytes: b"proof".as_slice().into() }).unwrap()
        };
        let records = Registers::in_memory().control_records();
        let (db, cell) = (Db(Uuid::from_u128(1)), Cell::new("one"));
        records.create_standing(&cell, db, &Standing::at_birth()).await.unwrap();
        let read = || async { records.read_standing(&cell, db).await.unwrap().unwrap() };
        assert_eq!(read().await.value.birth(), None);
        for (epoch, body) in [(1, b"born".as_slice()), (2, b"late")] {
            let opening = Opening { birth: Some(packet(body)), ..opened(epoch, 0) };
            records.seat_writer(&cell, &read().await, &opening).await.unwrap();
        }
        let born = read().await.value;
        assert_eq!((born.last_epoch(), born.birth()), (2, Some(packet(b"born").encode().unwrap().as_ref())));
    }

    #[tokio::test]
    async fn one_write_parks_and_suspends_and_one_write_seats_and_resumes() {
        use crate::standing::{ReceiptKey, ResumeOrder, ResumeSelection, SuspensionCut, SuspensionId, SuspensionParty, ExpectedHead};
        let records = Registers::in_memory().control_records();
        let (db, cell) = (Db(Uuid::from_u128(1)), Cell::new("one"));
        records.create_standing(&cell, db, &Standing::default()).await.unwrap();
        let read = || async { records.read_standing(&cell, db).await.unwrap().unwrap() };
        let seat = |epoch| opened(epoch, 9);
        records.seat_writer(&cell, &read().await, &seat(5)).await.unwrap();
        let serving = read().await;
        let end = ParkedEnd { through: 9, version: Version(4), time_micros: Some(7), last_masking: 3 };
        let cut = SuspensionCut {
            head_position: 9, head_version: serving.value.revision() + 1, cut_version: Version(4), time_micros: Some(7), frame_digest: None,
        };
        let identity = SuspensionId { database_id: db.0, writer_epoch: 5, retry_key: b"s".to_vec(), began_by: SuspensionParty::caller("owner") };
        let suspended = serving.value.standing().unwrap().suspend_at(identity, cut, None).unwrap();
        let other = records.vacate_standing(&cell, &serving, WriterEpoch(4), end, &suspended).await.unwrap();
        assert_eq!(other, CasOutcome::Conflict, "another tenure parks nothing");
        assert!(records.vacate_standing(&cell, &serving, WriterEpoch(5), end, &suspended).await.unwrap().applied().is_some());
        let parked = read().await;
        assert_eq!((parked.value.revision(), parked.value.seat(), parked.value.parked_at(Lsn(9))), (cut.head_version, None, Some(&end)));

        let selected = ResumeSelection {
            order: ResumeOrder {
                key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() }, fingerprint: [2; 32], retry_key: vec![3; 16],
            },
            pool: rtdb_store::register::Pool::new("a"), fence: cut, cut, verified_through: 9, successor_from: 6,
            fence_sealed: None, sealed: None, due: rtdb_history::attachment::due::DueSet::empty(),
        };
        let resuming = parked.value.standing().unwrap().step(StandingEvent::BeginResume {
            expected_head: ExpectedHead { position: 9, version: cut.head_version }, retire_through: 5, selected: Box::new(selected),
        }).unwrap();
        records.replace_standing(&cell, &parked, &resuming).await.unwrap();
        let pending = read().await;
        assert!(records.seat_writer(&cell, &pending, &seat(8)).await.is_err(), "no writer serves under an unfinished Resume");
        assert!(records.seat_resumed(&cell, &pending, &seat(5)).await.is_err());
        records.seat_resumed(&cell, &pending, &seat(8)).await.unwrap();
        let resumed = read().await;
        assert_eq!((resumed.value.seat(), resumed.value.revision()), (Some(&seat(8).seat), pending.value.revision() + 1));
        let Standing::Live { service: crate::standing::Service::Serving { resumed: Some(done), .. }, .. } = resumed.value.standing().unwrap() else {
            panic!("the Resume is complete")
        };
        assert_eq!((done.successor_epoch, done.completion_version), (8, resumed.value.revision()));
    }

    #[tokio::test]
    async fn an_id_is_either_born_or_retired_unborn_and_never_both() {
        let records = Registers::in_memory().control_records();
        let cell = Cell::new("one");
        let (retired, born) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
        assert!(records.retire_unborn(&cell, retired).await.unwrap().applied().is_some());
        assert_eq!(records.create_standing(&cell, retired, &Standing::at_birth()).await.unwrap(), CasOutcome::Conflict);
        let slot = records.read_standing(&cell, retired).await.unwrap().unwrap().value;
        assert_eq!(slot.standing().unwrap(), Standing::Ended(TerminalDecision::Unborn));
        records.create_standing(&cell, born, &Standing::at_birth()).await.unwrap();
        let object = StandingRecord::object_key(&cell, born).unwrap();
        assert!(object.as_str().ends_with(key(&cell, born).unwrap().as_str()));
        assert_eq!(records.retire_unborn(&cell, born).await.unwrap(), CasOutcome::Conflict);
    }
}
