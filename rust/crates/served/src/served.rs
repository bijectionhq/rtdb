//! A node records a claim before serving a verified position. Each database
//! has one logical history. A declared loss judges every open claim against
//! its surviving frontier, regardless of which writer originally served it.
use std::sync::Arc;

use futures::TryStreamExt;
use parking_lot::Mutex;
use rtdb_domain::names::CellName;
use rtdb_log::{AppendBatch, AppendOutcome, Frame, MutationError, RtdbLog, State, StorageRefusal, VerifiedAppend, Writer, root_digest};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn, WriterEpoch};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod breaks;
mod ledger;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revocation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod served_step;

use ledger::{ServedLedger, ServedRecord, TailEnd};
pub use ledger::{RevocationIncident, ServedClaim};
use revocation::revoked;
use served_step::{History, Needs};

pub type Break = breaks::Break<&'static str>;
const BIRTH: &[u8] = b"rtdb/served/v3";

pub fn journal_id(cell: &CellName, node: Uuid) -> DatabaseId {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/served-log\0");
    digest.update(cell.as_str().as_bytes());
    digest.update(b"\0");
    digest.update(node.to_string().as_bytes());
    DatabaseId(u128::from_le_bytes(served_step::database_bytes(&digest.finalize())).to_be_bytes())
}

struct Progress {
    writer: Writer,
    through: Lsn,
}

/// The turn covers planning and sending. Taking the writer before awaiting
/// ensures that cancellation requires replay before the next decision.
pub struct Revocations {
    database: DatabaseId,
    log: Arc<dyn RtdbLog>,
    turn: tokio::sync::Mutex<Option<Progress>>,
    ledger: Mutex<ServedLedger>,
    breaks: Mutex<breaks::Breaks<&'static str>>,
}

impl Revocations {
    pub fn new(database: DatabaseId, log: Arc<dyn RtdbLog>) -> Self {
        Self {
            database, log, turn: tokio::sync::Mutex::new(None), ledger: Mutex::default(),
            breaks: Mutex::new(breaks::Breaks::new()),
        }
    }

    pub fn database(&self) -> Uuid { self.database.uuid() }
    pub fn broken(&self) -> Option<Break> { self.breaks.lock().now() }
    pub fn works(&self) -> bool { self.breaks.lock().works() }
    pub fn raised(&self) -> Vec<RevocationIncident> { self.ledger.lock().incidents().to_vec() }

    pub fn open_databases(&self) -> Vec<Uuid> {
        self.ledger.lock().open_databases().into_iter().map(DatabaseId::uuid).collect()
    }

    pub async fn epoch_label(&self) -> Result<Option<String>> {
        Ok(match self.log.state(self.database).await.map_err(StorageRefusal::anomaly)? {
            Some(State::Writing(generation)) => Some(generation.epoch().0.to_string()),
            _ => None,
        })
    }

    fn begin(&self) {
        let mut state = self.breaks.lock();
        *state = state.begin();
    }

    fn answered<T>(&self, result: Result<T>) -> Result<T> {
        let mut state = self.breaks.lock();
        *state = match &result {
            Ok(_) => state.succeeded(),
            Err(error) => state.refused(error.code.name),
        };
        result
    }

    /// The caller records the node in the cell before creating this journal.
    pub async fn open(&self) -> Result<()> {
        let mut turn = self.turn.lock().await;
        if turn.is_some() { return Ok(()); }
        self.begin();
        *turn = Some(self.answered(self.recover().await)?);
        Ok(())
    }

    /// Bears the journal unless it has a head. Another process may bear it first.
    async fn bear(&self) -> Result<()> {
        if self.log.state(self.database).await.map_err(StorageRefusal::anomaly)?.is_some() { return Ok(()); }
        match self.log.birth(self.database, root_digest(BIRTH)).await {
            Ok(()) | Err(MutationError::Refused(StorageRefusal::AlreadyExists)) => Ok(()),
            Err(error) => Err(error.anomaly()),
        }
    }

    /// The ledger of the rows from the first one through `through`.
    async fn replay(&self, through: Lsn) -> Result<ServedLedger> {
        let mut ledger = ServedLedger::default();
        if through == Lsn(0) { return Ok(ledger); }
        let mut rows = self.log.read(self.database, Lsn(1), through).map_err(StorageRefusal::anomaly)?;
        let mut seen = Lsn(0);
        while let Some((at, row)) = rows.try_next().await.map_err(StorageRefusal::anomaly)? {
            if !served_step::follows(seen.0, at.0, row.cut == Cut::new(self.database.0, at.0)) {
                return Err(StorageRefusal::IntegrityFault.anomaly());
            }
            let record = ServedRecord::decode(&row.body).ok_or_else(|| StorageRefusal::IntegrityFault.anomaly())?;
            ledger.apply(&record);
            seen = at;
        }
        served_step::confirmed(seen.0, through.0, ledger).ok_or_else(|| StorageRefusal::IntegrityFault.anomaly())
    }

    async fn recover(&self) -> Result<Progress> {
        let db = self.database;
        self.bear().await?;
        let writer = self.log.open_writer(db).await.map_err(MutationError::anomaly)?;
        let root = self.log.durable_root(db).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| StorageRefusal::IntegrityFault.anomaly())?;
        if !served_step::stands_on_birth(root.matches(BIRTH), root.cursor().through().0) {
            return Err(StorageRefusal::IntegrityFault.anomaly());
        }
        let through = self.log.tip(db).await.map_err(StorageRefusal::anomaly)?;
        let ledger = self.replay(through).await?;
        if self.log.state(db).await.map_err(StorageRefusal::anomaly)? != Some(State::Writing(writer.generation())) {
            return Err(StorageRefusal::Fenced.anomaly());
        }
        *self.ledger.lock() = ledger;
        Ok(Progress { writer, through })
    }

    async fn persist(&self, turn: &mut Option<Progress>, record: ServedRecord) -> Result<()> {
        let mut active = turn.take().ok_or_else(|| StorageRefusal::Transient.anomaly())?;
        self.begin();
        let appended = async {
            let at = active.through.next().ok_or_else(|| StorageRefusal::Invalid.anomaly())?;
            let frame = Frame {
                cut: Cut::new(self.database.0, at.0), epoch: active.writer.generation().epoch(), body: record.encode().into(),
            };
            let batch = AppendBatch::new(at, &[frame]).map_err(StorageRefusal::anomaly)?;
            committed(at, active.writer.append_payloads(batch).await)
        }.await;
        active.through = self.answered(appended)?;
        if let Some(incident) = self.ledger.lock().apply(&record) {
            tracing::error!(target: "rtdb::incident", ?incident, "A declared loss revoked a served position");
        }
        *turn = Some(active);
        Ok(())
    }

    /// Records a claim on the end of `packet`, which this process appended.
    pub async fn serve(&self, packet: &AppendBatch, receipt: &VerifiedAppend) -> Result<()> {
        let db = packet.database();
        let cursor = self.log.verify_payloads(packet, receipt.proof()).map_err(StorageRefusal::anomaly)?;
        if !served_step::accepts_receipt(db == self.database, cursor == *receipt.cursor()) {
            return Err(StorageRefusal::Invalid.anomaly());
        }
        self.keep(db, packet.epoch(), packet.at(), cursor.through()).await
    }

    /// Records a claim on `position` of `db`, which a reader read from the log and has no receipt for. The log itself confirms
    /// here that it committed the position. What no loss can take back any more needs no claim.
    pub async fn serve_position(&self, db: DatabaseId, position: Lsn) -> Result<()> {
        if db == self.database { return Err(StorageRefusal::Invalid.anomaly()); }
        match served_step::needs(position.0, self.history(db).await?) {
            Needs::Nothing => Ok(()),
            Needs::Revoked => Err(revoked()),
            Needs::Claim => self.claim_from_log(db, position).await,
        }
    }

    async fn history(&self, db: DatabaseId) -> Result<History> {
        Ok(match self.tail_end(db).await? {
            TailEnd::Through { end } => History::SafeThrough(end.0),
            TailEnd::Lost { frontier } => History::LostAbove(frontier.0),
            TailEnd::Unrelated => History::SafeThrough(0),
        })
    }

    async fn claim_from_log(&self, db: DatabaseId, position: Lsn) -> Result<()> {
        let end = self.log.tip(db).await.map_err(StorageRefusal::anomaly)?;
        if !served_step::within_tip(position.0, end.0) { return Err(StorageRefusal::PastEnd { end }.anomaly()); }
        let mut records = self.log.read(db, position, position).map_err(StorageRefusal::anomaly)?;
        let (_, record) = records.try_next().await.map_err(StorageRefusal::anomaly)?.ok_or_else(|| StorageRefusal::IntegrityFault.anomaly())?;
        self.keep(db, record.epoch, position, position).await
    }

    /// Returns once the journal holds a claim on `position` of `db`, which lies in a run that began at `base` in `epoch`.
    async fn keep(&self, db: DatabaseId, epoch: WriterEpoch, base: Lsn, position: Lsn) -> Result<()> {
        let mut turn = self.turn.lock().await;
        if turn.is_none() { return Err(StorageRefusal::Transient.anomaly()); }
        let record = self.ledger.lock().claim(db, epoch, base, position);
        if let Some(record) = record { self.persist(&mut turn, record).await?; }
        if self.ledger.lock().above_loss(db, epoch, position).is_some() { return Err(revoked()); }
        Ok(())
    }

    /// Where the history of `db` ends for the claims in it.
    async fn tail_end(&self, db: DatabaseId) -> Result<TailEnd> {
        Ok(match self.log.state(db).await.map_err(StorageRefusal::anomaly)? {
            Some(State::Lost { through }) => TailEnd::Lost { frontier: through },
            Some(State::Closed { through } | State::Parked { through, .. }) => TailEnd::Through { end: through },
            Some(State::Writing(_)) => match self.log.durable_root(db).await.map_err(StorageRefusal::anomaly)? {
                Some(root) => TailEnd::Through { end: root.cursor().through() },
                None => TailEnd::Unrelated,
            },
            None => return Err(rtdb_log::no_head()),
        })
    }

    fn settlements(&self, db: DatabaseId, end: &TailEnd) -> Vec<ServedRecord> {
        if !end.can_settle() { return Vec::new(); }
        self.ledger.lock().open(db).filter_map(|tail| ServedLedger::settlement(db, tail, end)).collect()
    }

    pub async fn settle_owed(&self) -> Result<()> {
        let mut turn = self.turn.lock().await;
        if turn.is_none() { return Err(StorageRefusal::Transient.anomaly()); }
        let databases = self.ledger.lock().open_databases();
        for db in databases {
            let end = self.tail_end(db).await?;
            for record in self.settlements(db, &end) { self.persist(&mut turn, record).await?; }
        }
        Ok(())
    }
}

/// The position that a row took, `at` where the log committed it there.
fn committed(at: Lsn, outcome: AppendOutcome) -> Result<Lsn> {
    match outcome {
        AppendOutcome::Committed(receipt) => served_step::confirmed(receipt.cursor().through().0, at.0, at)
            .ok_or_else(|| StorageRefusal::IntegrityFault.anomaly()),
        AppendOutcome::Refused(reason) => Err(reason.anomaly()),
        AppendOutcome::NeedsRoll(_) => Err(StorageRefusal::Changed.anomaly()),
        AppendOutcome::Unknown(_) => Err(MutationError::Unknown.anomaly()),
    }
}
