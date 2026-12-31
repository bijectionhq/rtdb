//! Apply a verified retained log prefix to transaction and catalog state.
//!
//! The reader is an instance of the log fold, and it states no replay law of its own. [`Committed`]'s replay is a
//! refusing fold (`Logkeeper.Fold.machineM_checkpoint`): a [`ReplayError`] refuses the prefix it stops at, and a later
//! replay resumes from the longest applied prefix. The laws by part:
//! - Transaction state is `RTDB.Core.Resolve.Retained.project`, the run of `Logkeeper.Fold.machine step`. The catalog
//!   is `RTDB.Repr.Catalog.foldCatalog`, the run of `machine` over catalog records. Resuming from a root or a prewarmed
//!   prefix and folding the retained suffix is `Logkeeper.Fold.machine_checkpoint`.
//! - A frame that does not open refuses the whole replay: `RTDB.Core.Resolve.Retained.installed` is the run of
//!   `Logkeeper.Fold.machineM (installFrame decode)`, and a refused prefix refuses every extension
//!   (`Logkeeper.Fold.machineM_checkpoint`).
//! - Opening a trimmed log from its newest root serves exactly the reads `Logkeeper.Fold.Fold.clean_reads` serves.
//!   Delivery order is [`replay_order`], whose decisions are `Logkeeper.Fold.Fold.{admits, afterPage,
//!   afterTrim}`.
//! - Every way to a [`Committed`] steps one [`standing::Standing`], so its head was reached by applying each position
//!   after the opening once, and each decision above the image moved the cut of the head to itself.
//!   [`Committed::replayed`] gives the first as evidence, and a writer serves only with it.

pub mod source;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_w50_step;

use std::sync::Arc;

use futures::StreamExt;

use rtdb_format_keys::log_record::{ContinuingRecord as Record};
use rtdb_fold_persisted::catalog::{BoundedCatalog, BoundedCatalogDecision, CatalogRefusal};
use rtdb_catalog::CatalogEvent;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::history::{Restore};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_log::{CommittedPacket, DurableRoot, Frame, LogCursor, RtdbLog, StorageRefusal, VerifiedAppend};
use rtdb_history::lineage::ForkedBirth;
use rtdb_storage_encoding::coord::WriterEpoch;
use rtdb_storage_encoding::walks;
use crate::transact::{EntryBatch, PreparedAppend, ResolvedTransact, TransactState, TransactionRecord};
use rtdb_tx_contract::receipt::Receipt;
use rtdb_fold_persisted::live::{StagedWrite, coverage::{Cover, Covered}};
use {
    rtdb_storage_encoding::{coord::Version, position::TransactionKey},
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::object::ObjectRef, rtdb_catalog::publish::RootPublish,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_fold_persisted::catalog::roots::Catalogs;

/// The persistent read ports and the incident history of the instance replaying them.
#[derive(Clone)]
pub struct ReplayCatalogs {
    pub roots: Catalogs,
    pub reports: Arc<crate::unexplained::Reports>,
}

impl std::ops::Deref for ReplayCatalogs {
    type Target = Catalogs;
    fn deref(&self) -> &Catalogs { &self.roots }
}

use crate::record_codec::{Entry, ExtensionKind, FoldedWitness, OpeningPurpose, PreparedFrame, RecordCodec, frame_digest, require_record_fits};
use {rtdb_history::{SectionFamily, admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory}}, rtdb_frame_evidence::frame_header::{FrameCoordinates, FrameStream}};
use crate::log_entry::DecodedEntry;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod anchor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod chain;
#[allow(clippy::indexing_slicing, clippy::expect_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod charges;
#[cfg(any(test, feature = "test-support"))]
mod compared;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decided;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_index;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod newest_fact;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quiet;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roots;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packet;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_below;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staged;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unseen;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod visit;
use unseen::Unseen;
pub use batch::StagedBatch;
#[cfg(any(test, feature = "test-support"))]
pub use compared::Served;
pub use staged::StagedFrame;
pub(crate) use staged::BoundRows;
pub use visit::Replayed;
use cut::{CutReplay, Misplaced, OwnError};

/// The chain of a database log's frame digests.
pub type FrameChain = chain::FrameChain<rtdb_storage_encoding::hash::Digest>;

/// The chain a published root stands on: both halves of the pair come from its own record.
pub fn published_chain(publish: &RootPublish) -> FrameChain {
    FrameChain::anchored(publish.chain, publish.through.0)
}

/// The chain of `database`'s log at its birth, before its first frame.
pub fn seeded_chain(database: Uuid, birth: Lsn) -> FrameChain {
    FrameChain::anchored(chain_seed(database), birth.0)
}

fn chain_seed(database: Uuid) -> rtdb_storage_encoding::hash::Digest {
    rtdb_fold_core::digest::chain_seed(rtdb_catalog::page_names::database_id(database))
}

/// Why a replay stopped short of the position it was asked to reach.
pub enum ReplayError {
    Extension { at: Lsn, through: Lsn, kind: ExtensionKind, resume: Box<Committed> },
    /// The log moved backwards (`rtdb/log-regressed`): it ends below
    /// what this process applied, or holds another record at an applied position.
    Regressed(Anomaly),
    /// `resume` is the longest prefix replay had fully applied, which a later
    /// replay continues from instead of starting over.
    Failed { error: Anomaly, resume: Option<Box<Committed>> },
}

impl ReplayError {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Regressed(error) | Self::Failed { error, .. } => error,
            Self::Extension { kind, at, .. } => refused_at(kind.anomaly(), at),
        }
    }

    fn failed(error: Anomaly, resume: Option<Committed>) -> Self {
        // A state with no records and no cold root was never seeded from the log.
        let resume = resume.filter(|state| replay_step::resume_state_seeded(state.records.is_empty(), state.root.is_some())).map(Box::new);
        Self::Failed { error, resume }
    }

    fn extension(state: Committed, at: Lsn, through: Lsn, kind: ExtensionKind) -> Self {
        if replay_order::resumable(state.head.0, at.0, through.0) {
            Self::Extension { at, through, kind, resume: Box::new(state) }
        } else {
            Self::failed(refused_at(kind.anomaly(), at), None)
        }
    }
}

/// `error`, met by a replay at the record `at`.
pub fn refused_at(error: Anomaly, at: Lsn) -> Anomaly { error.with_context(rtdb_tx_contract::errors::REFUSED_RECORD, at.0.into()) }

async fn next_frame(
    frames: &mut rtdb_log::Frames, next: Lsn, missing: StorageRefusal,
) -> std::result::Result<Frame, StorageRefusal> {
    match frames.next().await {
        Some(Ok((at, frame))) if replay_step::read_position(next.0, at.0) => Ok(frame),
        Some(Err(refusal)) => Err(refusal),
        Some(Ok(_)) | None => Err(missing),
    }
}

/// The frame of `database` at `at`. `None` where an installed root covers it, so the log let it go.
async fn frame_at(log: &dyn RtdbLog, database: DatabaseId, at: Lsn) -> Result<Option<Frame>> {
    let refusal = match log.read(database, at, at) {
        Ok(mut frames) => match next_frame(&mut frames, at, StorageRefusal::IntegrityFault).await {
            Ok(frame) => return Ok(Some(frame)),
            Err(refusal) => refusal,
        },
        Err(refusal) => refusal,
    };
    match log.durable_root(database).await.map_err(StorageRefusal::anomaly)? {
        Some(root) if replay_step::covered_by_trim(at.0, root.cursor().through().0) => Ok(None),
        _ => Err(refusal.anomaly()),
    }
}

/// Why a read or an opening of the record at `next` ended. The log names no trim in a refusal, so its installed root is asked.
async fn stopped(log: &dyn RtdbLog, database: DatabaseId, next: Lsn, error: Anomaly) -> WarmStop {
    let Ok(Some(root)) = log.durable_root(database).await else { return WarmStop::Failed(error) };
    match replay_step::trimmed_floor(next.0, root.cursor().next().map(|floor| floor.0)) {
        Some(floor) => WarmStop::Trimmed(Lsn(floor)),
        None => WarmStop::Failed(error),
    }
}

/// The key of a record goes only once an installed root covers it, so above the root an erased one is damage.
fn erased_record(at: Lsn) -> Anomaly {
    refused_at(Anomaly::from_code(rtdb_log::errors::RECORD_OPENING, "The key of a retained record was erased"), at)
}

fn trimmed(floor: Lsn) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HISTORY_WINDOW, format!("The log holds no record below {}", floor.0))
}

/// What a register says of a head that no writer serves.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordedCut {
    pub time_micros: Option<i64>,
    pub frame_digest: Option<[u8; 32]>,
}

impl RecordedCut {
    pub fn parked(time_micros: Option<i64>, frame_digest: Option<[u8; 32]>) -> Self { Self { time_micros, frame_digest } }
}

/// The buffers those reads go through.
const INDEX_READ_BUFFER_BYTES: usize = 4 << 20;

#[derive(Clone)]
struct PreparedCensus {
    predecessor: Lsn,
    version: Version,
    sections: rtdb_history::Entry,
    fold: CensusTransition,
}

#[derive(Clone)]
enum CensusTransition {
    Census(rtdb_fold_persisted::census::CensusFold),
    Lineage {
        census: rtdb_fold_persisted::census::CensusFold,
        series: rtdb_fold_persisted::history::InstantSeriesManifest,
        /// Read only where the mask corrects text statistics that are not held here.
        text: crate::typed::derive::TextIndexes,
    },
}

/// The folded writer state through `head`: the transaction state over the head (live index, bounded catalog, fold metadata) and the control state of the retained log.
/// Its memory is bounded by the unpublished budget: the live index holds only rows above the newest absorb, and `records` only the log above the trim floor, which trails the newest `RootPublish` by at most one flush cut.
pub struct Committed {
    pub transactions: TransactState,
    head_extension: &'static dyn rtdb_fold_persisted::HeadExtension,
    readable_schemas: SchemaInventory,
    wal_schemas: Arc<rtdb_format::batch_ipc::SchemaRegistry>,
    wal_emitted: Arc<std::sync::RwLock<std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>>>,
    prepared_census: Option<PreparedCensus>,
    erase_reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    /// The buffers the reads a record derives its index entries from are prefetched through
    /// ([`TransactState::apply_prefetched`]).
    buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    /// The first position this state retains, never above `head + 1`. An opening sets `head` right below it
    /// ([`Committed::over`]). Only an installed root moves it, to the position after its cut ([`Committed::observe_root`]).
    /// Lean `RTDB.System.Multi.SuccessionTokens.floor_bound`.
    pub floor: Lsn,
    /// See [`Self::last_masking`].
    last_masking: Lsn,
    pub head: Lsn,
    /// The register's time evidence when this state was opened at a cold head.
    recorded_cut: Option<RecordedCut>,
    pub epoch: WriterEpoch,
    /// The records applied since the image opened, and the cut they give the head. `head` and `epoch` move only with it
    /// ([`Committed::reach`]).
    standing: standing::Standing,
    /// Parent database and version authenticated by the first frame.
    pub forked: Option<rtdb_storage_encoding::coord::Cut>,
    pending_fork: Option<ForkedBirth>,
    pub records: Vec<Record>,
    pub entry_sections: Vec<rtdb_history::Entry>,
    charges: charges::Charges,
    pub stream: FrameCoordinates,
    /// Whether a root or an applied frame has fixed `stream`.
    stream_fixed: bool,
    /// The `RootPublish` this state was opened from, whose `through` bounds the records replay skipped.
    pub root: Option<RootPublished>,
    imported_digest: Option<[u8; 32]>,
    /// Physical observations, including those folded into the opened catalog.
    pub root_history: rtdb_reclaim_ledger::root_history::RootHistory,
    /// The previous and the newest applied `RootPublish`: the two recovery roots (K = 2).
    pub root_publishes: Option<(Option<RootPublished>, RootPublished)>,
    /// The flush cut whose `FlushCut` is applied and whose `RootPublish` is not.
    pub cut: Option<PendingCut>,
    /// Opened from a flush root object at its cut's tip, whose `RootPublish` has not been applied: the cut's `FlushCut`
    /// and the publications before that `RootPublish` are already in the root. Cleared by a later `FlushCut` or the
    /// `RootPublish`.
    opened_before_publish: bool,
    /// Whether a catalog publication or a sketch drop was applied that neither the opened root nor a later `RootPublish`
    /// covers, and the erase ledgers that all of them were masked under. None where there is no such record.
    unrooted_publication: Option<LedgerMark>,
    /// The checkpoint basis and metadata still outside it.
    since_root: SinceRoot,
    /// The newest already-widened durable time fact an applied entry's header folded, from which a writer seated on
    /// this state resumes its offline floor (`WitnessedTime::resume`). A replay from a later root read fewer frames and knows
    /// an older one or none, so its reader takes [`Self::witnessed_bound`] with it.
    pub witnessed: Option<rtdb_domain::lapse::DurableTimeFact>,
    /// The digest of the log bytes at `head`, when this state read them.
    tail: Option<[u8; 32]>,
    /// The newest verified position of the log that this state applied through: that of the installed root it opened from, or
    /// of a packet that was acknowledged to its writer.
    consumed: Option<LogCursor>,
    /// The position this state opened at, before it took a record.
    opened: Lsn,
    resident_frames: frame_index::Index,
    /// The chain of the frames read so far, from the opened root's own chain or the seed at the birth.
    /// A publication is applied only if it names this chain at its cut. `None` once a frame was applied and not read
    /// back, or for a state that opened from no root and not at a birth.
    pub chain: Option<FrameChain>,
}

/// The digest of the exact sections a decision emitted, set once they are encoded. `None` binds it to no entry.
#[derive(Clone, Default)]
pub struct Binding(Arc<std::sync::OnceLock<Option<[u8; 32]>>>);

impl Binding {
    fn of(digest: Option<[u8; 32]>) -> Self {
        let binding = Self::default();
        binding.set(digest);
        binding
    }

    fn set(&self, digest: Option<[u8; 32]>) { let _ = self.0.set(digest); }

    fn matches(&self, entry: &rtdb_history::Entry) -> bool {
        self.0.get().copied().flatten().is_some_and(|digest| Some(digest) == StagedBatch::digest(entry))
    }
}

/// Encode a recorded decision. The header states and the body records the one decision given, whatever `entry` held before.
/// A decision whose body already went into `entry` is read back from it.
pub async fn encode_decided(
    frame: crate::log_entry::CapturedFrame,
    entry: &mut Entry<Record>,
    decision: RecordedDecision,
) -> Result<(PreparedFrame, RecordedDecision)> {
    let basis = rtdb_storage_encoding::coord::Cut::new(
        frame.database().into_bytes(),
        frame.coordinates().version(frame.at())?.0,
    );
    let (decision, sealed) = decision.materialize()?.seal(|tx| crate::log_entry::tx_continuing_hints(tx, basis))?;
    let hints = sealed.map(|(hints, body)| {
        entry.sections = body;
        hints
    });
    Ok((crate::log_entry::encode_captured_with_hints(frame, entry, hints).await?, decision))
}

impl TransactState {
    /// Take one state at the journal's observed version. Capture changes
    /// only the read basis of that state's own head.
    pub fn captured(committed: &Committed) -> Result<Self> {
        let mut state = committed.transactions.clone();
        let captured = committed.capture_basis(state.head().clone())?;
        state.replace_head(captured)?;
        Ok(state)
    }

    /// The writer's own decision, acknowledged: the same fold as [`Self::apply`] of its record,
    /// reusing the write the decision staged instead of staging it again.
    pub fn adopt_staged(&mut self, batch: &StagedBatch, meta: Arc<DbHead>, cut: rtdb_storage_encoding::coord::TimedCut) -> Result<Receipt> {
        self.adopt(batch.transaction(), batch.write(), meta, cut)
    }

    /// Folds a writer-authored group of acknowledged staged decisions in one durable live-index step. Only `rows` reaches
    /// the live tables. Each frame is checked against the head the frame before it left, never against the head before the group.
    pub(crate) fn adopt_staged_group(
        &mut self,
        frames: &[StagedFrame<'_>],
        rows: &BoundRows<'_>,
        witness_lo: Option<Timestamp>,
    ) -> Result<Vec<Receipt>> {
        let parts: Vec<(&ResolvedTransact, &Arc<DbHead>)> = frames
            .iter()
            .map(|frame| (frame.batch.transaction(), frame.meta))
            .collect();
        self.adopt_staged_group_parts(&parts, rows.as_slice(), witness_lo)
    }
}

/// A recorded decision with the body its frame carries, made only where a decision is staged or settled, and only of one
/// that an opening of its record accepts (`ResolvedTransact::check_opens`).
///
/// [`encode_decided`] takes from it both what the header states and what the body records. A `TxBatch`
/// encoding and its binding digest may be left to that call, which runs off the writer actor.
pub struct RecordedDecision {
    held: decided::Decided<Arc<ResolvedTransact>, crate::transact::MetadataSections, rtdb_history::Entry>,
    binding: Binding,
}

impl RecordedDecision {
    pub fn transaction(&self) -> &ResolvedTransact { self.held.of() }

    pub fn is_deferred(&self) -> bool { self.held.is_deferred() }

    /// The encoded body, until a frame takes it.
    pub fn body(&self) -> Option<&rtdb_history::Entry> { self.held.current() }

    /// Encodes a deferred body and publishes its digest for `StagedBatch::matches`, before the frame is sealed.
    pub fn materialize(self) -> Result<Self> {
        let Self { held, binding } = self;
        let deferred = held.is_deferred();
        let held = held.materialized(
            |tx: &Arc<ResolvedTransact>, sections: &crate::transact::MetadataSections|
                crate::transact::entry::encode_tx_entry(tx, sections),
        )?;
        if deferred && let Some(body) = held.current() {
            binding.set(StagedBatch::digest(body));
        }
        Ok(Self { held, binding })
    }

    /// Gives out the body once, with what `state` says of the decision it records.
    pub(crate) fn seal<F>(
        self, state: impl FnOnce(&ResolvedTransact) -> Result<F>,
    ) -> Result<(Self, Option<(F, rtdb_history::Entry)>)> {
        let Self { held, binding } = self;
        let (sealed, held) = held.seal(|tx: &Arc<ResolvedTransact>| state(tx));
        let sealed = match sealed {
            Some((stated, body)) => Some((stated?, body)),
            None => None,
        };
        Ok((Self { held, binding }, sealed))
    }
}

/// Refuses the body of a decision whose record no append of the log can carry.
fn require_fits(body: &rtdb_history::Entry) -> Result<()> {
    let small = body.sections().iter().try_fold(0, |prefix, section| {
        replay_step::extend_small_record(prefix, section.bytes().len())
    });
    if small.is_some() { return Ok(()); }
    require_record_fits(&crate::log_entry::encode_continuing(&Record::Beacon, body)?)
}

/// Says of an erase that fits no record that it did nothing and that no setting changes that. A caller would otherwise repeat it.
/// Only a batch of erases by unit is recorded in parts ([`rtdb_query::erase::parts`]).
fn name_erase(mut refused: rtdb_value::error::Anomaly, erase: &ResolvedTransact) -> rtdb_value::error::Anomaly {
    if refused.code == rtdb_log::errors::RECORD_TOO_LARGE {
        refused.message = Some(format!(
            "Nothing was erased. The erase takes {} entries of the ledger, one for each row, version and unit and its boundary, and one log record \
            cannot hold it whole. An erase by unit can be recorded in parts", erase.ledger_subjects()));
    }
    refused
}

impl StagedBatch {
    /// Leaves the `TxBatch` encoding and its SHA-256 binding to the encoder for a small plain application batch. An
    /// erasure, metadata or retirement record is encoded here, and so is a large batch.
    ///
    /// A decision whose record no append of the log can carry is refused here. Nothing is staged on it yet, so the
    /// refusal ends this request alone, and no other write of the burst and not the writer.
    pub fn from_decision(prepared: PreparedAppend) -> Result<(Self, RecordedDecision)> {
        let eligible = prepared.can_defer_entry();
        let (judged, sections) = prepared.into_parts();
        let rows = judged.rows().retained_batch_bytes();
        let judged = judged.held(|TransactionRecord::Tx(tx)| Arc::new(tx));
        let tx = Arc::clone(judged.record());
        tx.check_opens()?;
        let binding = Binding::default();
        let held = if replay_step::defer_record(eligible.then(|| tx.recorded_bytes(rows))) {
            decided::Decided::later(tx, sections)
        } else {
            let held = decided::Decided::encoded(
                tx, |tx: &Arc<ResolvedTransact>| crate::transact::entry::encode_tx_entry(tx, &sections),
            )?;
            binding.set(held.current().and_then(Self::digest));
            held
        };
        if let Some(body) = held.current() {
            require_fits(body).map_err(|refused| if held.of().erases() { name_erase(refused, held.of()) } else { refused })?;
        }
        Ok((Self::new(judged, binding.clone()), RecordedDecision { held, binding }))
    }

    pub fn transaction(&self) -> &ResolvedTransact { self.shared() }

    /// Settles the staging this decision's erase releases. Returns the settled decision with the body that records it.
    pub fn settle_erased_staging(
        &mut self, decision: RecordedDecision, edit: rtdb_fold_persisted::history::StagingRootEdit,
    ) -> Result<RecordedDecision> {
        let decision = decision.materialize()?;
        let Some(entry) = decision.body() else { return Err(crate::errors::invalid_record()) };
        if !Arc::ptr_eq(self.shared(), decision.held.of()) { return Err(crate::errors::invalid_record()); }
        let mut tx = ResolvedTransact::clone(self.transaction());
        let metadata = tx.settle_erased_staging(entry, edit)?;
        tx.check_opens()?;
        // An adapter settlement can rewrite receipt evidence after its row was staged.
        // Only a settlement that preserves that row keeps the staged rows and can renew the binding.
        let kept = tx.receipt() == self.transaction().receipt();
        let renews = replay_step::renews_staged_binding(kept, self.matches(entry));
        let held = decided::Decided::encoded(
            Arc::new(tx), |tx: &Arc<ResolvedTransact>| tx.settled_entry(&metadata, entry),
        )?;
        let binding = Binding::of(if renews { held.current().and_then(Self::digest) } else { None });
        self.settle(Arc::clone(held.of()), kept, binding.clone());
        Ok(RecordedDecision { held, binding })
    }

    fn matches(&self, entry: &rtdb_history::Entry) -> bool {
        self.binding().matches(entry)
    }

    fn digest(entry: &rtdb_history::Entry) -> Option<[u8; 32]> {
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_storage_encoding::schema::Schema;

        // A record writes its owner sections in one order ahead of the batch. The digest takes the number of sections, and
        // the number, length and bytes of each.
        let sections = entry.sections();
        let (batch, prefix) = sections.split_last()?;
        if batch.family() != TxBatch::NAME || batch.schema() != TxBatch::ID {
            return None;
        }
        let mut hash = Sha256::new();
        hash.update((sections.len() as u64).to_le_bytes());
        hash_bound_prefix(&mut hash, prefix)?;
        hash.update((batch.bytes().len() as u64).to_le_bytes());
        hash.update(batch.bytes());
        Some(hash.finalize().into())
    }
}

fn hash_bound_prefix(hash: &mut Sha256, prefix: &[rtdb_storage_encoding::schema::Framed]) -> Option<()> {
    let mut last = 0u8;
    for section in prefix {
        let bound = SectionFamily::of(section.family())?.bound()?;
        if section.schema() != bound_section_schema(bound) { return None; }
        last = bound.after(last)?;
        hash.update([last]);
        hash.update((section.bytes().len() as u64).to_le_bytes());
        hash.update(section.bytes());
    }
    Some(())
}

fn bound_section_schema(bound: rtdb_history::BoundSection) -> rtdb_storage_encoding::schema::SchemaId {
    use rtdb_fold_persisted::{history::StagingRootEdit, sections::RowAddresses};
    use rtdb_format::event::DecisionBinding;
    use rtdb_history::BoundSection;
    use rtdb_storage_encoding::schema::Schema;
    match bound {
        BoundSection::StagingRootEdit => StagingRootEdit::ID,
        BoundSection::RowAddresses => RowAddresses::ID,
        BoundSection::DecisionBinding => DecisionBinding::ID,
    }
}

enum WarmStop {
    /// The log begins at this position, above the next one that was wanted.
    Trimmed(Lsn),
    Failed(Anomaly),
    Regressed(Anomaly),
    Extension(Lsn, ExtensionKind),
    /// This state cannot go on, and one that opens from a newer root can.
    Reopen(Anomaly),
}

#[derive(Default)]
struct FrameEffects {
    publication: Option<(u64, [u8; 32])>,
    coverage: Option<rtdb_fold_persisted::sections::RootCovered>,
    receipt: Option<Receipt>,
}

/// A log with the codec of the database whose frames it is asked for.
#[derive(Clone, Copy)]
struct LogView<'a> {
    log: &'a dyn RtdbLog,
    codec: &'a RecordCodec,
}

struct CheckedEntry {
    /// This entry as the next record of the prefix. Only an entry at the next position under no older epoch has one.
    due: standing::Due,
    admission: Option<SchemaAdmitted>,
    batch: Option<EntryBatch>,
    /// Whether the cut that a restore names is proven. True of an entry that restores nothing.
    proven: bool,
}

impl CheckedEntry {
    fn check_sections(
        due: standing::Due, entry: &Entry<Record>, predecessor: Option<&AdmittedSchemas>, inventory: &SchemaInventory,
        log: Option<LogView<'_>>,
    ) -> Result<Self> {
        require_base_entry(entry)?;
        let admission = entry.sections.decode_section::<SchemaAdmitted>()?;
        if let Some(admission) = &admission {
            inventory.require_reads(admission)?;
        }
        let batch = open_entry_batch(entry, predecessor)?;
        let batch = check_trust_batch(entry, batch, log.and_then(|view| view.codec.cell()))?;
        let proven = crate::restore_proof::proves_restore(&entry.sections, log.map(|view| view.log))?;
        Ok(Self { due, admission, batch, proven })
    }
}

fn open_entry_batch(entry: &Entry<Record>, predecessor: Option<&AdmittedSchemas>) -> Result<Option<EntryBatch>> {
    use rtdb_fold_persisted::{history::{PrincipalRevocationCheckpoint, StagingRootEdit}, sections::TxBatch};
    use rtdb_storage_encoding::schema::Schema;
    if entry.sections.section(TxBatch::NAME).is_none() { return Ok(None); }
    if entry.sections.decode_section::<StagingRootEdit>()?.is_some_and(|edit| edit.decision_time().is_some()) {
        return Err(invalid("A transaction cannot carry a separately timed Stage decision"));
    }
    Ok(EntryBatch::read_with_trust_admission(&entry.sections, || {
        let predecessor = predecessor.ok_or_else(no_retained_admission_basis)?;
        predecessor.require::<TxBatch>()?;
        predecessor.require::<PrincipalRevocationCheckpoint>()
    })?)
}

fn check_trust_batch(entry: &Entry<Record>, batch: Option<EntryBatch>, cell: Option<&str>) -> Result<Option<EntryBatch>> {
    if let Some(EntryBatch::Trust(edit)) = &batch {
        if !matches!(entry.record, Record::Beacon) {
            return Err(invalid("A trust-only batch requires the database's ordered log"));
        }
        if cell.is_some_and(|cell| edit.rows().first().is_none_or(|row| row.cell() != cell)) {
            return Err(invalid("A trust-only batch names another cell"));
        }
    }
    Ok(batch)
}

fn no_retained_admission_basis() -> Anomaly {
    invalid("Retained trust replay requires the authenticated admission basis at its predecessor")
}

enum ReplayPreparation {
    LoadResidency,
    AlreadyPrepared,
}

/// The folded state a replay attempt may change before advancing the applied position.
struct ApplyCandidate<'a> {
    prefix: &'a mut Committed,
    previous: Option<PreparedFold>,
}

struct PreparedFold {
    charges: usize,
    transactions: TransactState,
    prepared_census: Option<PreparedCensus>,
    stream: FrameCoordinates,
    stream_fixed: bool,
    forked: Option<rtdb_storage_encoding::coord::Cut>,
    pending_fork: Option<ForkedBirth>,
    root_publishes: Option<(Option<RootPublished>, RootPublished)>,
    cut: Option<PendingCut>,
    opened_before_publish: bool,
    unrooted_publication: Option<LedgerMark>,
    since_root: SinceRoot,
    witnessed: Option<rtdb_domain::lapse::DurableTimeFact>,
}

impl<'a> ApplyCandidate<'a> {
    fn new(prefix: &'a mut Committed) -> Self {
        let previous = PreparedFold {
            charges: prefix.charges.len(),
            transactions: prefix.transactions.clone(), prepared_census: prefix.prepared_census.clone(),
            stream: prefix.stream, stream_fixed: prefix.stream_fixed, forked: prefix.forked,
            pending_fork: prefix.pending_fork,
            root_publishes: prefix.root_publishes.clone(),
            cut: prefix.cut.clone(), opened_before_publish: prefix.opened_before_publish,
            unrooted_publication: prefix.unrooted_publication.clone(), since_root: prefix.since_root.clone(),
            witnessed: prefix.witnessed,
        };
        Self { prefix, previous: Some(previous) }
    }

    /// Keep charges tentative until every fallible fold has succeeded.
    fn charge(&mut self, bytes: u64) -> Result<()> {
        if self.prefix.charges.add(bytes) { return Ok(()); }
        Err(invalid("The retained log charge exceeds the representable byte count"))
    }
}

impl Drop for ApplyCandidate<'_> {
    fn drop(&mut self) {
        let Some(previous) = self.previous.take() else { return; };
        let prefix = &mut self.prefix;
        prefix.charges.rollback(previous.charges);
        prefix.transactions = previous.transactions;
        prefix.prepared_census = previous.prepared_census;
        prefix.stream = previous.stream;
        prefix.stream_fixed = previous.stream_fixed;
        prefix.forked = previous.forked;
        prefix.pending_fork = previous.pending_fork;
        prefix.root_publishes = previous.root_publishes;
        prefix.cut = previous.cut;
        prefix.opened_before_publish = previous.opened_before_publish;
        prefix.unrooted_publication = previous.unrooted_publication;
        prefix.since_root = previous.since_root;
        prefix.witnessed = previous.witnessed;
    }
}

/// A flush cut between its `FlushCut` and its `RootPublish`: the live rows through `hi` are frozen in their own segment, and
/// the root the cut publishes is the catalog with the cut's publications and `meta`, the fold metadata at the tip the
/// `FlushCut` record at `at` follows. A boundary cut with no row to freeze has no `hi`.
#[derive(Clone)]
pub struct PendingCut {
    pub at: u64,
    pub hi: Option<TransactionKey>,
    pub meta: Arc<DbHead>,
    pub tip: CutTip,
    /// The frame chain at [`Self::through`], which the cut's root must name.
    chain: Option<FrameChain>,
    /// The verified position of the log at [`Self::through`], where this state holds one.
    pub consumed: Option<LogCursor>,
}

/// What a pending cut's root covers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutTip {
    /// The cutting writer's own tip.
    Own,
    /// The boundary `end` that the first record of a takeover follows: the root is the replay basis there.
    Boundary { end: Lsn },
}

/// An applied `RootPublish` and its log position.
#[derive(Clone)]
pub struct RootPublished {
    pub at: Lsn,
    pub root_publish: RootPublish,
    /// The top page the publication names.
    pub root: ObjectRef,
    pub cover: RootCover,
}

/// A root publication that a prefix admitted as its next record ([`Committed::admit_publication`], its only maker).
pub struct AdmittedRoot {
    at: Lsn,
    publish: RootPublish,
    /// `None` for the publication of the root the prefix opened from.
    install: Option<AdmittedImage>,
}

impl AdmittedRoot {
    /// The publication to record, for the record at `at` alone.
    pub fn record_at(self, at: Lsn) -> Option<RootPublish> {
        roots::publication_slot(self.at.0, at.0, self.publish)
    }
}

/// The image a publication names, held by the prefix that admitted it.
struct AdmittedImage {
    image: Arc<BoundedCatalog>,
    cover: RootCover,
    window: std::time::Duration,
    /// The prefix has not installed the image yet.
    fresh: bool,
}

/// What this node knows of the rows a root claims.
#[derive(Clone, Copy, Debug)]
pub enum RootCover {
    /// This node opened from the root, and saw no row it claims.
    Opened,
    /// This node applied the publication with no row and no batch time live at or below its cut.
    Complete(Covered),
    /// This node applied the publication while a batch time it claims was in no file. The log holds that time, so it is
    /// not trimmed for this root. The next cut writes the time, and its root covers it.
    TimesLive,
}

impl RootPublished {
    /// Whether the log below the root may go once its coverage is durable.
    pub fn releases_log(&self) -> bool { replay_step::root_releases_log(matches!(self.cover, RootCover::TimesLive)) }

    /// Whether `publish` names this root again: a root is its `through` and its digest together, and an equal image
    /// published at a later `through` is another root.
    fn names_root_of(&self, root_publish: &RootPublish) -> bool {
        roots::names(self.root_publish.through.0, &self.root_publish.root, root_publish.through.0, &root_publish.root)
    }
}

#[derive(Clone)]
struct SinceRoot {
    /// The last stored page set, including an inherited fork basis before the first local root.
    /// This same allocation identifies the catalog installed by opening or publishing the root.
    delta_base: Option<Arc<BoundedCatalog>>,
    /// Last metadata change still outside the checkpoint, including writes served while a cut uploads.
    metadata: Option<Version>,
}

impl PendingCut {
    /// The committed tip `T` the cut's root covers: the record its `FlushCut` follows.
    pub fn through(&self) -> u64 { Version(self.at).previous_or_first().0 }
}


/// The publication an imported birth root stands for: its catalog, published at position zero.
fn imported_root(imported: &rtdb_fold_persisted::durable_roots::ImportedRoot) -> RootPublished {
    RootPublished {
        at: Lsn(0), root_publish: imported.root_publish.clone(), root: imported.catalog_root(), cover: RootCover::Opened,
    }
}

impl DecodedEntry {
    fn check_import(&self, at: Lsn, state: &Committed) -> Result<()> {
        birth::check(at.0, self.imported.as_deref(), || {
            let root = state.root.as_ref()?;
            let meta = &state.transactions.head().meta;
            Some(birth::Image {
                at: root.at.0, digest: state.imported_digest,
                child: meta.head().basis.database_id(), lost: meta.succeeds_loss(),
                version: root.root_publish.frontier.0, time: root.root_publish.t_through.0,
            })
        }).map_err(invalid_import)
    }
}

/// Folds one witness of a frame into the `newest` fact and answers the bound of a head that held `bound` before
/// ([`newest_fact::fold`]). The already-widened lower bound never falls, as the writer that folded it kept it.
fn fold_fact(
    newest: &mut Option<rtdb_domain::lapse::DurableTimeFact>, bound: Option<Timestamp>, folded: &FoldedWitness,
) -> Timestamp {
    let fact = folded.durable_fact();
    newest_fact::fold(newest, bound, fact, fact.safe_lower_us(), rtdb_domain::lapse::DurableTimeFact::max_floor)
}

/// The publication of another root than the one that this prefix holds or builds.
fn other_root() -> Anomaly { invalid("The publication names a catalog root other than the applied one") }

/// The cover of an admitted root. [`roots::refused`] admits only a positioned cover without live rows, so the coverage was
/// read and is a root's.
fn root_cover(coverage: Option<Cover>) -> Result<RootCover> {
    match coverage {
        Some(Cover::Complete(covered)) => Ok(RootCover::Complete(covered)),
        Some(Cover::TimesLive) => Ok(RootCover::TimesLive),
        Some(Cover::RowsLive) | None => Err(invalid("The published root covers live rows no file it names holds")),
    }
}

fn invalid_import(reason: birth::Refusal) -> Anomaly {
    invalid(match reason {
        birth::Refusal::MissingImage => "The imported genesis has no birth image",
        birth::Refusal::MissingDigest => "Missing imported root commitment",
        birth::Refusal::MissingPredecessor => "The imported image has no predecessor",
        birth::Refusal::Mismatch => "The imported genesis disagrees with the image's predecessor or certified cut",
    })
}

/// The root that the log of `database` goes on from. A log has one from its birth on.
async fn installed_root(log: &dyn RtdbLog, database: DatabaseId) -> Result<DurableRoot> {
    log.durable_root(database).await.map_err(StorageRefusal::anomaly)?
        .ok_or_else(|| invalid("The log of the database names no root"))
}

/// A single-owner publication records its history readers at this root.
fn root_reader_pin(
    head: &rtdb_fold_persisted::head::HeadState, root: &RootPublish,
) -> Option<Timestamp> {
    head.meta.oldest_pin().into_iter().chain([root.reader_lease_floor]).min()
}

impl Committed {

    /// The lower bound on now that the head folded from every witness of its log, equal wherever the replay began.
    pub fn witnessed_bound(&self) -> Option<rtdb_domain::lapse::WitnessedLower> {
        self.transactions.head().meta.witnessed_lo().map(rtdb_domain::lapse::WitnessedLower::from_persisted_widened)
    }

    /// Compact Schema-ID registry retained across WAL replay, recovery, and follower catch-up.
    pub fn wal_schemas(&self) -> &Arc<rtdb_format::batch_ipc::SchemaRegistry> {
        &self.wal_schemas
    }

    /// Segment-scoped emitted schema set for default self-contained compact WAL framing.
    pub fn wal_emitted(&self) -> &Arc<std::sync::RwLock<std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>>> {
        &self.wal_emitted
    }

    /// Returns a passive WAL batch codec backed by this state's compact schema registry and segment emission tracker.
    pub fn wal_batch_codec(&self) -> crate::log_entry::WalBatchCodec {
        crate::log_entry::WalBatchCodec::with_shared_state(
            Arc::clone(&self.wal_schemas),
            Arc::clone(&self.wal_emitted),
        )
    }

    /// The replayable upper bound for a publication's horizon.
    /// The serving writer also checks the leases in its epoch before appending.
    pub fn compaction_horizon(&self) -> Timestamp {
        let head = self.transactions.head();
        Timestamp(control_order::horizon(
            head.catalog().fold().read_floor().0,
            head.meta.oldest_scoped_hold_floor().map(|held| held.0),
            head.meta.oldest_pin().map(|pinned| pinned.0),
        ))
    }

    fn checkpoint_image(
        &self, catalog: &rtdb_fold_persisted::catalog::BoundedCatalog, head: &DbHead,
    ) -> Result<rtdb_fold_persisted::catalog::BoundedCatalog> {
        catalog.with_head_image_with(head, self.head_extension, &self.readable_schemas)
    }

    /// The last stored page set, including an inherited fork basis before the first local root.
    pub fn delta_base(&self) -> Option<&Arc<BoundedCatalog>> { self.since_root.delta_base.as_ref() }

    /// A root can be reused only while its installed catalog is still the head's catalog.
    /// Compare after publication has folded its own floor, without rebuilding the checkpoint image.
    fn catalog_dirty_since_root(&self) -> bool {
        self.delta_base().is_none_or(|base| !Arc::ptr_eq(base, self.transactions.head().catalog()))
    }

    /// The cut already has an image exactly when the installed catalog still names it.
    /// Both the writer and replay reuse its bytes and all of its publication facts.
    pub fn publication_at(&self, through: Lsn) -> Option<&RootPublish> {
        let dirty = self.catalog_dirty_since_root();
        self.newest_root().map(|root| &root.root_publish)
            .filter(|publish| replay_step::publication_reusable_at(publish.through.0, through.0, dirty))
    }

    /// What this prefix makes of `publish` as the record at `lsn`, the next one. Replay installs only the answer, and the
    /// writer appends a root's record only from one ([`AdmittedRoot`]), so no publication that a replay of the log would
    /// refuse is ever acknowledged, and every one names the image of a prefix that held it.
    pub async fn admit_publication(&self, lsn: Lsn, publish: RootPublish) -> Result<AdmittedRoot> {
        let version = self.version_at(Lsn(publish.through.0)).ok().map(|version| version.0);
        if !roots::on_stream(publish.through.0, lsn.0, publish.frontier.0, version) {
            return Err(invalid("The publication does not name a preceding cut on this stream"));
        }
        // The opened flush root's own `RootPublish` is folded into the state it opened.
        let own = self.root.as_ref().filter(|root| root.names_root_of(&publish));
        let rooted = self.rooted_catalog(lsn);
        let differs = own.is_some_and(|root| root.root_publish != publish);
        if replay_step::publication_conflicts_existing(self.opened_before_publish, rooted, own.is_some(), differs) {
            return Err(invalid("The publication changes the facts of an existing root"));
        }
        let folded = replay_step::publication_already_folded(rooted, self.opened_before_publish, own.is_some());
        let install = if folded { None } else { Some(self.admit_image(lsn, &publish).await?) };
        Ok(AdmittedRoot { at: lsn, publish, install })
    }

    /// The image `publish` names, as this prefix holds it.
    async fn admit_image(&self, lsn: Lsn, publish: &RootPublish) -> Result<AdmittedImage> {
        let through = Lsn(publish.through.0);
        let cut = self.cut.as_ref();
        let positioned = roots::positioned(lsn.0, through.0, publish.frontier.0, cut.map(|cut| cut.through()));
        let head = self.transactions.head();
        // The writer publishes a complete root only. Over a live batch time the database still opens: every row is in a
        // file, and the time is live here until the next cut writes it. An unpositioned publication is refused before
        // its coverage is read.
        let coverage = if positioned { Some(head.coverage(publish.frontier)?.root) } else { None };
        let meta = cut.map_or(head.meta.as_ref(), |cut| cut.meta.as_ref());
        if let Some(refused) = self.refused_publication(positioned, coverage.as_ref(), meta, publish) {
            return Err(Self::publication_refusal(refused));
        }
        let cover = root_cover(coverage)?;
        let fresh = self.publication_at(through).is_none();
        let image = self.publication_image(meta, publish).await?;
        let window = meta.readable_window();
        let mut unpinned = image.fold().clone();
        unpinned.fold_publish(publish.t_through, window, None);
        if !roots::lease_within(publish.reader_lease_floor.0, unpinned.read_floor().0) {
            return Err(invalid("The published reader lease floor exceeds the history floor"));
        }
        Ok(AdmittedImage { image, cover, window, fresh })
    }

    /// The step's admission (Lean `PublicationStep.factsAdmit`), each fact read off the applied head. `meta` is that of the
    /// pending cut, or the head's where no cut is pending.
    fn refused_publication(
        &self, positioned: bool, coverage: Option<&Cover>, meta: &DbHead, publish: &RootPublish,
    ) -> Option<roots::Refused> {
        let through = Lsn(publish.through.0);
        let cut = self.cut.as_ref();
        roots::refused(
            positioned,
            matches!(coverage, Some(Cover::RowsLive)),
            self.publication_at(through).is_some_and(|previous| previous != publish),
            self.catalog_dirty_since_root() && self.newest_root().is_some_and(|root| root.names_root_of(publish)),
            cut.map_or(self.chain, |cut| cut.chain).is_some_and(|chain| chain.names(through.0, &publish.chain)),
            publish.t_through == meta.head().system_time,
        )
    }

    fn publication_refusal(refused: roots::Refused) -> Anomaly {
        match refused {
            roots::Refused::Unpositioned => invalid("The publication names a position other than the one its root covers"),
            roots::Refused::RowsLive => invalid("The published root covers live rows no file it names holds"),
            roots::Refused::Conflicting => invalid("The publication changes the facts of an existing root"),
            roots::Refused::RenamesDirty => invalid("The re-published root is not the applied catalog"),
            roots::Refused::OtherChain => invalid("The publication names another frame chain than the one replayed through its cut"),
            roots::Refused::TimeMismatch => other_root(),
        }
    }

    /// The image that an admitted publication installs: the one the head holds, or a new one that names its files.
    async fn publication_image(&self, meta: &DbHead, publish: &RootPublish) -> Result<Arc<BoundedCatalog>> {
        let mismatch = other_root;
        let head = self.transactions.head();
        let image = match self.publication_at(Lsn(publish.through.0)) {
            Some(_) => Arc::clone(head.catalog()),
            None => {
                let base = self.delta_base().map_or(0, |base| base.next_page());
                let image = self.checkpoint_image(head.catalog(), meta)?;
                Arc::new(image.for_publication(base, publish).await?.ok_or_else(mismatch)?)
            }
        };
        // The step's image fact (Lean `PublicationStep.Admission.imageMatches`): the image installed, the existing root's
        // or the one built for the publication, reproduces the publication's top and fold digests (`readback::same_image`).
        if image.matches_publication(publish).ok() != Some(true) { return Err(mismatch()); }
        Ok(image)
    }

    fn install_publication(&mut self, admitted: AdmittedRoot) -> Result<()> {
        let AdmittedRoot { at: lsn, publish, install } = admitted;
        self.opened_before_publish = false;
        self.cut = None;
        let Some(AdmittedImage { mut image, cover, window, fresh }) = install else { return Ok(()) };
        let head = self.transactions.head();
        let root = ObjectRef {
            name: rtdb_catalog::page_names::root_name(image.database_id(), publish.through), digest: publish.root,
        };
        if fresh {
            Arc::make_mut(&mut image).release_stored_bodies();
            let installed = head.with_checkpoint_image(&image, publish.t_through, window, root_reader_pin(head, &publish));
            self.transactions.rebase(installed)?;
        }
        self.unrooted_publication = None;
        self.since_root = SinceRoot {
            delta_base: Some(Arc::clone(self.transactions.head().catalog())),
            metadata: roots::pending_metadata(self.since_root.metadata.map(|at| at.0), publish.frontier.0).map(Version),
        };
        let newest = RootPublished { at: lsn, root, root_publish: publish, cover };
        let renames = self.root_publishes.as_ref().is_some_and(|(_, current)| current.names_root_of(&newest.root_publish));
        self.root_publishes = Some(roots::rotate(self.root_publishes.take(), newest, renames));
        Ok(())
    }

    /// Whether the newest root still covers both the catalog and the head metadata.
    pub fn names_newest_root(&self) -> bool {
        replay_step::names_newest_root_state(
            self.root_publishes.is_some(), self.cut.is_some(),
            self.catalog_dirty_since_root(), self.since_root.metadata.is_some(),
        )
    }

    /// Certify an unchanged complete prefix without moving it into replay. The answer is the end of the log that was found there.
    pub async fn verify_unchanged_head(&self, log: &dyn RtdbLog, codec: &RecordCodec) -> Result<Option<Lsn>> {
        if self.tail.is_none() {
            return Ok(None);
        }
        let head = log.tip(codec.database_id()).await.map_err(StorageRefusal::anomaly)?;
        self.verify_unchanged_head_at(log, codec, head).await
    }

    /// Certify an unchanged complete prefix against a freshly read log tip `head` without querying `log.tip()` again.
    pub async fn verify_unchanged_head_at(&self, log: &dyn RtdbLog, codec: &RecordCodec, head: Lsn) -> Result<Option<Lsn>> {
        if self.tail.is_none() {
            return Ok(None);
        }
        match replay_order::resume(self.head.0, head.0, false) {
            replay_order::Resume::Regressed => return Err(rtdb_log::errors::tip_regressed(head, self.head)),
            replay_order::Resume::Current => (),
            replay_order::Resume::Verify | replay_order::Resume::Advance(_) => return Ok(None),
        }
        let Some(frame) = frame_at(log, codec.database_id(), self.head).await? else { return Ok(None); };
        if self.replayed_anchor(codec, self.head, &frame).await?.is_none() {
            return Err(rtdb_log::errors::record_changed(self.head));
        }
        Ok(Some(head))
    }

    /// Evidence of a journalled publication for promotion from a different opening.
    /// The synthetic publication installed at the opening cut has no such record.
    pub fn contains_root_publish(&self, root_publish: &RootPublish) -> bool {
        let applied = |root: &RootPublished| {
            roots::journals(root.at.0, root_publish.through.0, self.head.0, &root.root_publish == root_publish)
        };
        self.root_publishes.as_ref().is_some_and(|(older, newest)| {
            applied(newest) || older.as_ref().is_some_and(applied)
        })
    }

    /// Whether this pre-warmed prefix's committed tip frame is the one that the log holds at `self.head`, so the log
    /// continues the same branch rather than a restored or replaced one.
    pub async fn verify_branch_prefix(&self, log: &dyn RtdbLog, codec: &RecordCodec) -> Result<bool> {
        // The caller can reuse an exact opening root separately. An extension requires a retained tip.
        if self.records.is_empty() {
            return Ok(false);
        }
        let Some(frame) = frame_at(log, codec.database_id(), self.head).await? else { return Ok(false) };
        self.replayed_anchor(codec, self.head, &frame).await.map(|digest| digest.is_some())
    }

    /// A state over `head`, with no log record applied yet.
    ///
    /// The standing starts at the opened head's own cut, and equals the head's cut between any two folds: only a fold moves
    /// the cut (`Held::appended`), and every other change of the head goes through
    /// `Held::replaced`, which refuses another cut. A fold that fails rolls the head back and leaves the standing. So the
    /// check in [`Committed::shown`] refuses no valid replay.
    pub async fn over(head: HeadState, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration, floor: Lsn, root: Option<RootPublished>) -> Result<Self> {
        let head = over_head_with_root(head, root.as_ref())?;
        let predecessor = floor.previous().ok_or_else(|| invalid("Replay starts after a physical cut"))?;
        let standing = over_standing(&head, predecessor, root.as_ref())?;
        let fixed = if let Some(root) = &root {
            Some(FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier)?)
        } else if head.meta.is_forked() && predecessor == Lsn(0) {
            let first = head.meta.fork_line_start(rtdb_storage_encoding::coord::Lsn(floor.0))?;
            Some(FrameCoordinates::aligned_at(floor, first)?)
        } else {
            None
        };
        let chain = match &root {
            Some(root) => Some(published_chain(&root.root_publish)),
            None if predecessor == Lsn(0) =>
                Some(seeded_chain(Uuid::from_bytes(head.meta.head().basis.database_id()), predecessor)),
            None => None,
        };
        Self::assemble_over(head, catalogs, receipt_retention, floor, predecessor, standing, fixed, chain, root)
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble_over(
        head: HeadState, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        floor: Lsn, predecessor: Lsn, standing: standing::Standing,
        fixed: Option<FrameCoordinates>, chain: Option<FrameChain>, root: Option<RootPublished>,
    ) -> Result<Self> {
        let root_publishes = root.clone().map(|root| (None, root));
        let delta_base = root.as_ref().map(|_| Arc::clone(head.catalog()));
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&catalogs.store), INDEX_READ_BUFFER_BYTES, Arc::clone(&catalogs.monotonic),
        ));
        Ok(Self {
            transactions: TransactState::new(head, Arc::clone(&catalogs.memory)).with_reports(Arc::clone(&catalogs.reports)).with_adapter_receipt_retention(receipt_retention),
            head_extension: catalogs.head_extension,
            readable_schemas: catalogs.schemas()?, wal_schemas: Arc::new(rtdb_format::batch_ipc::SchemaRegistry::new()),
            wal_emitted: Arc::new(std::sync::RwLock::new(std::collections::BTreeSet::new())),
            prepared_census: None, erase_reader: Arc::clone(&catalogs.erase_reader), buffers,
            floor, last_masking: predecessor, head: predecessor, recorded_cut: None, imported_digest: None,
            epoch: WriterEpoch(0), standing, forked: None, pending_fork: None,
            records: Vec::new(), entry_sections: Vec::new(), charges: charges::empty(),
            stream: fixed.unwrap_or_default(),
            stream_fixed: fixed.is_some(),
            root, root_publishes, root_history: Default::default(), cut: None,
            opened_before_publish: false, unrooted_publication: None,
            since_root: SinceRoot { delta_base, metadata: None },
            witnessed: None, tail: None, consumed: None, opened: predecessor,
            resident_frames: frame_index::empty(), chain,
        })
    }

    /// The newest masking record at or below [`Self::head`]. A state that opened without evidence for the records below it
    /// answers their last position, which no masking record of them passes.
    pub fn last_masking(&self) -> Lsn { self.last_masking }

    /// The signed origin required by the registered birth image.
    pub fn pending_fork(&self) -> Option<ForkedBirth> { self.pending_fork }

    /// The state a `Cold` head's root opens to, with no record of the log applied yet: the database's position is the
    /// root's `through`, and replay continues above it. It takes only a root this build opened (`Opened`), so the state
    /// it folds is one that a base of this build's fold encoder names.
    pub async fn from_cold(
        database: Uuid, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        opened: &rtdb_fold_persisted::durable_roots::Opened<rtdb_fold_persisted::durable_roots::ColdRoot>,
    ) -> Result<Self> {
        let mut state = Self::from_cold_kind(database, catalogs, receipt_retention, opened.root()).await?;
        state.last_masking = opened.last_masking();
        Ok(state)
    }

    async fn from_cold_kind(
        database: Uuid, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        cold: &rtdb_fold_persisted::durable_roots::ColdRoot,
    ) -> Result<Self> {
        use rtdb_fold_persisted::durable_roots::ColdRoot;
        match cold {
            ColdRoot::Empty { window, lost, .. } =>
                Self::from_cold_empty(database, catalogs, receipt_retention, *window, *lost).await,
            ColdRoot::Root(root) => Self::from_cold_root(database, catalogs, receipt_retention, root, cold).await,
            ColdRoot::Imported(imported) => Self::from_cold_imported(database, catalogs, receipt_retention, imported, cold).await,
            ColdRoot::Fork(fork) => {
                let birth = rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth::require(
                    catalogs.store.as_ref(), database, fork,
                ).await?;
                use rtdb_history::lineage::{ForkOrigin, ForkPoint, LossStart};
                let (head, cut) = rtdb_fold_persisted::catalog::roots::open_fork_birth(&birth, catalogs).await?;
                let first_lsn = birth.image().through.next().ok_or_else(rtdb_log::errors::exhausted)?;
                let mut state = Self::over(head, catalogs, receipt_retention, first_lsn, None).await?;
                let point = ForkPoint { cut };
                let origin = match fork.cut {
                    rtdb_fold_contract::durable_roots::ForkCut::DeclaredLoss { lost, .. } =>
                        ForkOrigin::SucceedsLoss { lost: lost.into(), start: LossStart::At(point) },
                    _ => ForkOrigin::Branch { from: cut.basis },
                };
                state.pending_fork = Some(ForkedBirth::new(database.into(), origin, fork.terms)?);
                state.finish_cold_fork(fork, cold)
            }
        }
    }

    fn finish_cold_fork(
        mut self, fork: &rtdb_fold_persisted::durable_roots::ForkRoot, cold: &rtdb_fold_persisted::durable_roots::ColdRoot,
    ) -> Result<Self> {
        self.born_with_window(fork.window)?;
        self.since_root.delta_base = Some(Arc::clone(self.transactions.head().catalog()));
        self.require_depth(cold)?;
        Ok(self)
    }

    async fn from_cold_empty(
        database: Uuid, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        window: std::time::Duration, lost: Option<Uuid>,
    ) -> Result<Self> {
        let head = rtdb_fold_persisted::catalog::roots::empty(database, catalogs);
        let mut meta = DbHead::clone(&head.meta);
        if let Some(lost) = lost { meta = meta.succeeding_loss(*lost.as_bytes()); }
        let head = head.with_meta(Arc::new(meta));
        let mut state = Self::over(head, catalogs, receipt_retention, Lsn(1), None).await?;
        state.stream_fixed = true;
        state.born_with_window(window)?;
        Ok(state)
    }

    async fn from_cold_root(
        database: Uuid, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        root: &rtdb_fold_persisted::durable_roots::RootRef, cold: &rtdb_fold_persisted::durable_roots::ColdRoot,
    ) -> Result<Self> {
        let mut state = Self::from_root_object(database, catalogs, receipt_retention, root.root_publish.clone()).await?;
        state.inherit_roots(root.history.resume(root.root_publish.through.0)?);
        state.require_depth(cold)?;
        Ok(state)
    }

    async fn from_cold_imported(
        database: Uuid, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        imported: &rtdb_fold_persisted::durable_roots::ImportedRoot, cold: &rtdb_fold_persisted::durable_roots::ColdRoot,
    ) -> Result<Self> {
        let head = rtdb_fold_persisted::catalog::roots::open_imported_birth(database, imported, catalogs).await?;
        let mut state = Self::over_published(head, catalogs, receipt_retention, imported_root(imported)).await?;
        state.imported_digest = Some(rtdb_log::root_digest(&cold.encode()?));
        state.inherit_roots(rtdb_reclaim_ledger::root_history::RootHistory::imported_birth(imported.root_publish.root));
        state.require_depth(cold)?;
        Ok(state)
    }

    /// Opens a stored root object and resumes at its covered cut. Its flush publications may lie in the retained
    /// suffix even though their catalog effects are already present in the object.
    pub async fn from_root_object(
        database: Uuid, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration, publish: RootPublish,
    ) -> Result<Self> {
        let object = rtdb_fold_persisted::catalog::roots::root(database, &publish);
        let head = rtdb_fold_persisted::catalog::roots::open(object, &publish, catalogs).await?;
        let root = RootPublished { at: Lsn(publish.through.0), root_publish: publish, root: object, cover: RootCover::Opened };
        let mut state = Self::over_published(head, catalogs, receipt_retention, root).await?;
        state.opened_before_publish = true;
        Ok(state)
    }

    /// The published root's retention advances as it did on the writer. Replay starts above the root's position.
    async fn over_published(
        head: HeadState, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration, root: RootPublished,
    ) -> Result<Self> {
        Self::over(head, catalogs, receipt_retention, root.at.next().ok_or_else(rtdb_log::errors::exhausted)?, Some(root)).await
    }

    /// Folds the window a database is born with, ahead of its first record, so its first cut's floor trails by it.
    fn born_with_window(&mut self, window: std::time::Duration) -> Result<()> {
        let micros = u64::try_from(window.as_micros())
            .map_err(|_| Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, "A history window exceeds the microsecond range"))?;
        let window = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros })?;
        self.transactions.fold_control(|meta| meta.fold_control(&window, meta.head().basis.position()))
    }

    /// The root and fold agree on the depth of shared ancestry.
    fn require_depth(&self, cold: &rtdb_fold_persisted::durable_roots::ColdRoot) -> Result<()> {
        if !replay_step::fork_depth_matches(self.transactions.head().meta.fork_depth(), cold.depth()) {
            return Err(Anomaly::from_code(crate::errors::FORK_DEPTH_MISMATCH, "A root's fork depth is not the one its fold carries"));
        }
        Ok(())
    }

    pub async fn read_through(
        log: &dyn RtdbLog, codec: &RecordCodec,
        catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        end: Lsn,
        previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        let Some(state) = previous else {
            let state = Self::open(log, codec, catalogs, receipt_retention, end, None).await
                .map_err(|error| ReplayError::failed(error, None))?;
            return state.read_on(log, codec, catalogs, receipt_retention, end, None).await;
        };
        match replay_order::resume(state.head.0, end.0, !state.records.is_empty()) {
            replay_order::Resume::Regressed => Err(ReplayError::Regressed(rtdb_log::errors::tip_regressed(end, state.head))),
            replay_order::Resume::Current => Ok(state),
            replay_order::Resume::Verify => {
                let verify = Some(state.head);
                state.read_on(log, codec, catalogs, receipt_retention, end, verify).await
            }
            replay_order::Resume::Advance(_) => state.read_on(log, codec, catalogs, receipt_retention, end, None).await,
        }
    }

    /// Reads the log to its end, and answers the end it read to. No other reading of the log says what the prefix holds.
    pub async fn read_head(
        log: &dyn RtdbLog, codec: &RecordCodec, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        previous: Option<Self>,
    ) -> std::result::Result<(Self, Lsn), ReplayError> {
        let end = match log.tip(codec.database_id()).await {
            Ok(end) => end,
            Err(refusal) => return Err(ReplayError::failed(refusal.anomaly(), previous)),
        };
        Self::read_through(log, codec, catalogs, receipt_retention, end, previous).await.map(|state| (state, end))
    }

    /// Applies the records above the head through `end`. `verify` is the head itself, where the record that the log holds
    /// there is compared first.
    async fn read_on(
        self, log: &dyn RtdbLog, codec: &RecordCodec, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        end: Lsn, mut verify: Option<Lsn>,
    ) -> std::result::Result<Self, ReplayError> {
        let mut state = self;
        loop {
            let (error, collected) = match state.resume(log, codec, end, &mut verify).await {
                Ok(()) => return state.finish_read(end, verify.is_some()),
                Err(WarmStop::Trimmed(floor)) => (trimmed(floor), false),
                Err(WarmStop::Reopen(error)) => {
                    let collected = rtdb_fold_persisted::errors::is_collected_root_page(&error);
                    (error, collected)
                }
                Err(WarmStop::Failed(error)) => return Err(ReplayError::failed(error, Some(state))),
                Err(WarmStop::Regressed(error)) => return Err(ReplayError::Regressed(error)),
                Err(WarmStop::Extension(at, kind)) => return Err(ReplayError::extension(state, at, end, kind)),
            };
            state = Self::reopen_after_stop(state, log, codec, catalogs, receipt_retention, end, error, collected).await?;
            verify = None;
        }
    }

    async fn reopen_after_stop(
        state: Self, log: &dyn RtdbLog, codec: &RecordCodec, catalogs: &ReplayCatalogs,
        receipt_retention: std::time::Duration, end: Lsn, error: Anomaly, collected: bool,
    ) -> std::result::Result<Self, ReplayError> {
        let expected = state.stream_fixed.then_some(state.stream);
        let mut newer = Self::open(log, codec, catalogs, receipt_retention, end, expected).await
            .map_err(|error| ReplayError::failed(error, None))?;
        // A superseded root above the installed one can be collected as soon as a newer root is
        // published in the register, even while unarchived log packets keep the installed durable
        // root behind. Reopen from the newest published root at or below `end` when the installed
        // root did not advance.
        if collected && !replay_step::opening_advances(state.opened.0, newer.opened.0)
            && let Some(published) = Self::open_published(codec, catalogs, receipt_retention, end, expected).await
                .map_err(|error| ReplayError::failed(error, None))?
        {
            newer = published;
        }
        // Each opening starts from a newer root than the last, so this ends.
        if !replay_step::opening_advances(state.opened.0, newer.opened.0) { return Err(ReplayError::failed(error, None)); }
        Ok(newer)
    }

    async fn resume(
        &mut self, log: &dyn RtdbLog, codec: &RecordCodec, end: Lsn, verify: &mut Option<Lsn>,
    ) -> std::result::Result<(), WarmStop> {
        let started = self.head;
        while replay_step::needs_scan(verify.is_some(), self.head.0, end.0) {
            match self.scan(log, codec, end, verify).await {
                Ok(()) => break,
                Err(WarmStop::Trimmed(floor)) => {
                    self.retain_after_trim(*verify, end, floor)?;
                    *verify = None;
                    self.trim_to(floor);
                }
                Err(stop) => return Err(stop),
            }
        }
        // Only a root that this state knows can have been installed, so nothing else asks the log for one.
        let published = self.newest_root().map(|root| root.root_publish.through);
        if replay_step::refresh_root(started.0, self.head.0, published.map(|at| at.0), self.floor.0)
            && let Ok(Some(root)) = log.durable_root(codec.database_id()).await
        {
            self.observe_root(&root);
        }
        Ok(())
    }

    fn retain_after_trim(&self, verify: Option<Lsn>, end: Lsn, floor: Lsn) -> std::result::Result<(), WarmStop> {
        let unread = replay_step::first_unread(verify.map(|at| at.0), self.head.0)
            .map(Lsn).ok_or_else(rtdb_log::errors::exhausted).map_err(WarmStop::Failed)?;
        match replay_order::after_trim(unread.0, verify.map(|at| at.0), end.0, floor.0) {
            replay_order::TrimProgress::RetainPrefix => Ok(()),
            replay_order::TrimProgress::Restart => Err(WarmStop::Reopen(trimmed(floor))),
            replay_order::TrimProgress::Unavailable => Err(WarmStop::Failed(trimmed(floor))),
        }
    }

    /// Both fence sites share the retry order of `RTDB.Recovery.FencedScan.retry_prefix`.
    async fn scan(
        &mut self, log: &dyn RtdbLog, codec: &RecordCodec, end: Lsn, verify: &mut Option<Lsn>,
    ) -> std::result::Result<(), WarmStop> {
        let database = codec.database_id();
        let mut next = replay_step::first_unread(verify.map(|at| at.0), self.head.0)
            .map(Lsn).ok_or_else(rtdb_log::errors::exhausted).map_err(WarmStop::Failed)?;
        let mut stream = None;
        while let Some(frame) = Self::scan_frame(log, database, next, end, &mut stream).await? {
            if let Some(at) = verify.take() {
                self.compare_anchor(LogView { log, codec }, at, &frame, verify).await?;
            } else {
                self.apply_frame(LogView { log, codec }, next, &frame).await?;
            }
            if next == end { break; }
            next = next.next().ok_or_else(rtdb_log::errors::exhausted).map_err(WarmStop::Failed)?;
        }
        Ok(())
    }

    async fn scan_frame(
        log: &dyn RtdbLog, database: DatabaseId, next: Lsn, end: Lsn, stream: &mut Option<rtdb_log::Frames>,
    ) -> std::result::Result<Option<Frame>, WarmStop> {
        let mut retries = 0;
        loop {
            let refusal = match Self::read_scan_frame(log, database, next, end, stream).await {
                Ok(frame) => return Ok(frame),
                Err(refusal) => refusal,
            };
            let fenced = matches!(refusal, StorageRefusal::Fenced);
            let stop = stopped(log, database, next, refusal.anomaly()).await;
            retries = replay_step::retry_scan(fenced, matches!(stop, WarmStop::Trimmed(_)), retries).ok_or(stop)?;
            Self::yield_once().await;
            *stream = None;
        }
    }

    async fn yield_once() {
        let mut yielded = false;
        std::future::poll_fn(move |cx| {
            if yielded {
                std::task::Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }).await;
    }

    async fn read_scan_frame(
        log: &dyn RtdbLog, database: DatabaseId, next: Lsn, end: Lsn, stream: &mut Option<rtdb_log::Frames>,
    ) -> std::result::Result<Option<Frame>, StorageRefusal> {
        let frames = match stream {
            Some(frames) => frames,
            None => stream.insert(log.read(database, next, end)?),
        };
        if next > end { return Ok(None); }
        next_frame(frames, next, StorageRefusal::Transient).await.map(Some)
    }

    async fn compare_anchor(
        &mut self, view: LogView<'_>, at: Lsn, frame: &Frame, verify: &mut Option<Lsn>,
    ) -> std::result::Result<(), WarmStop> {
        match self.replayed_anchor(view.codec, at, frame).await {
            Ok(Some(digest)) => self.tail = Some(digest),
            Ok(None) => return Err(WarmStop::Regressed(rtdb_log::errors::record_changed(at))),
            Err(error) => {
                *verify = Some(at);
                return Err(stopped(view.log, view.codec.database_id(), at, error).await);
            }
        }
        Ok(())
    }

    async fn apply_frame(&mut self, view: LogView<'_>, at: Lsn, frame: &Frame) -> std::result::Result<(), WarmStop> {
        let refuse = |error| match ExtensionKind::from_anomaly(&error) {
            Some(kind) => WarmStop::Extension(at, kind),
            None => WarmStop::Failed(refused_at(error, at)),
        };
        let Some(opening) = crate::log_entry::decode(view.codec, at, frame, OpeningPurpose::OrderedReplay).await.map_err(refuse)? else {
            return Err(stopped(view.log, view.codec.database_id(), at, erased_record(at)).await);
        };
        let stored = <[u8; 32]>::from(Sha256::digest(&frame.body));
        opening.check_import(at, self).map_err(|error| WarmStop::Failed(refused_at(error, at)))?;
        if let Err(error) = self.apply_log(view.log, view.codec, at, opening.entry, opening.charge).await {
            // The objects of an older root (its top, sketch, or lazy table/index pages) go once a newer
            // root is installed or published in the register.
            if error.code == rtdb_fold_persisted::errors::ROOT_COLLECTED {
                return Err(WarmStop::Reopen(error));
            }
            if rtdb_fold_persisted::errors::is_collected_root_page(&error) {
                return Err(WarmStop::Reopen(refused_at(error, at)));
            }
            return Err(refuse(error));
        }
        self.read_back(stored, opening.digest).map_err(WarmStop::Regressed)
    }

    /// An exhausted stream can release a read only at its exact target
    /// and after comparison of every required warm anchor.
    fn finish_read(self, end: Lsn, pending_anchor: bool) -> std::result::Result<Self, ReplayError> {
        match replay_order::resume(self.head.0, end.0, pending_anchor) {
            replay_order::Resume::Current => Ok(self),
            replay_order::Resume::Regressed => Err(ReplayError::Regressed(rtdb_log::errors::tip_regressed(end, self.head))),
            replay_order::Resume::Verify | replay_order::Resume::Advance(_) =>
                Err(ReplayError::failed(StorageRefusal::Transient.anomaly(), Some(self))),
        }
    }

    /// Opens the image of the root that the log goes on from, which serves every read at or after its cut
    /// (`Logkeeper.Fold.Fold.clean_reads`). The records above it are at most one flush cut and the unpublished budget. A
    /// root that the log records above the installed one is replayed as any other record.
    async fn open(
        log: &dyn RtdbLog, codec: &RecordCodec, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration, end: Lsn,
        expected: Option<FrameCoordinates>,
    ) -> Result<Self> {
        let root = installed_root(log, codec.database_id()).await?;
        let through = root.cursor().through();
        if !replay_order::admits_checkpoint(through.0, end.0) {
            return Err(trimmed(through.next().ok_or_else(rtdb_log::errors::exhausted)?));
        }
        let image = rtdb_fold_persisted::durable_roots::StoredRoots(catalogs.store.as_ref())
            .image_of_root(codec.database(), &root).await?
            .ok_or_else(|| invalid("The installed root of the log names no image"))?;
        let mut state = Self::from_cold(codec.database(), catalogs, receipt_retention, &image.opened()?).await?;
        if state.head != through { return Err(invalid("The image of the installed root ends at another position")); }
        if let Some(stream) = expected { stream.check_aligned(state.head, state.version_at(state.head)?)?; }
        state.consumed = Some(root.cursor().clone());
        Ok(state)
    }

    /// Opens the newest published root recorded in the root register at or below `end`, for when an older
    /// root's page was collected before the log's installed durable root advanced past it.
    async fn open_published(
        codec: &RecordCodec, catalogs: &ReplayCatalogs, receipt_retention: std::time::Duration,
        end: Lsn, expected: Option<FrameCoordinates>,
    ) -> Result<Option<Self>> {
        let Some(image) = rtdb_fold_persisted::durable_roots::publication::PublishedCut::newest_image_through(
            catalogs.store.as_ref(), codec.database(), end,
        ).await? else {
            return Ok(None);
        };
        let through = image.through;
        if !replay_order::admits_checkpoint(through.0, end.0) {
            return Ok(None);
        }
        let state = Self::from_cold(codec.database(), catalogs, receipt_retention, &image.opened()?).await?;
        if state.head != through { return Err(invalid("The image of the published root ends at another position")); }
        if let Some(stream) = expected { stream.check_aligned(state.head, state.version_at(state.head)?)?; }
        Ok(Some(state))
    }

    /// The log position a restorable floor at `version` lies at in this database's own log (engine audit A9): the physical
    /// boundary a raise of the floor is judged at ([`rtdb_log::Admin::trim`]). Home's log of a
    /// database of shards holds home's frames at versions no one offset maps, so it is home's last frame at or below the
    /// floor; at one stream it is the version's own position. A floor at the line's start lies at position 0, and so does one
    /// below it, which a fork child inherits: this log holds nothing under such a floor.
    pub fn floor_lsn(&self, version: Version) -> Result<Lsn> {
        if version <= self.stream.version(Lsn(0))? {
            return Ok(Lsn(0));
        }
        self.stream.own_lsn(version)
    }

    /// Lets go of the records that `root` covers. The log goes on from it, so it holds them no longer. A root above the head
    /// is left to the replay that reaches it.
    pub fn observe_root(&mut self, root: &DurableRoot) {
        let cursor = root.cursor();
        let local = cursor.database().0 == self.transactions.cut().basis.database_id();
        if let Some(floor) = replay_step::observed_floor(
            local, cursor.through().0, self.head.0, cursor.next().map(|at| at.0), self.floor.0,
        ) {
            self.trim_to(Lsn(floor));
        }
    }

    /// Drops the records a trim below `floor` removed.
    fn trim_to(&mut self, floor: Lsn) {
        let removed = rows_below::rows_below(self.floor.0, floor.0, self.records.len());
        self.records.drain(..removed);
        self.entry_sections.drain(..removed);
        self.root_history.trim(floor.0);
        self.charges.trim(removed);
        self.floor = floor;
        self.resident_frames.trim(floor.0);
        if let Some((previous, _)) = self.root_publishes.as_mut()
            && previous.as_ref().is_some_and(|previous| !roots::keeps_older(previous.at.0, floor.0))
        {
            *previous = None;
        }
    }

    /// The newest root the head reflects: the newest applied `RootPublish`, else the one this state was opened from.
    /// Leases and jobs name it; `root` stays the boundary of what replay skipped.
    pub fn newest_root(&self) -> Option<&RootPublished> {
        self.root_publishes.as_ref().map(|(_, newest)| newest).or(self.root.as_ref())
    }

    /// Whether the log above the newest root published files that root does not name, or dropped sketches, so that the
    /// next root names pages no erase job reached. Each job walks the files of registered roots.
    pub fn holds_unrooted_publication(&self) -> bool { self.unrooted_publication.is_some() }

    /// The erases that every such file was masked under. An erase past this mark still owes the next root its job.
    pub fn unrooted_mark(&self) -> Option<&LedgerMark> { self.unrooted_publication.as_ref() }

    /// Takes in a record that no root names yet, whose files were masked under `masked`. A record that does not say so counts as
    /// masked under none.
    fn holds_unrooted(&mut self, masked: Option<LedgerMark>) {
        let masked = masked.unwrap_or_else(LedgerMark::empty);
        self.unrooted_publication = Some(match self.unrooted_publication.take() {
            Some(held) => held.earliest(&masked),
            None => masked,
        });
    }

    /// The position through which the opened root already holds every record's effect.
    fn rooted_through(&self) -> Option<Version> {
        self.root.as_ref().map(|root| root.root_publish.frontier)
    }

    /// The charges of every record above the log floor: the bytes the keeper quota holds for this prefix.
    pub fn retained_bytes(&self) -> u64 {
        self.charges.bytes()
    }

    /// The part of [`Self::retained_bytes`] held below `base`: the sealed segments under a segment that starts there. It
    /// visits each record below `base`, so a caller keeps the answer while `base` and the log floor stay.
    pub fn retained_below(&self, base: Lsn) -> u64 {
        self.charges.leading(rows_below::rows_below(self.floor.0, base.0, self.charges.len()))
    }

    /// Whether a record from `base` up is anything but upkeep: a publication, a cut or a bare Beacon, which every segment
    /// holds after its first root. Rolling a segment of upkeep alone would write as much upkeep into the next one.
    pub fn holds_work_from(&self, base: Lsn) -> bool {
        self.retained_entries(Lsn(base.0.max(self.floor.0)), self.head).is_some_and(|mut entries| {
            entries.any(|(record, sections)| replay_step::holds_non_upkeep_work(
                *record == Record::Beacon,
                sections.sections().is_empty(),
                sections.any_in(|family| family.log_work() == rtdb_history::LogWork::Flush),
            ))
        })
    }

    /// The ordered record and sections of every entry in an inclusive applied range, if it is resident.
    pub fn retained_entries(
        &self, first: Lsn, last: Lsn,
    ) -> Option<impl ExactSizeIterator<Item = (&Record, &rtdb_history::Entry)>> {
        let (from, end) = rows_below::resident(self.floor.0, first.0, last.0, self.records.len())?;
        Some(self.records.get(from..end)?.iter().zip(self.entry_sections.get(from..end)?))
    }

    /// The cut whose rows and batch times this state holds at its head, named at the version of the head itself. A record
    /// that decides nothing leaves the cut of the transactions at the last decision, and a root at the head stands above it.
    ///
    /// `None` where a record above the last decision is not shown to decide nothing: the state has let it go, or it carries
    /// a decision that moved no cut. The root that this state opened from answers for the records at or below its frontier.
    pub fn undecided_through_head(&self) -> Result<Option<rtdb_storage_encoding::coord::TimedCut>> {
        let version = self.stream.version(self.head)?;
        let cut = self.transactions.cut();
        match unseen::unseen(self.rooted_through().map(|rooted| rooted.0), cut.basis.position(), version.0) {
            Unseen::Above => return Ok(None),
            Unseen::Nothing => {}
            Unseen::From { first } => {
                let first = self.stream.own_lsn(Version(first))?;
                let Some(records) = self.retained_entries(first, self.head) else { return Ok(None) };
                for (record, sections) in records {
                    if !decides_nothing(record, sections)? { return Ok(None); }
                }
            }
        }
        Ok(Some(rtdb_storage_encoding::coord::TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new(cut.basis.database_id(), version.0), system_time: cut.system_time,
        }))
    }

    /// Records the digest of the log bytes of the record just applied at the head.
    pub fn read_back(&mut self, stored: [u8; 32], exact: [u8; 32]) -> Result<()> {
        self.index_frame(self.head, exact)?;
        self.tail = Some(stored);
        Ok(())
    }

    /// Moves to a verified position of this database's log at or below the head.
    fn stand_on(&mut self, end: &LogCursor) -> Result<()> {
        let continues = self.consumed.as_ref().map(|prior| end.through() >= prior.through());
        if end.database().0 != self.transactions.cut().basis.database_id()
            || !packet::admits(end.through().0, self.head.0, continues)
        {
            return Err(rtdb_log::errors::record_changed(self.head));
        }
        self.consumed = Some(end.clone());
        Ok(())
    }

    /// Moves over every packet of the writer's own appends whose records are applied, in the order of the log.
    pub fn stand_on_acknowledged(&mut self, appends: &[VerifiedAppend]) -> Result<()> {
        for append in appends {
            let end = append.cursor();
            match packet::turn(end.through().0, self.head.0, self.consumed.as_ref().map(|prior| prior.through().0)) {
                packet::Turn::Later => break,
                packet::Turn::Behind => {}
                packet::Turn::Due => self.stand_on(end)?,
            }
        }
        Ok(())
    }

    /// The verified position of the log at the head, where this state holds one. A follower holds none for the records it read.
    pub fn consumed(&self) -> Option<LogCursor> { self.consumed_at(self.head) }

    fn consumed_at(&self, at: Lsn) -> Option<LogCursor> {
        self.consumed.as_ref().filter(|end| end.through() == at).cloned()
    }

    /// Takeover may fill in older records after a prefix was prewarmed.
    /// Re-reading it must agree with every digest the prefix already holds.
    pub fn index_frame(&mut self, at: Lsn, digest: [u8; 32]) -> Result<()> {
        if at.0 == 0 { return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A record has no position zero")); }
        if !self.resident_frames.bind(at.0, &digest) { return Err(rtdb_log::errors::record_changed(at)); }
        self.chain = self.chain.and_then(|chain| chain.read(at.0, digest, rtdb_fold_core::digest::chain_link));
        Ok(())
    }

    /// Fill a recovered prefix from the packet that covers `first`, which the caller has verified
    /// ([`CommittedPacket::verify`]). Return the next packet's first position only if more work remains.
    pub fn index_retained_batch(&mut self, packet: &CommittedPacket, first: Lsn, through: Lsn) -> Result<Option<Lsn>> {
        use frame_index::Backfill;
        let malformed = || Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The packet does not hold the records asked for");

        if through > self.head || packet.database().0 != self.transactions.cut().basis.database_id() {
            return Err(malformed());
        }
        let digests = packet.frames().iter().map(frame_digest).collect::<Result<Vec<_>>>()?;
        let before = packet.first().previous().ok_or_else(malformed)?;
        match self.resident_frames.backfill(before.0, packet.last().0, &digests, first.0, through.0, |digest| *digest) {
            Backfill::Invalid => Err(malformed()),
            Backfill::Conflict(at) => Err(rtdb_log::errors::record_changed(Lsn(at))),
            Backfill::Continue(at) => Ok(Some(Lsn(at))),
            Backfill::Done => Ok(None),
        }
    }

    /// Gather a complete interval in physical order for the next checkpoint.
    pub fn frame_digests(&self, first: Lsn, last: Lsn) -> Option<Vec<u8>> {
        self.resident_frames.read(first.0, last.0)
    }

    /// Only a match at this exact head supplies a digest for later comparisons.
    async fn replayed_anchor(&self, codec: &RecordCodec, at: Lsn, frame: &Frame) -> Result<Option<[u8; 32]>> {
        let read = if replay_step::decode_anchor(self.tail.is_some(), at.0, self.head.0) {
            Some(crate::log_entry::decode(codec, at, frame, OpeningPurpose::OrderedReplay).await?.ok_or_else(|| erased_record(at))?.entry)
        } else {
            None
        };
        anchor::readback(self.head.0, at.0, self.epoch.0, self.tail, Sha256::digest(&frame.body).into(), || {
            let entry = read.as_ref().ok_or_else(|| erased_record(at))?;
            Ok((
                entry.epoch.0,
                self.records.last() == Some(&entry.record),
                self.entry_sections.last() == Some(&entry.sections),
            ))
        })
    }

    /// Whether a transaction or control record at `version` is already folded into the opened root.
    pub fn rooted(&self, version: Version) -> bool {
        cut::covered(version, self.rooted_through())
    }

    /// The version of the frame `entry` at `lsn`.
    fn version_of(&self, lsn: Lsn) -> Result<Version> {
        self.stream.version(lsn)
    }

    /// The version of the applied frame at `lsn`.
    pub fn version_at(&self, lsn: Lsn) -> Result<Version> {
        self.stream.version(lsn)
    }

    pub fn recorded_cut(&self) -> Option<RecordedCut> { self.recorded_cut }

    pub fn set_recorded_cut(&mut self, cut: Option<RecordedCut>) {
        self.recorded_cut = cut;
    }

    pub fn capture_basis(&self, head: HeadState) -> Result<HeadState> {
        let recorded = self.recorded_cut.map(|cut| cut.time_micros.map(Timestamp));
        head.captured_at(self.version_at(self.head)?, recorded)
            .ok_or_else(|| invalid("The applied head is newer than the committed prefix"))
    }

    /// The evidence that this state is the image it opened and then every later position through `head`, or `None` when
    /// the state is not where its visit ended, stops before the image's cut, or lost a covered root.
    pub fn replayed(&self) -> Option<Replayed> {
        let covered = self.root_history.newest_covered(None).map(|(through, _)| through);
        self.standing.replayed(self.head.0, self.floor.0, covered)
    }

    /// Starts from the opened image's own root history, before any record is applied.
    fn inherit_roots(&mut self, history: rtdb_reclaim_ledger::root_history::RootHistory) {
        if let Some((through, _)) = history.newest_covered(None) {
            self.standing = self.standing.covering(through);
        }
        self.root_history = history;
    }

    /// Moves the applied position to where `shown` stands. Nothing else moves `head` or `epoch`.
    fn reach(&mut self, shown: standing::Shown) {
        self.head = Lsn(shown.head());
        self.epoch = WriterEpoch(shown.epoch());
        self.standing = shown.standing();
        self.recorded_cut = None;
        self.tail = None;
    }

    /// `standing` for this state, when its head is at the cut that the records it took give. A head at another cut holds
    /// the rows of other decisions than the log.
    fn shown(&self, standing: standing::Standing) -> Result<standing::Shown> {
        standing.shown(self.transactions.cut().basis.position())
            .ok_or_else(|| invalid("The applied head does not hold exactly the decisions of its log"))
    }

    fn retain(&mut self, record: Record, sections: rtdb_history::Entry) {
        self.records.push(record);
        self.entry_sections.push(sections);
    }

    /// Whether a catalog record at `lsn` is already folded into the opened root.
    fn rooted_catalog(&self, lsn: Lsn) -> bool {
        self.root.as_ref().is_some_and(|root| lsn <= root.at)
    }

    /// Whether `event` at `lsn` is a catalog record the root object this state opened from already folds. A flush
    /// root's object covers the tip its `FlushCut` follows, and the flush's own records follow that cut before its
    /// `RootPublish`: the
    /// catalog decides a folded publication `AlreadyApplied`, which stepping again would refuse, and a folded removal
    /// names no lifetime it still holds, which stepping again would only move the catalog's position for. A later
    /// writer's record is never already folded, so a root object that was never published skips nothing of its
    /// successor's.
    fn folded_into_opened_root(&self, version: Version, event: &CatalogEvent) -> Result<bool> {
        if !self.opened_before_publish { return Ok(false); }
        let head = self.transactions.head();
        let catalog = head.catalog();
        Ok(match event {
            CatalogEvent::Removed { table_oid, names } => !catalog.names_any_life(*table_oid, names)
                .map_err(|refusal| Anomaly::from_code(crate::errors::REPLAY_REMOVED, format!("The catalog refused a removal: {:?}", refusal.0)))?,
            CatalogEvent::DropSketches(tables) => folded_drop_sketches(catalog, version, tables),
            CatalogEvent::Publish(record) => {
                if let Some(folded) = folded_cold_publish(head, catalog, version, record) {
                    folded
                } else if record.publication().outputs.is_empty() && !record.publication().inputs.is_empty() {
                    catalog.retired_at(record, version)
                } else {
                    catalog_already_applied(catalog, version, event)
                }
            }
            _ => catalog_already_applied(catalog, version, event),
        })
    }

    /// Load the catalog leaves the entry at `lsn` folds before stepping them.
    /// A root publication prepares its own checkpoint after checking the cut and predecessor.
    async fn make_resident(&mut self, lsn: Lsn, entry: &Entry<Record>) -> Result<()> {
        let already_prepared = self.prepared_census.as_ref()
            .is_some_and(|prepared| prepared.predecessor == self.head && prepared.sections == entry.sections);
        if !already_prepared {
            self.prepared_census = None;
            self.prepared_census = self.prepare_census(lsn, entry).await?;
        }
        // A covered event needs no preparation. Loading its leaves would replace the opened catalog.
        if let Some(event) = rtdb_fold_persisted::catalog::roots::catalog_event(&entry.sections)?
            && !self.rooted_catalog(lsn)
        {
            let resident = self.transactions.head().make_event_resident(&event).await?;
            self.transactions.rebase(resident)?;
        }
        self.localize_materialized_fork(lsn, entry).await
    }

    async fn localize_materialized_fork(&mut self, lsn: Lsn, entry: &Entry<Record>) -> Result<()> {
        let Some(section) = entry.sections.section(<rtdb_history::lineage::ForkMaterialized as rtdb_storage_encoding::schema::Schema>::NAME) else {
            return Ok(());
        };
        if self.rooted(self.version_of(lsn)?) { return Ok(()); }
        let materialized: rtdb_history::lineage::ForkMaterialized = section.decode()?;
        let head = self.transactions.head();
        let edge_settled = head.meta.fork_edge().is_some_and(|edge| edge.frontier <= materialized.at);
        let caps_settled = head.meta.fork_caps().iter().all(|cap| cap.at <= materialized.at.0);
        if replay_step::fork_materialization_ready(edge_settled, caps_settled) {
            let localized = head.localize_fork_pages().await?;
            self.transactions.rebase(localized)?;
        }
        Ok(())
    }

    async fn prepare_census(
        &self, lsn: Lsn, entry: &Entry<Record>,
    ) -> Result<Option<PreparedCensus>> {
        use rtdb_fold_persisted::{history::lineage_mask::LineageMask, sections::CensusSnapshot};

        let version = self.version_of(lsn)?;
        if self.rooted(version) { return Ok(None); }
        let sections = &entry.sections;
        let restore = sections.decode_section::<rtdb_history::lineage::Restored>()?;
        let mask = sections.decode_section::<LineageMask>()?;
        let snapshot = sections.decode_section::<CensusSnapshot>()?;
        let head = self.transactions.head();
        let kind = census_kind_for(head, entry, restore.is_some(), mask.is_some(), snapshot.is_some());
        let Some(census) = self.load_prepared_census(head, lsn, version, entry, kind, restore, mask, snapshot.as_ref()).await? else {
            return Ok(None);
        };
        Ok(Some(PreparedCensus { predecessor: self.head, version, sections: sections.clone(), fold: census }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn load_prepared_census(
        &self, head: &HeadState, lsn: Lsn, version: Version, entry: &Entry<Record>,
        kind: replay_step::CensusTransitionKind,
        restore: Option<rtdb_history::lineage::Restored>,
        mask: Option<rtdb_fold_persisted::history::lineage_mask::LineageMask>,
        snapshot: Option<&rtdb_fold_persisted::sections::CensusSnapshot>,
    ) -> Result<Option<CensusTransition>> {
        let sections = &entry.sections;
        match kind {
            replay_step::CensusTransitionKind::None => Ok(None),
            replay_step::CensusTransitionKind::Birth =>
                Ok(Some(CensusTransition::Census(head.load_birth_census(snapshot.ok_or_else(missing_census_snapshot)?).await?))),
            replay_step::CensusTransitionKind::Restore =>
                Ok(Some(self.prepare_restore_census(head, lsn, version, entry, restore.ok_or_else(missing_census_snapshot)?, snapshot).await?)),
            replay_step::CensusTransitionKind::LineageMask =>
                Ok(Some(self.prepare_lineage_mask_census(head, version, sections, mask.ok_or_else(missing_census_snapshot)?, snapshot).await?)),
            replay_step::CensusTransitionKind::Invalid => Err(invalid("A census snapshot must accompany one control transition")),
        }
    }

    async fn prepare_restore_census(
        &self, head: &HeadState, lsn: Lsn, version: Version, entry: &Entry<Record>, restore: rtdb_history::lineage::Restored,
        snapshot: Option<&rtdb_fold_persisted::sections::CensusSnapshot>,
    ) -> Result<CensusTransition> {
        let rtdb_history::lineage::Restored { cap, marker_commit_micros, position, at, root, scope_change, previous_marker } = restore;
        match replay_step::restore_marker_order(marker_commit_micros, head.cut().system_time.0, head.meta.census_fold().moment_time().0) {
            replay_step::RestoreMarkerOrder::TimeNotAdvanced => return Err(invalid("A restore marker must advance the ordered Home time")),
            replay_step::RestoreMarkerOrder::MomentRegressed => {
                if Timestamp(marker_commit_micros) < head.meta.census_fold().moment_time() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::MOMENT_REGRESSED, "The restore marker lies below the predecessor's census moment"));
                }
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::MOMENT_REGRESSED, "The restore marker lies below the predecessor's census moment"));
            }
            replay_step::RestoreMarkerOrder::Valid => {}
        }
        if let Some(scope) = &scope_change {
            self.check_restore_scope(scope, entry, position, at, cap, lsn)?;
        }
        let restore = Restore {
            position: position.0, cap: Timestamp(cap), marker_commit: Some(Timestamp(marker_commit_micros)), at: version.0, through: at.0, root,
            scope_change, previous_marker: previous_marker.map(|marker| marker.0),
        };
        Ok(CensusTransition::Census(head.restored(restore.clone())?.load_restore_census(&restore, snapshot.ok_or_else(missing_census_snapshot)?).await?))
    }

    async fn prepare_lineage_mask_census(
        &self, head: &HeadState, version: Version, sections: &rtdb_history::Entry,
        mask: rtdb_fold_persisted::history::lineage_mask::LineageMask,
        snapshot: Option<&rtdb_fold_persisted::sections::CensusSnapshot>,
    ) -> Result<CensusTransition> {
        let snapshot = snapshot.ok_or_else(missing_census_snapshot)?;
        let erases: Vec<_> = mask.erases.iter().map(|(issuer, through)| (issuer.0, through.0)).collect();
        let masks = head.open_lineage_masks(&self.erase_reader, &erases).await?;
        let census = head.load_lineage_mask_census(snapshot, &masks).await?;
        let closed = masks.closed_units().map(rtdb_storage_encoding::key_id::KeyId).collect();
        let (series, _) = head.meta.instant_series().close_at(version, &closed)?;
        let evidence = sections.decode_section::<rtdb_fold_persisted::sections::TextEraseCorrections>()?;
        let text = self.transactions.text_index_names(&self.buffers, evidence.as_ref()).await?;
        Ok(CensusTransition::Lineage { census, series, text })
    }

    async fn install_restore_census(&mut self, version: Version, restored: HeadState) -> Result<()> {
        let census = self.take_prepared_census(version)?;
        let restored = restored.with_census(census);
        self.transactions.rebase(restored)
    }

    fn install_lineage_mask(
        &mut self, version: Version, erases: &[([u8; 16], u64)],
        correction: Option<rtdb_fold_persisted::sections::TextEraseCorrections>, rows: &[rtdb_fold_persisted::history::MaskedRow],
    ) -> Result<()> {
        let CensusTransition::Lineage { census, series, text } = self.take_prepared_fold(version)? else {
            return Err(invalid("The prepared census has no lineage projection"));
        };
        let head = self.transactions.head().clone();
        let head = if let Some(evidence) = correction {
            let mut held = (**head.meta).clone();
            let evidence = text.foldable(&mut held, &evidence)?;
            let head = head.with_meta(Arc::new(held));
            let meta = head.meta.with_corrected_lineage_mask(version, erases, evidence)?.with_census_fold(census);
            head.with_meta(Arc::new(meta))
        } else {
            head.with_folded_lineage_mask(version, erases, census)
        };
        let meta = head.meta.with_instant_series(series).settle_masked_rows(version, rows, head.catalog().fold().read_floor())?;
        self.transactions.rebase(head.with_meta(Arc::new(meta)))
    }

    fn take_prepared_census(&mut self, version: Version) -> Result<rtdb_fold_persisted::census::CensusFold> {
        match self.take_prepared_fold(version)? {
            CensusTransition::Census(census) => Ok(census),
            CensusTransition::Lineage { .. } => Err(invalid("An ordinary census cannot consume a lineage projection")),
        }
    }

    fn take_prepared_fold(&mut self, version: Version) -> Result<CensusTransition> {
        self.prepared_census.take().filter(|prepared| prepared.version == version).map(|prepared| prepared.fold)
            .ok_or_else(|| invalid("The census was not rebuilt at the record's cut"))
    }

    /// Steps the catalog, whose touched tables `make_resident` already loaded.
    fn step_catalog(&mut self, version: Version, event: CatalogEvent) -> Result<()> {
        let stepped = self.transactions.head().step(version, &event)?;
        self.transactions.rebase(stepped)
    }

    /// The first frame applied over no root fixes the offset.
    fn read_stream(&mut self, lsn: Lsn, entry: &Entry<Record>) -> Result<Version> {
        let stream = entry.coordinates.require_aligned()?;
        let version = stream.version(lsn)?;
        if self.stream_fixed {
            self.stream.check_aligned(lsn, version)?;
        } else {
            self.stream = stream;
            self.stream_fixed = true;
        }
        Ok(version)
    }

    pub async fn apply(&mut self, lsn: Lsn, entry: Entry<Record>, charge: u64) -> Result<Option<Receipt>> {
        self.apply_with_version(lsn, entry, charge, ReplayPreparation::LoadResidency, Self::read_stream).await
    }

    /// Applies a record of `log`. It checks a trust-only batch against the cell of the codec, and the cut that a restore names
    /// against its committed packet. [`Self::apply`] asks no log, so it refuses a restore that needs one.
    pub async fn apply_log(
        &mut self, log: &dyn RtdbLog, codec: &RecordCodec, lsn: Lsn, entry: Entry<Record>, charge: u64,
    ) -> Result<Option<Receipt>> {
        let checked = self.check_entry(
            lsn, &entry, Some(self.transactions.head().meta.admitted_schemas()), Some(LogView { log, codec }),
        )?;
        self.apply_checked(lsn, entry, charge, checked, ReplayPreparation::LoadResidency, Self::read_stream).await
    }

    fn fold_witnesses(&mut self, entry: &Entry<Record>) -> Result<()> {
        // Keeper witnesses are physical facts about the log. Each shard's witnesses belong to its own database's log,
        // and home's log holds home's frames alone, so home folds only its own log's, as the single writer does.
        walks::each(self, entry.witnessed.iter(), |held: &mut Self, folded| {
            let safe_lo = fold_fact(&mut held.witnessed, held.transactions.head().meta.witnessed_lo(), folded);
            held.transactions.fold_control(|meta| Ok(meta.witnessed(safe_lo)))
        })
    }

    fn staged_standing(&self, frames: &[StagedFrame<'_>]) -> Option<(standing::Standing, Version)> {
        let last = frames.last()?;
        if !self.can_promote_group(frames) { return None; }
        let mut standing = self.standing;
        let mut predecessor = self.transactions.head().snapshot().tx_basis();
        let mut staging = self.transactions.head().meta.staging_root();
        for frame in frames {
            let tx = frame.batch.transaction();
            let version = tx.receipt().promotion_version(frame.meta.head(), frame.batch.write().predecessor(), predecessor)?;
            if let Some(edit) = tx.staging_settlement() {
                if !replay_step::staged_settlement_valid(edit.decision_time().is_some(), &edit.predecessor == staging, edit.next != edit.predecessor) {
                    return None;
                }
                staging = &edit.next;
            }
            let due = standing.due(frame.at.0, frame.entry.epoch.0)?;
            if !self.can_promote_frame(frame, version, frame.meta.staging_root() == staging) { return None; }
            predecessor = Some(frame.batch.write().tx_key());
            standing = due.folded(true, version.0);
        }
        Some((standing, last.batch.transaction().receipt().basis.version()))
    }

    fn can_promote_group(&self, frames: &[StagedFrame<'_>]) -> bool {
        let multi_with_erase = frames.len() > 1 && frames.iter().any(|frame| {
            crate::transact::state::tells_an_erase(frame.batch.write(), frame.batch.transaction().effects())
        });
        replay_step::staged_group_precheck(self.prepared_census.is_some(), self.stream_fixed, multi_with_erase)
    }

    fn can_promote_frame(&self, frame: &StagedFrame<'_>, version: Version, same_staging: bool) -> bool {
        let entry = &*frame.entry;
        if !replay_step::staged_carrier(self.root.is_some(), frame.at == self.floor, entry.fork.is_some(), entry.record == Record::Beacon) {
            return false;
        }
        if !replay_step::staged_coordinates(
            require_base_entry(entry).is_ok(), entry.coordinates == self.stream,
            self.stream.check_aligned(frame.at, version).is_ok(), self.rooted(version),
        ) {
            return false;
        }
        same_staging
    }

    /// Check the entire group before consuming any sections. None leaves every frame available for ordinary replay.
    pub fn apply_staged_group(&mut self, frames: &mut [StagedFrame<'_>]) -> Result<Option<Vec<Receipt>>> {
        let Some((standing, last_version)) = self.staged_standing(frames) else { return Ok(None); };
        let Some(rows) = staged::bound(frames, |frame| frame.batch.matches(&frame.entry.sections)) else { return Ok(None); };

        // One rollback point covers all charges, witnesses and transaction adoptions.
        let mut candidate = ApplyCandidate::new(self);
        let mut witness_lo = candidate.prefix.transactions.head().meta.witnessed_lo();
        for frame in frames.iter() {
            candidate.charge(frame.charge)?;
            for folded in &frame.entry.witnessed {
                witness_lo = Some(fold_fact(&mut candidate.prefix.witnessed, witness_lo, folded));
            }
        }
        let receipts = candidate.prefix.transactions.adopt_staged_group(frames, &rows, witness_lo)?;
        let shown = candidate.prefix.shown(standing)?;
        candidate.prefix.since_root.metadata = Some(last_version);
        candidate.previous = None;
        for frame in frames {
            let sections = std::mem::take(&mut frame.entry.sections);
            candidate.prefix.retain(Record::Beacon, sections);
        }
        candidate.prefix.reach(shown);
        Ok(Some(receipts))
    }

    /// Applies a record at the version already authenticated and ordered by the caller's stream.
    #[cfg(test)]
    pub async fn apply_at(
        &mut self, lsn: Lsn, version: Version, entry: Entry<Record>, charge: u64,
    ) -> Result<Option<Receipt>> {
        self.apply_with_version(lsn, entry, charge, ReplayPreparation::AlreadyPrepared, |_, _, _| Ok(version)).await
    }

    async fn apply_with_version(
        &mut self, lsn: Lsn, entry: Entry<Record>, charge: u64,
        preparation: ReplayPreparation,
        resolve_version: impl FnOnce(&mut Self, Lsn, &Entry<Record>) -> Result<Version> + Send,
    ) -> Result<Option<Receipt>> {
        let checked = self.check_entry(lsn, &entry, Some(self.transactions.head().meta.admitted_schemas()), None)?;
        self.apply_checked(lsn, entry, charge, checked, preparation, resolve_version).await
    }

    fn check_entry(
        &self, lsn: Lsn, entry: &Entry<Record>, predecessor: Option<&AdmittedSchemas>, log: Option<LogView<'_>>,
    ) -> Result<CheckedEntry> {
        let due = self.standing.due(lsn.0, entry.epoch.0)
            .ok_or_else(|| invalid("The log records are out of order"))?;
        CheckedEntry::check_sections(due, entry, predecessor, &self.readable_schemas, log)
    }

    async fn apply_checked(
        &mut self, lsn: Lsn, entry: Entry<Record>, charge: u64, checked: CheckedEntry, preparation: ReplayPreparation,
        resolve_version: impl FnOnce(&mut Self, Lsn, &Entry<Record>) -> Result<Version> + Send,
    ) -> Result<Option<Receipt>> {
        let mut candidate = ApplyCandidate::new(self);
        candidate.charge(charge)?;
        if matches!(preparation, ReplayPreparation::LoadResidency) {
            candidate.prefix.make_resident(lsn, &entry).await?;
        }
        let receipt = candidate.prefix.fold_entry(lsn, entry, checked, resolve_version).await?;
        candidate.previous = None;
        Ok(receipt)
    }

    async fn fold_entry(
        &mut self, lsn: Lsn, entry: Entry<Record>, CheckedEntry { due, mut admission, mut batch, proven }: CheckedEntry,
        resolve_version: impl FnOnce(&mut Self, Lsn, &Entry<Record>) -> Result<Version> + Send,
    ) -> Result<Option<Receipt>> {
        self.require_prepared(&entry)?;
        let masks = Self::entry_masks(&entry, &batch);
        let frame_version = resolve_version(self, lsn, &entry)?;
        self.fold_witnesses(&entry)?;
        let moves_cut = matches!(batch, Some(EntryBatch::Application(_)));
        let standing = due.folded(moves_cut, frame_version.0);
        self.check_fork(&entry)?;
        self.fold_genesis(lsn, frame_version, &entry, &admission)?;
        let mut effects = FrameEffects::default();
        for section in entry.sections.sections() {
            let family = Self::section_family(section)?;
            self.fold_section(lsn, frame_version, proven, &entry, section, family,
                &mut admission, &mut batch, &mut effects).await?;
        }
        self.fold_record(&entry, frame_version)?;
        self.finish_entry(lsn, entry, frame_version, standing, effects, masks)
    }

    fn require_prepared(&self, entry: &Entry<Record>) -> Result<()> {
        if self.prepared_census.as_ref().is_some_and(|prepared| prepared.predecessor != self.head || prepared.sections != entry.sections) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH, "The prepared census belongs to another transition"));
        }
        Ok(())
    }

    fn entry_masks(entry: &Entry<Record>, batch: &Option<EntryBatch>) -> bool {
        entry.sections.any_in(SectionFamily::masks_older_cuts)
            || matches!(batch, Some(EntryBatch::Application(tx)) if tx.effects().iter().any(crate::record_effect::Effect::is_erase))
    }

    fn check_fork(&self, entry: &Entry<Record>) -> Result<()> {
        if entry.fork != self.pending_fork {
            return Err(invalid("The fork genesis must match its registered parent cut"));
        }
        Ok(())
    }

    fn fold_genesis(
        &mut self, lsn: Lsn, frame_version: Version, entry: &Entry<Record>, admission: &Option<SchemaAdmitted>,
    ) -> Result<()> {
        if let Some(fork) = entry.fork {
            let cut = fork.point().ok_or_else(|| invalid("A fork requires a parent cut"))?.cut.basis;
            let meta = &self.transactions.head().meta;
            let edge = meta.birth_edge().ok_or_else(|| invalid("A fork requires its registered birth edge"))?;
            if !control_order::fork_edge_matches(
                control_order::opens_fork(self.root.is_some(), self.head.0, lsn.0),
                edge.predecessor == rtdb_catalog::page_names::database_id(Uuid::from(cut.database)),
                edge.frontier.0, frame_version.0, meta.inherited_birth_version().map(|version| version.0), cut.version.0,
            ) {
                return Err(invalid("A fork genesis must match its inherited version and parent"));
            }
            let inherited = meta.inherited_birth_admission()?;
            if *admission != inherited {
                return Err(invalid("The genesis does not admit exactly its inherited lazy families"));
            }
            if meta.census_fold().deferred_boundary().is_some() {
                let census = self.take_prepared_census(frame_version)?;
                self.transactions.rebase(self.transactions.head().clone().with_census(census))?;
            }
            self.pending_fork = None;
            self.forked = Some(cut);
        }
        Ok(())
    }

    fn section_family(section: &rtdb_storage_encoding::schema::Framed) -> Result<SectionFamily> {
        let Some(family) = SectionFamily::of(section.family()) else {
            let name = section.family();
            return Err(if rtdb_fold_persisted::catalog::selects_placed(name) {
                rtdb_storage_encoding::schema::behind_schema(name, section.schema())
            } else {
                invalid(&format!("Unclaimed section family {name}"))
            });
        };
        Ok(family)
    }

    async fn fold_section(
        &mut self, lsn: Lsn, frame_version: Version, proven: bool, entry: &Entry<Record>,
        section: &rtdb_storage_encoding::schema::Framed, family: SectionFamily,
        admission: &mut Option<SchemaAdmitted>, batch: &mut Option<EntryBatch>, effects: &mut FrameEffects,
    ) -> Result<()> {
        use SectionFamily as Family;
        match family {
            Family::SchemaAdmitted | Family::StagingRootEdit | Family::ForkMaterialized | Family::HistoryPin
            | Family::HistoryPinReleased | Family::HistoryPinRequestRefused | Family::HistoryPinRejected | Family::HistoryWindow | Family::HistoryFloorRaised
            | Family::TextSamplePublished => self.fold_schema_control(entry, section, family, admission, frame_version),
            Family::Punctured | Family::CensusSnapshot | Family::LineageMask => self.fold_mask_section(entry, section, family, frame_version),
            Family::Restored => self.fold_restore(entry, section, lsn, frame_version, proven).await,
            Family::CatalogPublish | Family::Removed | Family::SketchesDropped => self.fold_catalog_section(lsn, frame_version, section, family),
            Family::FlushCut => self.fold_flush_cut(lsn, frame_version, section),
            Family::RootCovered | Family::RootPublish => self.fold_root_section(lsn, section, family, effects).await,
            Family::TxBatch => self.fold_tx_section(frame_version, batch, effects).await,
            Family::TableDefinitions | Family::ScopedHoldEdit | Family::InstantSeriesDelta | Family::SetGlobals | Family::OwnerCounterEdit
            | Family::DecisionBinding | Family::TextWriteUpdates | Family::RowAddresses | Family::TextEraseCorrections =>
                self.fold_owner_section(entry, family),
        }
    }

    fn fold_schema_control(
        &mut self, entry: &Entry<Record>, section: &rtdb_storage_encoding::schema::Framed, family: SectionFamily,
        admission: &mut Option<SchemaAdmitted>, frame_version: Version,
    ) -> Result<()> {
        let carries = |family: SectionFamily| entry.sections.section(family.name()).is_some();
        match family {
            SectionFamily::SchemaAdmitted => {
                let admission = admission.take().ok_or_else(|| invalid("Missing checked schema admission"))?;
                let head = self.transactions.head().clone();
                let meta = Arc::new(head.meta.admit_schemas(admission, &self.readable_schemas)?);
                self.transactions.rebase(head.with_meta(meta))?;
            }
            // A transaction folds its edit with its metadata, and a restore installs its release against the root before it.
            SectionFamily::StagingRootEdit if carries(SectionFamily::TxBatch) || carries(SectionFamily::Restored) => {}
            // The control sections, folded at the head's cut through the index's own routing.
            _ => {
                if !self.rooted(frame_version) {
                    self.transactions.fold_control(|meta| meta.fold_control(section, frame_version.0))?;
                }
            }
        }
        Ok(())
    }

    fn fold_mask_section(
        &mut self, entry: &Entry<Record>, section: &rtdb_storage_encoding::schema::Framed, family: SectionFamily, frame_version: Version,
    ) -> Result<()> {
        let carries = |family: SectionFamily| entry.sections.section(family.name()).is_some();
        match family {
            SectionFamily::Punctured => {
                let punctured: rtdb_fold_persisted::sections::Punctured = section.decode()?;
                if !self.rooted(frame_version) {
                    self.transactions.fold_control(|meta| Ok(meta.record_punctured(punctured)))?;
                }
            }
            SectionFamily::CensusSnapshot => {
                let _snapshot: rtdb_fold_persisted::sections::CensusSnapshot = section.decode()?;
            }
            _ => {
                let mask: rtdb_fold_persisted::history::lineage_mask::LineageMask = section.decode()?;
                if carries(SectionFamily::TxBatch) {
                    return Err(invalid("A lineage mask is a control entry"));
                }
                if !self.rooted(frame_version) {
                    let erases: Vec<([u8; 16], u64)> = mask.erases.iter().map(|(id, pos)| (id.0, pos.0)).collect();
                    let evidence = entry.sections.decode_section::<rtdb_fold_persisted::sections::TextEraseCorrections>()?;
                    self.install_lineage_mask(frame_version, &erases, evidence, &mask.rows)?;
                }
            }
        }
        Ok(())
    }

    async fn fold_restore(
        &mut self, entry: &Entry<Record>, section: &rtdb_storage_encoding::schema::Framed, lsn: Lsn, frame_version: Version,
        proven: bool,
    ) -> Result<()> {
        let rtdb_history::lineage::Restored { cap, marker_commit_micros, position, at, root, scope_change, previous_marker } = section.decode()?;
        if !self.rooted(frame_version) {
            if marker_commit_micros <= self.transactions.head().cut().system_time.0 {
                return Err(invalid("A restore marker must advance the ordered Home time"));
            }
            if let Some(scope) = &scope_change {
                self.check_restore_scope(scope, entry, position, at, cap, lsn)?;
                if !proven { return Err(invalid("A restore frame disagrees with its scope or cut")); }
            }
            let restore = Restore {
                position: position.0, cap: Timestamp(cap), marker_commit: Some(Timestamp(marker_commit_micros)), at: frame_version.0, through: at.0, root,
                scope_change,
                previous_marker: previous_marker.map(|marker| marker.0),
            };
            let predecessor = self.transactions.head().meta.staging_root();
            let restored = self.transactions.head().restored(restore)?;
            let meta = restored.meta.as_ref().clone().with_restore_staging(predecessor, entry.sections.decode_section()?)?;
            let restored = restored.with_meta(Arc::new(meta));
            self.install_restore_census(frame_version, restored).await?;
        }
        Ok(())
    }

    fn check_restore_scope(
        &self, scope: &rtdb_history::lineage::restore::RestoreScopeChange, entry: &Entry<Record>,
        position: Version, at: rtdb_storage_encoding::coord::Lsn, cap: i64, lsn: Lsn,
    ) -> Result<()> {
        use rtdb_history::lineage::restore::RestoreCutProof;

        let proof = scope.proof.as_ref().ok_or_else(|| invalid("A restore frame has no receipt for its surviving cut"))?;
        let meta = &self.transactions.head().meta;
        let matches_basis = crate::restore_proof::matches_folded_basis(meta, proof, position, self.stream.version(Lsn(0))?);
        let place = control_order::RestorePlace {
            successor: scope.successor_epoch, epoch: entry.epoch.0, cut_end: at.0, at: lsn.0,
            time: scope.cut_time_micros, cap, of_birth: matches!(proof, RestoreCutProof::ForkBirth(_)),
        };
        if scope.database != self.transactions.head().cut().basis.database_id()
            || !place.agrees() || !matches_basis
        {
            return Err(invalid("A restore frame disagrees with its scope or cut"));
        }
        Ok(())
    }

    fn fold_catalog_section(
        &mut self, lsn: Lsn, frame_version: Version, section: &rtdb_storage_encoding::schema::Framed, family: SectionFamily,
    ) -> Result<()> {
        match family {
            SectionFamily::CatalogPublish => self.fold_catalog_publish(lsn, frame_version, section)?,
            SectionFamily::Removed => {
                let removed: rtdb_fold_persisted::sections::Removed = section.decode()?;
                let event = CatalogEvent::Removed { table_oid: removed.table_oid, names: removed.names };
                if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &event)? {
                    self.step_catalog(frame_version, event)?;
                }
            }
            _ => {
                let dropped: rtdb_fold_persisted::sections::SketchesDropped = section.decode()?;
                let event = CatalogEvent::DropSketches(dropped.tables);
                if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &event)? {
                    self.step_catalog(frame_version, event)?;
                    // The sketches after a drop hold no erased value, but every job passes over their pages once more.
                    self.holds_unrooted(None);
                }
            }
        }
        Ok(())
    }

    fn fold_catalog_publish(&mut self, lsn: Lsn, frame_version: Version, section: &rtdb_storage_encoding::schema::Framed) -> Result<()> {
        let publication = section.decode::<rtdb_fold_persisted::sections::CatalogPublish>()?.0;
        // Also asked of a record the root already folds, whose merge the root's files show.
        if !rtdb_fold_persisted::catalog::reclaims_below(&publication, self.transactions.head().meta.effective_retry_floor()) {
            return Err(invalid("A publication drops receipts above the retry floor that this state folded"));
        }
        if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(frame_version, &CatalogEvent::Publish(publication.clone()))? {
            self.validate_publication(&publication, lsn)?;
            let masked = publication.masked().cloned();
            self.step_catalog(frame_version, CatalogEvent::Publish(publication))?;
            self.holds_unrooted(masked);
        }
        Ok(())
    }

    fn validate_publication(&self, publication: &rtdb_catalog::PublishRecord, lsn: Lsn) -> Result<()> {
        if let Some(cold) = publication.cold_replacement() {
            if !control_order::follows_its_plan(cold.root.through.0, lsn.0, self.cut.is_some()) {
                return Err(invalid("Cold retirement must follow its planning root outside a flush cut"));
            }
            // The ordered record embeds the checked manifest. Opening its objects is
            // a dependency of historical reads and collection, not of receipt recovery.
        }
        if let Some(cold) = publication.cold_successor()
            && !control_order::follows_its_plan(cold.root.through.0, lsn.0, self.cut.is_some())
        {
            return Err(invalid("A cold manifest's successor must follow its planning root outside a flush cut"));
        }
        if publication.publication().horizon.is_some_and(|horizon| horizon > self.compaction_horizon()) {
            return Err(invalid("A publication drops versions a hold or the history floor still keeps"));
        }
        let head = self.transactions.head();
        if !rtdb_fold_persisted::catalog::drops_only_dead(head.catalog(), &head.meta, publication, self.compaction_horizon()) {
            return Err(invalid("A publication drops rows of a table that a read before its last drop can still show"));
        }
        Ok(())
    }

    fn fold_flush_cut(
        &mut self, lsn: Lsn, frame_version: Version, section: &rtdb_storage_encoding::schema::Framed,
    ) -> Result<()> {
        let cut: rtdb_fold_persisted::sections::FlushCut = section.decode()?;
        let position = frame_version.0;
        let action = cut::replay(
            &cut, lsn, frame_version, self.rooted_through(),
            self.opened_before_publish || self.rooted_catalog(lsn),
        )
            .map_err(Self::misplaced_cut)?;
        let rooted = self.rooted_catalog(lsn);
        self.opened_before_publish = replay_w50_step::keep_opening(rooted, self.opened_before_publish, matches!(action, CutReplay::Opening));
        if !rooted && matches!(action, CutReplay::Pending) {
            // An own tip and a boundary are both the record before the cut.
            let consumed = self.consumed_at(Lsn(rtdb_storage_encoding::counter::previous_or_first(lsn.0)));
            let (head, tip, hi) = self.freeze_cut(cut)?;
            self.cut = Some(PendingCut { at: position, hi, meta: Arc::clone(&head.meta), tip, chain: self.chain, consumed });
            self.transactions.rebase(head)?;
        }
        Ok(())
    }

    fn misplaced_cut(why: Misplaced) -> Anomaly {
        match why {
            Misplaced::Exhausted => rtdb_log::errors::exhausted(),
            Misplaced::NotAdjacent => invalid("A boundary cut is not the record after the boundary it names"),
        }
    }

    fn freeze_cut(
        &self, cut: rtdb_fold_persisted::sections::FlushCut,
    ) -> Result<(HeadState, CutTip, Option<TransactionKey>)> {
        Ok(match cut {
            rtdb_fold_persisted::sections::FlushCut::Own { through_tx } => {
                let latest = self.transactions.head().live().latest_completed_tx();
                let hi = cut::own(latest, through_tx, self.cut.is_some()).map_err(Self::own_cut_error)?;
                (self.transactions.head().seal_live(), CutTip::Own, Some(hi))
            }
            // A boundary cut supersedes any unpublished cut and freezes every row not yet in files.
            rtdb_fold_persisted::sections::FlushCut::Boundary { end, through_tx } => {
                let live = self.transactions.head().live();
                let unflushed = live.boundary().replay(through_tx)
                    .ok_or_else(|| invalid("A boundary cut must freeze every row not yet in files"))?;
                let mut head = self.transactions.head().seal_live_merged()?;
                // The predecessor may have written its immutable checkpoint pages before losing
                // the RootPublish append. Replay their allocation without advancing the published floor.
                if let Some(prior) = &self.cut {
                    let image = self.checkpoint_image(head.catalog(), &prior.meta)?;
                    head = head.with_catalog(Arc::new(image));
                }
                (head, CutTip::Boundary { end: Lsn(end.0) }, unflushed)
            }
        })
    }

    fn own_cut_error(why: OwnError) -> Anomaly {
        match why {
            OwnError::WrongHead => invalid("A flush cut must freeze the live head"),
            OwnError::Pending => invalid("A flush cut begins while another is unpublished"),
        }
    }

    async fn fold_root_section(
        &mut self, lsn: Lsn, section: &rtdb_storage_encoding::schema::Framed, family: SectionFamily, effects: &mut FrameEffects,
    ) -> Result<()> {
        if family == SectionFamily::RootCovered {
            effects.coverage = Some(section.decode::<rtdb_fold_persisted::sections::RootCovered>()?);
        } else {
            let root_publish = section.decode::<rtdb_fold_persisted::sections::RootPublish>()?.0;
            effects.publication = Some((root_publish.through.0, root_publish.root));
            let admitted = self.admit_publication(lsn, root_publish).await?;
            self.install_publication(admitted)?;
        }
        Ok(())
    }

    async fn fold_tx_section(
        &mut self, frame_version: Version, batch: &mut Option<EntryBatch>, effects: &mut FrameEffects,
    ) -> Result<()> {
        // A transaction: its batch with its metadata sections spliced back ahead of the batch's effects, which
        // staging it again must build alike.
        match batch.take() {
            Some(EntryBatch::Application(tx)) => {
                if self.rooted(frame_version) {
                    let database = self.transactions.cut().basis.database_id();
                    if !tx.receipt().original_at(database, frame_version.0) {
                        return Err(invalid("A covered transaction names another database or decision position"));
                    }
                } else {
                    let record = TransactionRecord::Tx(tx);
                    effects.receipt = self.transactions.apply_prefetched(&self.buffers, frame_version.0, record).await?;
                }
            }
            Some(EntryBatch::Trust(edit)) => {
                if !self.rooted(frame_version) {
                    self.transactions.fold_control(|head| head.with_trust_revocations(&edit, frame_version))?;
                }
            }
            None => return Err(invalid("A transaction batch requires a transaction or trust observation")),
        }
        Ok(())
    }

    fn fold_owner_section(
        &mut self, entry: &Entry<Record>, family: SectionFamily,
    ) -> Result<()> {
        let carries = |family: SectionFamily| entry.sections.section(family.name()).is_some();
        match family {
            // Transaction owner sections are decoded and checked with their batch.
            SectionFamily::TableDefinitions | SectionFamily::ScopedHoldEdit | SectionFamily::InstantSeriesDelta
            | SectionFamily::SetGlobals
            | SectionFamily::OwnerCounterEdit
            | SectionFamily::DecisionBinding
            | SectionFamily::TextWriteUpdates
            | SectionFamily::RowAddresses => {
                if !carries(SectionFamily::TxBatch) {
                    return Err(invalid("A transaction owner section requires its batch"));
                }
            }
            _ => {
                if !replay_step::text_erase_carrier_valid(carries(SectionFamily::TxBatch), carries(SectionFamily::LineageMask)) {
                    return Err(invalid("Text statistics erase evidence requires its transaction or inherited mask"));
                }
            }
        }
        Ok(())
    }

    fn fold_record(&mut self, entry: &Entry<Record>, frame_version: Version) -> Result<()> {
        match &entry.record {
            Record::Reservation(record) => {
                if !self.rooted(frame_version) {
                    self.transactions.fold_control(|meta| meta.fold_reservation(record))?;
                }
            }
            Record::Extension(_) => return Err(rtdb_format_keys::log_record::extension_unsupported()),
            Record::Beacon => {}
        }
        Ok(())
    }

    fn finish_entry(
        &mut self, lsn: Lsn, entry: Entry<Record>, frame_version: Version, mut standing: standing::Standing,
        FrameEffects { publication, coverage, receipt }: FrameEffects, masks: bool,
    ) -> Result<Option<Receipt>> {
        // Even records already incorporated in an opened image count as observations.
        if publication.is_some() || coverage.is_some() {
            if !replay_step::standalone_root_observation_valid(matches!(entry.record, Record::Beacon), entry.sections.sections().len()) {
                return Err(invalid("Root observations require a standalone control frame"));
            }
            if let (None, Some(record)) = (&publication, &coverage) {
                standing = standing.covering(record.through);
            }
        }
        self.commit_observation(lsn, entry, frame_version, standing, publication, coverage)?;
        if masks { self.last_masking = lsn; }
        Ok(receipt)
    }

    fn commit_observation(
        &mut self, lsn: Lsn, entry: Entry<Record>, frame_version: Version, standing: standing::Standing,
        publication: Option<(u64, [u8; 32])>, coverage: Option<rtdb_fold_persisted::sections::RootCovered>,
    ) -> Result<()> {
        // A cut includes its later file publications but freezes the other registers at its tip.
        if replay_step::metadata_dirty_after_entry(
            self.rooted(frame_version), matches!(entry.record, Record::Reservation(_)),
            entry.sections.all_in(SectionFamily::keeps_metadata),
        ) {
            self.since_root.metadata = Some(frame_version);
        }
        let shown = self.shown(standing)?;
        // The root history is outside the candidate's rollback. Its edit is the last step that can refuse the entry, and it
        // changes nothing when it does.
        if let Some(root) = publication {
            self.root_history.publish(lsn.0, root)?;
        } else if let Some(record) = coverage {
            self.root_history.cover(lsn.0, record.publication, (record.through, record.root))?;
        }
        self.retain(entry.record, entry.sections);
        self.reach(shown);
        Ok(())
    }
}

/// Whether a record decides no transaction and no restore. The sections say so by their families, and a name without a family
/// is no such section. A batch that carries only an observation of the trust root writes no row and moves no cut.
fn decides_nothing(record: &Record, sections: &rtdb_history::Entry) -> Result<bool> {
    match record {
        Record::Extension(_) => Ok(false),
        Record::Beacon | Record::Reservation(_) => {
            Ok(sections.all_in(SectionFamily::decides_nothing) || crate::transact::is_trust_only_entry(sections)?)
        }
    }
}

fn over_head_with_root(head: HeadState, root: Option<&RootPublished>) -> Result<HeadState> {
    let head = match root {
        Some(root) => {
            let publish = &root.root_publish;
            let catalog = head.catalog().with_published(
                publish.t_through, head.meta.readable_window(), root_reader_pin(&head, publish),
            );
            head.with_catalog(Arc::new(catalog))
        }
        None => head,
    };
    head.counting_present_tables()
}

fn over_standing(head: &HeadState, predecessor: Lsn, root: Option<&RootPublished>) -> Result<standing::Standing> {
    let image = root.map_or(predecessor.0, |root| root.root_publish.through.0);
    let opened = head.cut().basis;
    standing::Standing::opened(opened.database, predecessor.0, image, opened.position())
        .ok_or_else(|| invalid("The opened root ends before the retained log starts"))
}

fn catalog_already_applied(catalog: &BoundedCatalog, version: Version, event: &CatalogEvent) -> bool {
    matches!(catalog.step(version, event),
        Err(CatalogRefusal(BoundedCatalogDecision::Table(rtdb_catalog::Decision::AlreadyApplied))))
}

fn folded_drop_sketches(catalog: &BoundedCatalog, version: Version, tables: &[rtdb_format::catalog::entry::DroppedSketches]) -> bool {
    let registry = catalog.table_catalog();
    tables.iter().all(|dropped| registry.table_of(dropped.oid).and_then(|table| registry.metadata(table))
        .is_none_or(|meta| meta.sketches_dropped.is_some_and(|drop| drop.at >= version)))
}

fn folded_cold_publish(head: &HeadState, catalog: &BoundedCatalog, version: Version, record: &rtdb_catalog::PublishRecord) -> Option<bool> {
    if let Some(cold) = record.cold_replacement() {
        Some(catalog.retired_at(record, version) && head.cold_archive(&cold.table)
            .is_some_and(|archive| archive.manifests.contains(&cold.summary)))
    } else {
        record.cold_successor().map(|successor| head.holds_cold_successor(successor))
    }
}

fn census_kind_for(
    head: &HeadState, entry: &Entry<Record>,
    has_restore: bool, has_mask: bool, has_snapshot: bool,
) -> replay_step::CensusTransitionKind {
    use rtdb_fold_persisted::sections::TxBatch;
    use rtdb_storage_encoding::schema::Schema;
    let fork_deferred = entry.fork.is_some() && head.meta.census_fold().deferred_boundary().is_some();
    replay_step::census_transition_kind(
        has_restore, has_mask, fork_deferred,
        has_snapshot, entry.sections.section(TxBatch::NAME).is_some(),
    )
}

fn missing_census_snapshot() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The census transition carries no persisted census snapshot")
}

fn require_base_entry(entry: &Entry<Record>) -> Result<()> {
    if entry.coordinates.stream != FrameStream::Home || entry.coordinates.ordinal != 0 {
        return Err(rtdb_frame_evidence::frame_header::extension_unsupported());
    }
    if !replay_step::base_entry_coordinates_valid(entry.coordinates.stream == FrameStream::Home, entry.coordinates.ordinal.into()) {
        return Err(rtdb_frame_evidence::frame_header::extension_unsupported());
    }
    entry.coordinates.require_aligned()?;
    if matches!(entry.record, Record::Extension(_)) {
        return Err(rtdb_format_keys::log_record::extension_unsupported());
    }
    Ok(())
}

pub(crate) fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_tx_contract::errors::MULTI_REPLAY, message)
}

#[test]
fn publication_uses_its_physical_slot_and_covers_metadata_through_its_logical_frontier() {
    let release = |at| roots::publication_slot(7, at, String::from("image"));
    assert_eq!(release(6), None);
    assert_eq!(release(7).as_deref(), Some("image"));
    assert_eq!(release(8), None);
    assert_eq!(roots::pending_metadata(None, 42), None);
    assert_eq!(roots::pending_metadata(Some(41), 42), None);
    assert_eq!(roots::pending_metadata(Some(42), 42), None);
    assert_eq!(roots::pending_metadata(Some(43), 42), Some(43));
    assert_eq!(roots::pending_metadata(Some(u64::MAX), u64::MAX), None);
}

#[cfg(test)]
#[test]
fn an_anchor_can_be_checked_even_at_the_last_position() {
    assert!(replay_step::needs_scan(true, u64::MAX, u64::MAX));
    assert_eq!(replay_step::first_unread(Some(u64::MAX), u64::MAX), Some(u64::MAX));
    assert_eq!(replay_step::first_unread(None, u64::MAX), None);
    assert_eq!(replay_step::first_unread(None, 3), Some(4));
    assert!(!replay_step::read_position(4, 5));
    assert!(!replay_step::opening_advances(4, 4));
    assert!(replay_step::decode_anchor(false, 4, 4));
    assert!(!replay_step::decode_anchor(true, 4, 4));
}

#[cfg(test)]
#[test]
fn a_local_root_trims_only_the_applied_prefix() {
    assert_eq!(replay_step::observed_floor(true, 4, 4, Some(5), 2), Some(5));
    assert_eq!(replay_step::observed_floor(false, 4, 4, Some(5), 2), None);
    assert_eq!(replay_step::observed_floor(true, 4, 3, Some(5), 2), None);
    assert!(replay_step::refresh_root(3, 4, Some(2), 2));
    assert!(replay_step::covered_by_trim(4, 4));
    assert_eq!(replay_step::trimmed_floor(4, Some(5)), Some(5));
    assert_eq!(replay_step::trimmed_floor(5, Some(5)), None);
}

#[cfg(test)]
#[test]
fn only_eligible_small_records_can_defer_encoding() {
    use replay_step::{defer_record, extend_small_record};

    let limit = 1 << 20;
    assert!(!defer_record(None));
    assert!(defer_record(Some(0)));
    assert!(defer_record(Some(limit)));
    assert!(!defer_record(Some(limit + 1)));
    assert_eq!(extend_small_record(limit - 1, 1), Some(limit));
    assert_eq!(extend_small_record(limit, 0), Some(limit));
    assert_eq!(extend_small_record(limit, 1), None);
    assert_eq!(extend_small_record(1, usize::MAX), None);
}

#[cfg(test)]
#[test]
fn the_binding_of_a_staged_batch_keeps_its_bytes_and_takes_its_sections_in_one_order() -> Result<()> {
    use rtdb_fold_persisted::{history::StagingRootEdit, sections::{RowAddresses, TxBatch}};
    use rtdb_format::event::DecisionBinding;
    use rtdb_storage_encoding::schema::{Framed, Schema, SchemaId};

    fn section<T: Schema>(bytes: &[u8]) -> Framed { Framed::from_parts(T::NAME.to_owned(), T::ID, bytes.to_vec()) }
    let digest = |sections: &[Framed]| -> Result<Option<[u8; 32]>> {
        Ok(StagedBatch::digest(&rtdb_history::Entry::new(sections.to_vec())?))
    };
    let batch = section::<TxBatch>(b"batch");
    let owners = [
        section::<StagingRootEdit>(b"a"), section::<RowAddresses>(b"bc"),
        section::<DecisionBinding>(b"ghij"),
    ];
    let mut hash = Sha256::new();
    hash.update(4u64.to_le_bytes());
    for (number, bytes) in [(1u8, &b"a"[..]), (2, b"bc"), (4, b"ghij")] {
        hash.update([number]);
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    hash.update(5u64.to_le_bytes());
    hash.update(b"batch");
    let [staging, rows, decision] = owners;
    assert_eq!(digest(&[staging.clone(), rows.clone(), decision.clone(), batch.clone()])?, Some(hash.finalize().into()));
    assert!(digest(&[rows.clone(), decision.clone(), batch.clone()])?.is_some());
    assert_eq!(digest(&[decision, rows.clone(), batch.clone()])?, None);
    assert_eq!(digest(&[batch.clone(), rows.clone()])?, None);
    let other = Framed::from_parts(RowAddresses::NAME.to_owned(), SchemaId([9; 32]), b"bc".to_vec());
    assert_eq!(digest(&[other, batch])?, None);
    Ok(())
}

#[cfg(test)]
mod schema_admission_tests {
    use rtdb_value::error::Result;
    use rtdb_storage_encoding::schema::{Framed, SchemaId};
    use rtdb_history::admission::SchemaAdmitted;

    #[test]
    fn takeover_binds_only_the_requested_part_of_each_packet() {
        use super::frame_index::{Backfill, empty};

        let mut index = empty();
        let packet = [[4; 32], [5; 32], [6; 32], [7; 32]];
        for (previous, last, first, through) in [(3, 6, 4, 6), (3, 7, 3, 5), (3, 7, 8, 8), (3, 7, 6, 5)] {
            assert!(matches!(index.backfill(previous, last, &packet, first, through, |d| *d), Backfill::Invalid));
        }
        assert!(index.read(4, 4).is_none());
        assert!(matches!(index.backfill(3, 7, &packet, 5, 6, |d| *d), Backfill::Done));
        assert_eq!(index.read(5, 6), Some([[5; 32], [6; 32]].concat()));
        assert!(index.read(4, 4).is_none() && index.read(7, 7).is_none());
        let mut changed = packet;
        changed[2] = [9; 32];
        assert!(matches!(index.backfill(3, 7, &changed, 4, 8, |d| *d), Backfill::Conflict(6)));
        assert_eq!(index.read(4, 6), Some(packet[..3].concat()));
        assert!(index.read(7, 7).is_none());
        assert!(matches!(index.backfill(3, 7, &packet, 4, 8, |d| *d), Backfill::Continue(8)));
        let end = u64::MAX;
        assert!(matches!(index.backfill(end - 4, end, &packet, end, end, |d| *d), Backfill::Done));
        assert_eq!(index.read(end, end), Some(vec![7; 32]));
    }

    #[tokio::test]
    async fn a_head_above_its_last_decision_is_named_only_over_retained_records_that_decide_nothing() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{history::TrustRevocations, sections::{RootCovered, TxBatch}};
        use rtdb_domain::principal_revocation::TerminalPrincipalRevocation;

        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        for at in 1..=2 {
            state.apply(Lsn(at), Entry {
                record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
                sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
            }, 1).await?;
        }
        let decided = state.transactions.cut();
        assert!(decided.basis.version() < Version(2));
        let named = state.undecided_through_head()?.expect("two Beacons decide nothing");
        assert_eq!((named.basis.version(), named.system_time), (Version(2), decided.system_time));
        assert_eq!(named.basis.database_id(), decided.basis.database_id());
        state.trim_to(Lsn(2));
        assert_eq!(state.undecided_through_head()?, None, "a record that was let go shows nothing");

        let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9))?;
        let trust = crate::transact::trust_only_entry(&TrustRevocations::new(vec![row])?.unwrap())?;
        assert!(decides_nothing(&Record::Beacon, &trust)?);
        assert!(decides_nothing(&Record::Beacon, &rtdb_history::Entry::single(&RootCovered { publication: 3, through: 2, root: [1; 32] })?)?);
        let batch = rtdb_history::Entry::single(&TxBatch { record: rtdb_tx_contract::proto::TransactionRecord { fingerprint: Some(Vec::new()), ..Default::default() }, objects: vec![] })?;
        assert!(!decides_nothing(&Record::Beacon, &batch)?, "a batch decides, whatever cut the fold stands at");
        Ok(())
    }

    #[tokio::test]
    async fn retained_charges_follow_successful_frames_and_release_only_trimmed_bytes() -> Result<()> {
        use super::*;

        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        let beacon = || Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
        };
        state.apply(Lsn(1), beacon(), u64::MAX - 7).await?;
        {
            let mut candidate = ApplyCandidate::new(&mut state);
            candidate.charge(6)?;
            assert_eq!(candidate.charge(2).unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        }
        assert_eq!(state.retained_bytes(), u64::MAX - 7);
        state.apply(Lsn(2), beacon(), 7).await?;
        assert_eq!(state.retained_bytes(), u64::MAX);
        assert_eq!(state.apply(Lsn(3), beacon(), 1).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(2));
        assert_eq!(state.retained_bytes(), u64::MAX);
        assert_eq!(state.retained_below(Lsn(0)), 0);
        assert_eq!(state.retained_below(Lsn(1)), 0);
        assert_eq!(state.retained_below(Lsn(2)), u64::MAX - 7);
        assert_eq!(state.retained_below(Lsn(9)), u64::MAX);
        assert!(!state.holds_work_from(Lsn(1)), "bare Beacons are upkeep");
        assert!(!state.holds_work_from(Lsn(3)), "a segment with no record holds no work");
        state.trim_to(Lsn(2));
        assert_eq!(state.retained_bytes(), 7);
        assert_eq!(state.retained_below(Lsn(2)), 0);
        assert_eq!(state.retained_below(Lsn(3)), 7);
        state.apply(Lsn(3), beacon(), 1).await?;
        assert_eq!(state.retained_bytes(), 8);
        state.trim_to(Lsn(4));
        assert_eq!(state.retained_bytes(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn recovered_frames_cannot_shadow_or_displace_a_resident_digest() -> Result<()> {
        use super::*;

        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        for at in [5, 6, 7, 1, 2, 3, 5, 6] {
            state.index_frame(Lsn(at), [at as u8; 32])?;
        }
        assert!(state.index_frame(Lsn(0), [0; 32]).is_err());
        assert!(state.index_frame(Lsn(6), [0; 32]).is_err());
        assert_eq!(state.frame_digests(Lsn(6), Lsn(6)), Some(vec![6; 32]));
        assert_eq!(state.frame_digests(Lsn(5), Lsn(7)), Some([[5; 32], [6; 32], [7; 32]].concat()));
        assert!(state.frame_digests(Lsn(3), Lsn(5)).is_none());
        state.index_frame(Lsn(4), [4; 32])?;
        assert_eq!(state.frame_digests(Lsn(3), Lsn(6)), Some([[3; 32], [4; 32], [5; 32], [6; 32]].concat()));
        assert!(state.frame_digests(Lsn(5), Lsn(1)).is_none());
        assert!(state.frame_digests(Lsn(6), Lsn(5)).is_none());
        state.index_frame(Lsn(u64::MAX), [8; 32])?;
        state.index_frame(Lsn(u64::MAX), [8; 32])?;
        assert_eq!(state.frame_digests(Lsn(u64::MAX), Lsn(u64::MAX)), Some(vec![8; 32]));
        state.trim_to(Lsn(3));
        assert_eq!(state.frame_digests(Lsn(4), Lsn(5)), Some([[4; 32], [5; 32]].concat()));
        state.trim_to(Lsn(6));
        assert!(state.frame_digests(Lsn(5), Lsn(5)).is_none());
        assert_eq!(state.frame_digests(Lsn(6), Lsn(7)), Some([[6; 32], [7; 32]].concat()));
        Ok(())
    }

    #[tokio::test]
    async fn base_replay_refuses_the_first_required_extension_admission() {
        use super::*;
        use rtdb_storage_encoding::schema::Schema;
        use rtdb_value::error::{Kind, UnsupportedKind};

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
        let admission = SchemaAdmitted::from_single("rtdb.history.RestoreCause", rtdb_storage_encoding::schema::SchemaId([0x83; 32]));
        let entry: Entry<_> = Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
            sections: rtdb_history::Entry::single(&admission).unwrap(), fork: None, witnessed: Vec::new(),
        };

        let error = state.apply(Lsn(1), entry, 0).await.err().unwrap();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
        assert_eq!(state.head, Lsn(0));
        assert_eq!(state.stream, FrameCoordinates::default());
        assert!(!state.stream_fixed);
        assert!(state.transactions.head().meta.index().admitted().is_empty());
    }

    #[tokio::test]
    async fn frozen_singleton_stage_clock_advances_time_with_an_unchanged_root() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_storage_encoding::schema::Schema;

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        let beacon = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections, fork: None, witnessed: Vec::new(),
        };

        let ordered = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY)
            .at_stage_decision(Timestamp(40), None)?;
        let frozen = b"\x0a\x02\x10\x00\x12\x02\x10\x00\x18\x50\x28\x01";
        let section = Framed::from_parts(StagingRootEdit::NAME.into(), StagingRootEdit::ID, frozen.to_vec());
        assert_eq!(section.decode::<StagingRootEdit>()?, ordered);
        let singleton = rtdb_history::Entry::single(&ordered)?;
        assert_eq!(singleton.sections(), std::slice::from_ref(&section));

        let batch = Framed::encode(&TxBatch { record: Default::default(), objects: Vec::new() })?;
        let paired = rtdb_history::Entry::new(vec![section, batch])?;
        let error = state.apply(Lsn(1), beacon(paired), 0).await.unwrap_err();
        assert_eq!(error.message.as_deref(), Some("A transaction cannot carry a separately timed Stage decision"));
        assert_eq!(state.head, Lsn(0));
        assert!(state.apply(Lsn(1), beacon(singleton), 0).await?.is_none());
        let meta = &state.transactions.head().meta;
        assert_eq!(meta.staging_root(), &StagingRoot::EMPTY);
        assert_eq!(meta.publication_order_time(), Timestamp(40));

        let untimed = StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY);
        let refused = state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&untimed)?), 0).await.unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::INVALID_SECTION);
        assert_eq!(state.head, Lsn(1));
        Ok(())
    }

    #[tokio::test]
    async fn a_global_edit_without_its_transaction_batch_refuses() {
        use super::*;
        use rtdb_fold_persisted::history::SetGlobals;
        use rtdb_storage_encoding::schema::Schema;

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
        let beacon = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections, fork: None, witnessed: Vec::new(),
        };
        let admitted = SchemaAdmitted::from_single(SetGlobals::NAME, SetGlobals::ID);
        state.apply(Lsn(1), beacon(rtdb_history::Entry::single(&admitted).unwrap()), 0).await.unwrap();

        let edit = SetGlobals(std::collections::BTreeMap::from([(b"release".to_vec(), [3; 32])]));
        let error = state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&edit).unwrap()), 0).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(error.message.as_deref(), Some("A transaction owner section requires its batch"));
        assert_eq!(state.head, Lsn(1));
    }

    #[tokio::test]
    async fn a_trust_batch_needs_an_earlier_enrollment_before_it_can_fold() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{history::{PrincipalRevocationCheckpoint, TrustRevocations}, sections::TxBatch};
        use rtdb_storage_encoding::{schema::Schema};
        use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

        let catalogs = crate::follower::tests::test_catalogs();
        let db = Uuid::from_u128(42);
        let head = rtdb_fold_persisted::catalog::roots::empty(db, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        let beacon = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections, fork: None, witnessed: Vec::new(),
        };
        let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9))?;
        let observation = crate::transact::trust_only_entry(&TrustRevocations::new(vec![row.clone()])?.unwrap())?;
        let batch = SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID);
        let revocations = SchemaAdmitted::from_single(PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID);

        let error = state.apply(Lsn(1), beacon(observation.clone()), 0).await.unwrap_err();
        assert_eq!(error.code, rtdb_value::errors::BEHIND_SCHEMA);
        state.apply(Lsn(1), beacon(rtdb_history::Entry::single(&revocations)?), 0).await?;
        let error = state.apply(Lsn(2), beacon(observation.clone()), 0).await.unwrap_err();
        assert_eq!(error.code, rtdb_value::errors::BEHIND_SCHEMA);
        assert_eq!(state.head, Lsn(1));
        assert!(state.transactions.head().meta.principal_revocations().is_empty());
        state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&batch)?), 0).await?;
        assert!(state.apply(Lsn(3), beacon(observation), 0).await?.is_none());
        assert_eq!(state.transactions.head().meta.principal_revocations().receipt(&row.principal()), Some((&row, Version(3))));
        Ok(())
    }

    #[tokio::test]
    async fn only_a_matching_rebased_publication_can_install_a_new_cursor() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{catalog::roots, sections::RootPublish as Publication};
        use rtdb_unit_store::retirement::RetirementProbe;
        use rtdb_storage_encoding::coord::{Cut, Lsn as RootLsn, TimedCut};

        let catalogs = crate::follower::tests::test_catalogs();
        let db = Uuid::from_u128(42);
        let empty = roots::empty(db, &catalogs);
        let time = Timestamp(10);
        let meta = empty.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 1), system_time: time })?;
        let image = catalogs.checkpoint(empty.catalog(), &meta)?;
        let through = RootLsn(1);
        let names = image.write_delta(empty.catalog(), through)?.objects()?;
        let probe = RetirementProbe::begin(&catalogs.store, &names[0].0).await?;
        assert!(probe.close(&catalogs.store).await?);
        let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
        assert!(sealed.next_page() > image.next_page());
        let publish = RootPublish {
            through, frontier: Version(1), root: root.digest, chain: [0; 32],
            fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let beacon = |publication| -> Result<_> { Ok(Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::single(&Publication(publication))?, fork: None, witnessed: Vec::new(),
        }) };
        let window = meta.readable_window();
        let mut state = Committed::over(empty.with_meta(Arc::new(meta)), &catalogs, window, Lsn(2), None).await?;
        assert!(state.chain.is_none());
        assert_eq!(state.apply(Lsn(2), beacon(publish.clone())?, 17).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        state.chain = Some(published_chain(&publish));
        let before = Arc::clone(state.transactions.head().catalog());
        let mut other = publish.clone();
        other.fold[0] ^= 1;
        let error = state.apply(Lsn(2), beacon(other)?, 17).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert!(Arc::ptr_eq(&before, state.transactions.head().catalog()));
        assert_eq!(state.head, Lsn(1));
        assert!(state.newest_root().is_none());
        state.apply(Lsn(2), beacon(publish.clone())?, 17).await?;
        assert_eq!(state.head, Lsn(2));
        assert_eq!(state.publication_at(Lsn(1)), Some(&publish));
        let newest = state.newest_root().unwrap();
        assert!(newest.releases_log() && matches!(newest.cover, RootCover::Complete(covered) if covered.through() == 1));
        assert_eq!(state.transactions.head().catalog().next_page(), sealed.next_page());
        assert_eq!(state.delta_base().unwrap().top_digest(through)?, root.digest);
        Ok(())
    }

    /// A log can hold a root published over a group that lacked its batch-time row. The database opens over it, the time
    /// stays live here, and no record that alone holds the time may go for that root.
    #[tokio::test]
    async fn a_root_over_a_live_batch_time_applies_and_releases_no_record() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{catalog::roots, live::LiveIndex, sections::RootPublish as Publication};
        use rtdb_storage_encoding::coord::{Cut, Lsn as RootLsn, TimedCut};

        let catalogs = crate::follower::tests::test_catalogs();
        let db = Uuid::from_u128(42);
        let empty = roots::empty(db, &catalogs);
        let time = Timestamp(10);
        let meta = empty.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 1), system_time: time })?;
        let image = catalogs.checkpoint(empty.catalog(), &meta)?;
        let through = RootLsn(1);
        let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
        let publish = RootPublish {
            through, frontier: Version(1), root: root.digest, chain: [0; 32],
            fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let first = TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: time };
        let live = LiveIndex::new(None, Default::default())
            .apply(&StagedWrite::new(first, None, std::collections::BTreeMap::new())?)?;
        let window = meta.readable_window();
        let head = HeadState::from_parts(empty.catalog().as_ref().clone(), Arc::new(meta), live, catalogs.lineage_keys.clone())?;
        let mut state = Committed::over(head, &catalogs, window, Lsn(2), None).await?;
        state.chain = Some(published_chain(&publish));
        let entry: Entry<_> = Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::single(&Publication(publish))?, fork: None, witnessed: Vec::new(),
        };
        state.apply(Lsn(2), entry, 17).await?;
        let newest = state.newest_root().unwrap();
        assert!(matches!(newest.cover, RootCover::TimesLive));
        assert!(!newest.releases_log());
        assert_eq!(state.transactions.head().live().batch_times().get(&1), Some(&time));
        Ok(())
    }

    /// A root whose witness was lowered opens, since no merge is folded in it yet. The log above it still names the floor
    /// each merge reclaimed under, so replay stops at the first record above the root's floor.
    #[tokio::test]
    async fn a_merge_above_a_lowered_retry_floor_does_not_replay() -> Result<()> {
        use super::*;
        use rtdb_catalog::{PublishRecord, publish::Publication};
        use rtdb_fold_persisted::{catalog::roots, sections::CatalogPublish};
        use rtdb_storage_encoding::{coord::{Cut, Lsn as RootLsn, TimedCut}, object::{ObjectName, ObjectSpace}};

        let catalogs = crate::follower::tests::test_catalogs();
        let db = Uuid::from_u128(42);
        let empty = roots::empty(db, &catalogs);
        let (time, through) = (Timestamp(10), RootLsn(1));
        let merge = PublishRecord::fixture(&Publication {
            table_oid: 1, base: RootLsn(1), inputs: vec![ObjectName { space: ObjectSpace::from_bytes([1; 32]), seq: 0 }],
            tail: None, outputs: Vec::new(), absorbs_erase: None, horizon: None,
        }, Vec::new())?;
        let mut wire = merge.wire().clone();
        wire.retry_floor = Some(20);
        let merge = PublishRecord::try_from(wire)?;
        for (floor, stops) in [(None, true), (Some(Timestamp(19)), true), (Some(Timestamp(20)), false)] {
            let meta = empty.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 1), system_time: time })?;
            let meta = match floor { Some(floor) => meta.witnessed(floor), None => meta };
            let image = catalogs.checkpoint(empty.catalog(), &meta)?;
            let (root, sealed) = roots::write_root(&image, empty.catalog(), through, &catalogs.store).await?;
            let publish = RootPublish {
                through, frontier: Version(1), root: root.digest, chain: [0; 32],
                fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            };
            let mut state = Committed::from_root_object(db, &catalogs, meta.readable_window(), publish).await?;
            assert_eq!(state.transactions.head().meta.effective_retry_floor(), floor);
            let entry: Entry<_> = Entry {
                record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
                sections: rtdb_history::Entry::single(&CatalogPublish(merge.clone()))?, fork: None, witnessed: Vec::new(),
            };
            // The input is in no catalog, so the admitted record fails too, for that and not for its floor.
            let refused = state.apply(Lsn(2), entry, 17).await.err();
            let for_floor = refused.as_ref().is_some_and(|error| error.code == rtdb_tx_contract::errors::MULTI_REPLAY
                && error.message.as_deref().is_some_and(|message| message.contains("above the retry floor")));
            assert_eq!(for_floor, stops, "{floor:?}: {refused:?}");
            if stops { assert_eq!(state.head, Lsn(1)); }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_cached_catalog_cannot_stand_for_another_cut_or_time() -> Result<()> {
        use rtdb_catalog::publish::RootPublish;
        use rtdb_fold_persisted::catalog::roots;
        use rtdb_storage_encoding::coord::{Cut, Lsn, TimedCut, Version};
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;

        let catalogs = crate::follower::tests::test_catalogs();
        let db = Uuid::from_u128(42);
        let head = roots::empty(db, &catalogs);
        let through = Lsn(7);
        let time = Timestamp(100);
        let meta = head.meta.advance(TimedCut { basis: Cut::new(db.into_bytes(), 47), system_time: time })?;
        let image = head.catalog().with_head_image_with(&meta, &rtdb_fold_persisted::BaseHead, &roots::base_inventory())?;
        let (object, sealed) = roots::write_root(&image, head.catalog(), through, &catalogs.store).await?;
        let publish = RootPublish {
            through, frontier: Version(47), root: object.digest, chain: [0; 32],
            fold: sealed.fold_digest(through)?, t_through: time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let opened = roots::open(object, &publish, &catalogs).await?;
        assert_eq!(opened.meta.head(), meta.head());
        let alias = Lsn((1_u64 << 62) | through.0);
        let oversized = RootPublish { through: alias, frontier: Version(alias.0), ..publish.clone() };
        assert_eq!(roots::root(db, &oversized), object);
        for wrong in [
            oversized,
            RootPublish { through: Lsn(8), ..publish.clone() },
            RootPublish { t_through: Timestamp(101), ..publish.clone() },
            RootPublish { frontier: Version(46), ..publish.clone() },
            RootPublish { fold: [1; 32], ..publish.clone() },
        ] {
            let error = roots::open(object, &wrong, &catalogs).await.err().expect("substituted publication");
            assert_eq!(error.code, rtdb_fold_contract::errors::INSTALL_REFUSED);
        }
        Ok(())
    }

    #[tokio::test]
    async fn retained_trust_checks_the_overlapping_and_adjacent_predecessors() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{history::{PrincipalRevocationCheckpoint, TrustRevocations}, sections::TxBatch};
        use rtdb_storage_encoding::{schema::Schema};
        use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

        let catalogs = crate::follower::tests::test_catalogs();
        let db = Uuid::from_u128(42);
        let duration = std::time::Duration::from_secs(60);
        let inventory = catalogs.schemas()?;
        let log = rtdb_log::test_support::memory_log();
        let codec = RecordCodec::aligned(db).in_cell("cell");
        let view = LogView { log: &log, codec: &codec };
        let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9))?;
        let observation = crate::transact::trust_only_entry(&TrustRevocations::new(vec![row.clone()])?.unwrap())?;
        let beacon = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections, fork: None, witnessed: Vec::new(),
        };
        let enrollment = SchemaAdmitted::from_single(PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID);
        let absent = AdmittedSchemas::default().apply(SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID), &inventory)?;
        let enrolled = absent.apply(enrollment.clone(), &inventory)?;
        assert_eq!(enrolled.apply(enrollment.clone(), &inventory)?, absent.apply(enrollment.clone(), &inventory)?);

        let head = rtdb_fold_persisted::catalog::roots::empty(db, &catalogs);
        let meta = Arc::new(head.meta.admit_schemas(SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID), &inventory)?
            .admit_schemas(enrollment.clone(), &inventory)?);
        let head = head.with_meta(meta);
        let root_publish = RootPublish {
            through: rtdb_storage_encoding::coord::Lsn(10), frontier: Version(10), root: [1; 32],
            chain: [0; 32], fold: [2; 32], t_through: Timestamp::MIN,
            reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let root = RootPublished {
            at: Lsn(11), root: rtdb_fold_persisted::catalog::roots::root(db, &root_publish), root_publish, cover: RootCover::Opened,
        };
        let mut negative = root.clone();
        negative.root_publish.frontier = Version(9);
        assert_eq!(Committed::over(head.clone(), &catalogs, duration, Lsn(11), Some(negative)).await.err().unwrap().code,
            rtdb_frame_evidence::errors::VERSION_UNMAPPED);

        let mut offset = root.clone();
        offset.root_publish.frontier = Version(50);
        let mut mapped = Committed::over(head.clone(), &catalogs, duration, Lsn(4), Some(offset)).await?;
        for (end, coordinates, expected) in [
            (43, FrameCoordinates::aligned(40), Some(rtdb_tx_contract::errors::MULTI_REPLAY)),
            (3, FrameCoordinates::aligned(41), Some(rtdb_frame_evidence::errors::STREAM_MISALIGNED)),
            (3, FrameCoordinates::aligned(40), None),
        ] {
            let cut = rtdb_fold_persisted::sections::FlushCut::Boundary {
                end: rtdb_storage_encoding::coord::Lsn(end), through_tx: Some(Version(43)),
            };
            let mut entry = beacon(rtdb_history::Entry::single(&cut)?);
            entry.coordinates = coordinates;
            let checked = mapped.check_entry(Lsn(4), &entry, Some(&enrolled), Some(view))?;
            let result = mapped.apply_checked(Lsn(4), entry, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await;
            assert_eq!(result.err().map(|error| error.code), expected);
        }
        assert_eq!(mapped.version_at(mapped.head)?, Version(44));
        let mut control = beacon(observation.clone());
        control.coordinates = FrameCoordinates::aligned(41);
        assert_eq!(mapped.read_stream(Lsn(5), &control).unwrap_err().code, rtdb_frame_evidence::errors::STREAM_MISALIGNED);
        control.coordinates = FrameCoordinates::aligned(40);
        let checked = mapped.check_entry(Lsn(5), &control, Some(&enrolled), Some(view))?;
        assert!(mapped.apply_checked(Lsn(5), control, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await?.is_none());
        assert_eq!(mapped.version_at(mapped.head)?, Version(45));
        assert!(mapped.transactions.head().meta.principal_revocations().is_empty());

        let mut state = Committed::over(head.clone(), &catalogs, duration, Lsn(9), Some(root.clone())).await?;

        let covered = beacon(observation.clone());
        assert_eq!(state.check_entry(Lsn(9), &covered, Some(&absent), Some(view)).err().unwrap().code,
            rtdb_value::errors::BEHIND_SCHEMA);
        assert_eq!(state.check_entry(Lsn(9), &covered, None, Some(view)).err().unwrap().code,
            rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(8));

        let checked = state.check_entry(Lsn(9), &covered, Some(&enrolled), Some(view))?;
        assert!(state.apply_checked(Lsn(9), covered, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await?.is_none());
        assert!(state.transactions.head().meta.principal_revocations().is_empty());
        let exact_repeat = beacon(rtdb_history::Entry::single(&enrollment)?);
        state.check_entry(Lsn(10), &exact_repeat, Some(&enrolled), Some(view))?;
        let chain = rtdb_fold_core::digest::chain_link(rtdb_fold_core::digest::chain_link([4; 32], [5; 32]), [6; 32]);
        let base = FrameChain::anchored([4; 32], 8);
        let frames = [[5; 32], [6; 32]].concat();
        let link = rtdb_fold_core::digest::chain_link;
        let suffix = base.extended(10, &frames, link).unwrap();
        assert_eq!(suffix.covering(10), Some(chain));
        assert!(base.extended(9, &frames, link).is_none());
        let next = base.link(9, [5; 32], link).unwrap();
        assert_eq!(next.read(10, [6; 32], link).unwrap().covering(10), Some(chain));
        assert_eq!(suffix.read(9, [5; 32], link).unwrap().covering(10), Some(chain));
        assert!(base.read(10, [6; 32], link).is_none());

        let mut adjacent = Committed::over(head, &catalogs, duration, Lsn(11), Some(root)).await?;
        let adjacent_observation = beacon(observation);
        let checked = adjacent.check_entry(Lsn(11), &adjacent_observation, Some(&enrolled), Some(view))?;
        assert!(adjacent.check_entry(Lsn(11), &adjacent_observation, Some(&absent), Some(view)).is_err());
        assert!(adjacent.apply_checked(Lsn(11), adjacent_observation, 0, checked, ReplayPreparation::AlreadyPrepared, Committed::read_stream).await?.is_none());
        assert_eq!(adjacent.transactions.head().meta.principal_revocations().receipt(&row.principal()), Some((&row, Version(11))));
        Ok(())
    }

    #[tokio::test]
    async fn a_refused_last_fold_leaves_the_original_admission_and_stream() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{history::{StagingRoot, StagingRootEdit}, sections::TxBatch};
        use rtdb_storage_encoding::schema::Schema;

        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        let entry = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
            sections, fork: None, witnessed: Vec::new(),
        };
        let admission = SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID);
        let admission = Framed::encode(&admission)?;
        let untimed = Framed::encode(&StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY))?;

        assert!(state.apply(Lsn(1), entry(rtdb_history::Entry::new(vec![admission.clone(), untimed])?), 0).await.is_err());
        assert_eq!(state.head, Lsn(0));
        assert!(!state.stream_fixed);
        assert!(state.transactions.head().meta.admitted_schemas().is_empty());
        state.apply(Lsn(1), entry(rtdb_history::Entry::new(vec![admission])?), 0).await?;
        state.transactions.head().meta.admitted_schemas().require::<TxBatch>()?;
        Ok(())
    }

    /// `Logkeeper.Fold.machineM_checkpoint`, refusal half, at `Committed`'s step: a refused frame leaves the state at
    /// its prefix, and no extension of the refused prefix applies (the next position is refused as out of order, the
    /// refused frame is refused again); the unrefused log still resumes from that same state.
    #[tokio::test]
    async fn a_refused_prefix_refuses_every_extension() -> Result<()> {
        use super::*;
        use rtdb_fold_persisted::{history::{StagingRoot, StagingRootEdit}, sections::TxBatch};
        use rtdb_storage_encoding::schema::Schema;

        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(Uuid::from_u128(42), &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await?;
        let entry = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::aligned(17),
            sections, fork: None, witnessed: Vec::new(),
        };
        let admission = SchemaAdmitted::from_single(TxBatch::NAME, TxBatch::ID);
        let admission = Framed::encode(&admission)?;
        let untimed = Framed::encode(&StagingRootEdit::new(StagingRoot::EMPTY, StagingRoot::EMPTY))?;
        let refused = rtdb_history::Entry::new(vec![admission.clone(), untimed])?;
        let applies = rtdb_history::Entry::new(vec![admission])?;

        assert!(state.apply(Lsn(1), entry(refused.clone()), 0).await.is_err());
        assert_eq!(state.head, Lsn(0));
        assert!(state.apply(Lsn(2), entry(applies.clone()), 0).await.is_err());
        assert_eq!(state.head, Lsn(0));
        assert!(state.apply(Lsn(1), entry(refused), 0).await.is_err());
        assert_eq!(state.head, Lsn(0));
        state.apply(Lsn(1), entry(applies), 0).await?;
        assert_eq!(state.head, Lsn(1));
        Ok(())
    }

    #[tokio::test]
    async fn a_trust_batch_folds_the_scoped_observation_without_an_application_receipt() {
        use super::*;
        use rtdb_fold_persisted::history::{PrincipalRevocationCheckpoint, TrustRevocations};
        use rtdb_storage_encoding::{schema::Schema};
        use rtdb_domain::{principal_revocation::TerminalPrincipalRevocation};

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
        let beacon = |sections| Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections, fork: None, witnessed: Vec::new(),
        };
        let eager = state.transactions.head().meta.admitted_schemas().admissions(&state.readable_schemas).unwrap().unwrap();
        state.apply(Lsn(1), beacon(rtdb_history::Entry::single(&eager).unwrap()), 0).await.unwrap();
        let enrollment = SchemaAdmitted::from_single(PrincipalRevocationCheckpoint::NAME, PrincipalRevocationCheckpoint::ID);
        state.apply(Lsn(2), beacon(rtdb_history::Entry::single(&enrollment).unwrap()), 0).await.unwrap();

        let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(9)).unwrap();
        let edit = TrustRevocations::new(vec![row.clone()]).unwrap().unwrap();
        let sections = crate::transact::trust_only_entry(&edit).unwrap();
        let log = rtdb_log::test_support::memory_log();
        let in_cell = |cell| RecordCodec::aligned(database).in_cell(cell);
        let wrong_cell = state.apply_log(&log, &in_cell("other"), Lsn(3), beacon(sections.clone()), 0)
            .await.unwrap_err();
        assert_eq!(wrong_cell.code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(2));
        assert!(state.transactions.head().meta.principal_revocations().is_empty());

        let receipt = state.apply_log(&log, &in_cell("cell"), Lsn(3), beacon(sections), 0)
            .await.unwrap();
        assert!(receipt.is_none());
        assert_eq!(state.head, Lsn(3));
        assert_eq!(state.transactions.head().meta.principal_revocations().receipt(&row.principal()), Some((&row, Version(3))));
    }

    #[tokio::test]
    async fn replay_at_a_supplied_version_still_requires_the_next_log_position() {
        use super::*;

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), Lsn(1), None).await.unwrap();
        let entry = || Entry {
            record: Record::Beacon, epoch: WriterEpoch(1), coordinates: FrameCoordinates::default(),
            sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
        };

        let error = state.apply_at(Lsn(2), Version(18), entry(), 0).await.unwrap_err();
        assert_eq!(error.code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(state.head, Lsn(0));
        assert!(state.apply_at(Lsn(1), Version(17), entry(), 0).await.unwrap().is_none());
        assert_eq!(state.head, Lsn(1));
        assert!(!state.stream_fixed);
    }

    #[test]
    fn folding_an_unreadable_schema_admission_refuses_behind_schema() {
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let unknown = SchemaAdmitted::from_single("rtdb.test.UnknownFamily", SchemaId([0xaa; 32]));
        let section = Framed::encode(&unknown).unwrap();
        let decoded: SchemaAdmitted = section.decode().unwrap();
        let meta = rtdb_fold_persisted::history::DbHead::genesis([1; 16]);
        assert!(meta.admit_schemas(decoded, &inventory).unwrap_err().is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::BehindSchema)));
    }
}

#[cfg(test)]
mod log_tests;

#[cfg(test)]
mod stage_2_tests {
    use super::*;

    #[test]
    fn a_single_log_reservation_does_not_switch_aligned_replay() {
        let reservation = Record::Reservation(rtdb_format_keys::log_record::reservation::ReservationRecord {
            sequence: 2,
            event: rtdb_format_keys::log_record::reservation::ReservationEvent::Lapsed,
        });
        let entry: Entry<_> = Entry {
            record: reservation, epoch: WriterEpoch(1), fork: None, sections: Default::default(),
            witnessed: Vec::new(), coordinates: Default::default(),
        };
        let bytes = crate::log_entry::encode_continuing(&entry.record, &entry.sections).unwrap();
        let (record, sections) = crate::log_entry::decode_continuing(&bytes).unwrap();
        assert_eq!((record, sections), (entry.record, entry.sections));
    }


}

#[cfg(test)]
mod stream_index_tests {
    use super::*;
    use rtdb_storage_encoding::coord::TimedCut;

    #[test]
    fn a_replayed_import_requires_the_opened_predecessor_and_recorded_time() -> Result<()> {
        use rtdb_history::lineage::ForkPoint;
        let child = Uuid::from_u128(1);
        let source = Uuid::from_u128(2);
        let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new(source.into_bytes(), 40), system_time: Timestamp(100) };
        let birth = ForkedBirth::imported(child.into(), source.into(), ForkPoint { cut }, [8; 32], rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
        let origin = birth.import_cut().unwrap();
        let image = birth::Image {
            at: 0, digest: Some([8; 32]), child: child.into_bytes(), lost: Some(source.into_bytes()),
            version: 40, time: 100,
        };
        let check = |candidate| birth::check(1, Some(&origin), || Some(candidate)).map_err(invalid_import);
        check(image)?;
        for wrong in [
            birth::Image { at: 1, ..image },
            birth::Image { digest: None, ..image },
            birth::Image { digest: Some([9; 32]), ..image },
            birth::Image { child: [3; 16], ..image },
            birth::Image { lost: None, ..image },
            birth::Image { lost: Some([3; 16]), ..image },
            birth::Image { version: 41, ..image },
            birth::Image { time: Timestamp::MIN.0, ..image },
            birth::Image { time: 99, ..image },
            birth::Image { time: 101, ..image },
        ] {
            assert_eq!(check(wrong).unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        }
        assert!(birth::check(1, None, || Some(image)).is_err());
        assert!(birth::check(1, Some(&origin), || None).is_err());
        assert!(birth::check(1, None, || None).is_ok());
        assert!(birth::check(2, None, || panic!("ordinary records have no birth to load")).is_ok());
        Ok(())
    }

    /// An earlier build kept counting the rows of a table that one commit dropped and defined again, and signed such a census.
    #[tokio::test]
    async fn a_mask_that_an_earlier_build_recorded_opens_and_an_opened_census_counts_only_present_tables() -> Result<()> {
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        use rtdb_fold_persisted::{
            catalog::{roots, write_census_snapshot}, census::{CountedChange, RowSize, table_id}, meta::BranchTable, sections::CensusSnapshot,
        };
        use rtdb_storage_encoding::{coord::{Cut, TimedCut}, id::Iid};
        use {rtdb_storage_encoding::id::TableRef, rtdb_value::time::Interval};

        let catalogs = crate::follower::tests::test_catalogs();
        let database = Uuid::from_u128(42);
        let table = TableRef::new("app", "rows");
        let empty = roots::empty(database, &catalogs);
        let at = Timestamp(20);
        let defined = |generation| -> Result<_> {
            let meta = empty.meta.advance(TimedCut { basis: Cut::new(database.into_bytes(), 2), system_time: at })?
                .define(table.clone(), BranchTable { generation, ..BranchTable::default() }, Timestamp::MIN)?;
            Ok(empty.clone().with_meta(Arc::new(meta)))
        };
        let head = defined(2)?;
        let id = table_id(head.snapshot().lineage_keys(), &table);
        let counted = |head: &HeadState, versions: &[(u8, u64)]| -> Result<_> {
            let mut fold = head.meta.census_fold().clone();
            for &(iid, version) in versions {
                let size = RowSize { key_bytes: 1, value_bytes: 1, index_bytes: 0 };
                let mark = EraseMark { time: at, version, ordinal: 0 };
                fold.apply((id, Iid([iid; 16])), at, Interval::ALL, mark, CountedChange::Put(size))?;
            }
            Ok(head.clone().with_census(fold))
        };
        let counting = |versions: &[(u8, u64)]| counted(&head, versions);
        let none = LineageErasures::default();
        let earlier = counting(&[(4, 1), (5, 2)])?;
        let names = catalogs.lineage_keys.object_names();
        let mut recorded = earlier.census_for_lineage_masks(Timestamp(31), &none)?;
        assert_eq!(recorded.aggregate().total()?.live_keys, 2);
        let (digest, _) = write_census_snapshot(database, &recorded, names, &catalogs.store).await?;
        let snapshot = CensusSnapshot::base(digest);

        let stale = counting(&[(5, 2)])?.load_lineage_mask_census(&snapshot, &none).await;
        assert_eq!(stale.err().unwrap().code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);
        let other = counting(&[(6, 2)])?.load_lineage_mask_census(&snapshot, &none).await;
        assert_eq!(other.err().unwrap().code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);

        recorded.apply((id, Iid([4; 16])), at, Interval::ALL, EraseMark { time: at, version: 2, ordinal: 0 }, CountedChange::Delete)?;
        assert_eq!(recorded.aggregate().total()?.live_keys, 1);
        let (digest, _) = write_census_snapshot(database, &recorded, names, &catalogs.store).await?;
        let snapshot = CensusSnapshot::base(digest);
        let later = counting(&[(5, 2)])?.load_lineage_mask_census(&snapshot, &none).await?;
        assert_eq!(later.aggregate(), recorded.aggregate());

        let state = Committed::over(earlier, &catalogs, std::time::Duration::from_secs(60), Lsn(3), None).await?;
        assert_eq!(state.transactions.head().meta.census_aggregate().total()?.live_keys, 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_lineage_mask_refuses_a_snapshot_from_the_previous_predecessor_at_equal_time() -> Result<()> {
        use rtdb_erase_ledger::erase_ledger::{EraseLedger, ErasureReader, Issued, MaskingMarks, OwedEntry};
        use rtdb_fold_persisted::{
            catalog::{roots, write_census_snapshot},
            census::RowSize,
            history::lineage_mask::LineageMask,
            sections::CensusSnapshot,
        };
        use rtdb_storage_encoding::{coord::Version, id::Iid, schema::Framed};
        use {rtdb_storage_encoding::id::TableRef, rtdb_value::time::Interval};

        let database = Uuid::from_u128(42);
        let issuer = Uuid::from_u128(41);
        let marks = MaskingMarks::new(
            rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()),
        );
        let mut catalogs = crate::follower::tests::test_catalogs();
        catalogs.roots.erase_reader = Arc::new(ErasureReader::new(Arc::clone(&catalogs.store), "test".into(), Uuid::nil(), Some(marks.clone())));
        let head = roots::empty(database, &catalogs);
        let unit = rtdb_storage_encoding::key_id::KeyId::of(b"unit/closed");
        let sample = |at, attachment: &[u8]| rtdb_schema::instant::Sample {
            at_micros: at, label: vec![1], value: vec![2], units: [attachment.to_vec()].into(),
            accepted_micros: Some(1), expires_micros: None, expires_after_micros: None,
        };
        let key = rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey::new(
            TableRef::new("app", "samples"), vec![1], vec![2],
        );
        let mut inherited = head.meta.instant_series().clone();
        let kept = sample(1, b"unit/kept");
        let block = rtdb_fold_persisted::persisted::timeseries_store::PersistedTimeSeriesBlock::from_samples(
            Version(1), &[kept.clone(), sample(2, b"unit/closed")],
        )?;
        inherited.append_inherited(key.clone(), block)?;
        let head = head.with_instant_series(inherited);
        let table = TableRef::new("app", "rows");
        let data_time = Timestamp(20);
        let moment = Timestamp(31);
        let lsn = Lsn(8);
        let coordinates = FrameCoordinates::aligned_at(lsn, Version(48))?;
        let ledger = EraseLedger::new(Arc::clone(&catalogs.store), catalogs.store.as_ref().clone(), "test".into(), issuer, Some(marks));
        ledger.write(&catalogs.store, OwedEntry {
            after: None, erase_ordinals: Default::default(),
            position: 2, t_e: Timestamp(25), erase_by: Timestamp(100),
            erased: &[], versions: &[], places: &Default::default(), units: &[unit.0], resolves: &[], rows_owed: false, part_of: None,
            scope: vec![issuer, database], inflight: rtdb_fold_core::erasure::EraseInflight::DEFAULT,
        }).await?;
        let issued = Issued { time: Timestamp(25), ordinals: &Default::default(), units: &[unit.0], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE };
        ledger.publish_and_mark(2, None, issued).await?;
        let mask = LineageMask {
            erases: vec![(issuer.into(), Version(2))], rows: Vec::new(), subjects: Default::default(),
        };
        let erases = [(issuer.into_bytes(), 2)];
        let masks = head.open_lineage_masks(&catalogs.erase_reader, &erases).await?;

        let predecessor = |iid| {
            let mut fold = head.meta.census_fold().clone();
            fold.put((Iid::MIN, iid), data_time, Interval::new(data_time, Timestamp::MAX)?,
                RowSize { key_bytes: 1, value_bytes: 1, index_bytes: 0 })?;
            Ok::<_, Anomaly>(head.clone().with_census(fold))
        };
        let older = predecessor(Iid([4; 16]))?.census_for_lineage_masks(moment, &masks)?;
        let actual = predecessor(Iid([5; 16]))?;
        let expected = actual.census_for_lineage_masks(moment, &masks)?;
        assert_eq!(older.time(), expected.time());
        assert_eq!(older.moment_time(), expected.moment_time());
        assert_eq!(older.aggregate(), expected.aggregate());

        let names = catalogs.lineage_keys.object_names();
        let (stale, _) = write_census_snapshot(database, &older, names, &catalogs.store).await?;
        let (current, _) = write_census_snapshot(database, &expected, names, &catalogs.store).await?;
        assert_ne!(stale, current);
        let entry = |digest| Ok::<_, Anomaly>(Entry {
            epoch: WriterEpoch(2), record: Record::Beacon, fork: None, witnessed: Vec::new(), coordinates,
            sections: rtdb_history::Entry::new(vec![
                Framed::encode(&mask)?,
                Framed::encode(&CensusSnapshot::base(digest))?,
            ])?,
        });
        let mut state = Committed::over(actual, &catalogs, std::time::Duration::from_secs(60), lsn, None).await?;
        state.stream = coordinates;
        state.stream_fixed = true;

        let refusal = state.make_resident(lsn, &entry(stale)?).await.unwrap_err();
        assert_eq!(refusal.code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);
        assert_eq!(state.head, Lsn(7));
        assert_eq!(state.transactions.head().meta.applied_erase_mask(issuer.into_bytes()), None);
        assert_eq!(state.transactions.head().meta.census_fold().moment_time(), data_time);
        assert_eq!(state.transactions.head().meta.instant_series().series()[&key].blocks()[0].row_count, 2);

        let accepted = entry(current)?;
        state.make_resident(lsn, &accepted).await?;
        let substituted = state.apply(lsn, entry(stale)?, 0).await.unwrap_err();
        assert_eq!(substituted.code, rtdb_fold_persisted::errors::SNAPSHOT_MISMATCH);
        assert_eq!(state.head, Lsn(7));
        state.apply(lsn, accepted, 0).await?;
        assert_eq!(state.head, lsn);
        assert_eq!(state.transactions.head().meta.applied_erase_mask(issuer.into_bytes()), Some(2));
        assert_eq!(state.transactions.head().meta.census_fold().moment_time(), moment);
        let series = state.transactions.head().meta.instant_series();
        let mut rows = series.series()[&key].blocks()[0].versioned_samples(|_| Ok(()))?;
        assert_eq!(rows.len(), 1);
        let (origin, mut row) = rows.pop().unwrap();
        series.materialize(origin, &mut row, |_| Ok(())).await?;
        assert_eq!(row, kept);
        Ok(())
    }

    #[tokio::test]
    async fn a_fork_child_begins_at_log_position_one_with_versions_above_its_parents() {
        use rtdb_fold_contract::durable_roots::ForkCut;
        use rtdb_fold_persisted::{
            catalog::roots,
            durable_roots::{ColdImage, ColdRoot, ForkRoot, RootBasis, RootCut, RootRef, publication, put_birth_root},
        };
        use rtdb_history::lineage::{ForkOrigin, ForkedBirth};
        use rtdb_storage_encoding::coord::{Cut, Lsn as RootLsn, TimedCut};

        let parent = Uuid::from_u128(10);
        let child = Uuid::from_u128(11);
        let catalogs = crate::follower::tests::test_catalogs();
        let parent_head = roots::empty(parent, &catalogs);
        let root_lsn = RootLsn(7);
        let parent_version = Version(47);
        let system_time = Timestamp(100);
        let meta = parent_head.meta.advance(TimedCut { basis: Cut::new(parent.into_bytes(), parent_version.0), system_time }).unwrap();
        let image = parent_head.catalog().with_head_image_with(&meta, &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap();
        let (root, sealed) = roots::write_root(&image, parent_head.catalog(), root_lsn, &catalogs.store).await.unwrap();
        let window = meta.readable_window();
        let store = catalogs.store.as_ref();
        let parent_birth = ColdImage::empty(window, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        put_birth_root(store, parent, &parent_birth, None).await.unwrap();
        let through = Lsn(root_lsn.0);
        let last_masking = Lsn(0);
        let published = RootRef {
            history: Default::default(),
            root_publish: RootPublish {
                frontier: parent_version, through: root_lsn, root: root.digest, chain: [2; 32],
                fold: sealed.fold_digest(root_lsn).unwrap(), t_through: system_time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            },
            through, last_masking, depth: 0, owed: Vec::new(),
        };
        let parent_root = ColdRoot::Root(published.clone()).encode().unwrap();
        let installed = rtdb_log::test_support::trimmed_root(parent, through, rtdb_log::root_digest(&parent_root)).await;
        publication::put_unstaged_root(store, parent, 1, &published).await.unwrap();
        rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
            .wake_checkpoint(parent, WriterEpoch(1), (root_lsn.0, root.digest), &installed).await.unwrap().unwrap();
        let cold = ColdRoot::Fork(ForkRoot {
            parent, at: root_lsn.0, frontier: parent_version, root: root.digest, cut: ForkCut::Head,
            depth: 1, window, birth_time: Timestamp(200), terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
            shared: None,
            owed: Vec::new(), witnessed_floor: None,
        });
        let birth = ColdImage::of(&cold, RootBasis::Fork { parent: RootCut::installed(&installed) }).unwrap();
        put_birth_root(store, child, &birth, None).await.unwrap();
        let mut state = Committed::from_cold(child, &catalogs, window, &birth.opened().unwrap()).await.unwrap();
        assert_eq!((state.head, state.last_masking()), (Lsn(0), Lsn(0)), "the child's own log holds nothing");
        let lsn = Lsn(1);
        assert_eq!(state.stream.version(lsn).unwrap(), Version(48));
        for inherited in [0, 7, 47] {
            assert_eq!(state.floor_lsn(Version(inherited)).unwrap(), Lsn(0), "no record of the child lies under a floor it inherits");
        }
        assert_eq!(state.floor_lsn(Version(48)).unwrap(), lsn);
        let coordinates = state.stream;
        let sections = state.transactions.head().meta.inherited_birth_admission().unwrap().as_ref()
            .map(rtdb_history::Entry::single).transpose().unwrap().unwrap_or_default();
        let entries = |parent: Uuid, version: Version| {
            let from = Cut::new(parent.into_bytes(), version.0);
            let genesis = ForkedBirth::new(child.into(), ForkOrigin::Branch { from },
                rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(
                    rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]),
                )).unwrap();
            Entry { epoch: WriterEpoch(2), witnessed: Vec::new(), fork: Some(genesis), coordinates, record: Record::Beacon, sections: sections.clone() }
        };

        let mut shifted = entries(parent, parent_version);
        shifted.coordinates = FrameCoordinates::aligned(41);
        assert_eq!(state.apply(lsn, shifted, 0).await.unwrap_err().code, rtdb_frame_evidence::errors::STREAM_MISALIGNED);
        assert_eq!(state.apply(lsn, entries(parent, Version(7)), 0).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!(state.apply(lsn, entries(Uuid::from_u128(99), parent_version), 0).await.unwrap_err().code,
            rtdb_tx_contract::errors::MULTI_REPLAY);
        let mut missing = entries(parent, parent_version);
        missing.fork = None;
        assert_eq!(state.apply(lsn, missing, 0).await.unwrap_err().code, rtdb_tx_contract::errors::MULTI_REPLAY);
        for elsewhere in [Lsn(2), Lsn(8)] {
            assert!(state.apply(elsewhere, entries(parent, parent_version), 0).await.is_err(), "the parent's position places nothing");
        }
        assert_eq!(state.head, Lsn(0));
        state.apply(lsn, entries(parent, parent_version), 0).await.unwrap();
        assert_eq!(state.head, lsn);
        assert_eq!(state.forked, Some(Cut::new(parent.into_bytes(), parent_version.0)));
    }

    #[tokio::test]
    async fn scoped_restore_replay_checks_root_adjacency_on_the_offset_log() {
        use rtdb_history::lineage::{Restored, restore::{RestoreCutProof, RestoreScopeChange}};
        use rtdb_storage_encoding::coord::{Cut, TimedCut};

        let database = Uuid::from_u128(42);
        let catalogs = crate::follower::tests::test_catalogs();
        let head = rtdb_fold_persisted::catalog::roots::empty(database, &catalogs);
        let meta = head.meta.advance(TimedCut {
            basis: Cut::new(*database.as_bytes(), 47), system_time: Timestamp(100),
        }).unwrap();
        let head = head.with_meta(Arc::new(meta));
        let marker_lsn = Lsn(8);
        let marker_version = Version(48);
        let coordinates = FrameCoordinates::aligned_at(marker_lsn, marker_version).unwrap();
        let mut state = Committed::over(head, &catalogs, std::time::Duration::from_secs(60), marker_lsn, None).await.unwrap();
        let marker = |root_lsn| Entry {
            epoch: WriterEpoch(2), witnessed: Vec::new(), fork: None, coordinates, record: Record::Beacon,
            sections: rtdb_history::Entry::single(&Restored {
                cap: i64::MIN, marker_commit_micros: 101, position: Version(0), at: root_lsn, root: [0; 32], previous_marker: None,
                scope_change: Some(RestoreScopeChange {
                    database: *database.as_bytes(), retry_digest: [0; 32], predecessor_epoch: 1, successor_epoch: 2,
                    pool: "pool".into(), cell: "cell".into(), cut_time_micros: None, proof: Some(RestoreCutProof::Genesis), 
                }),
            }).unwrap(),
        };

        let refused = state.apply(marker_lsn, marker(rtdb_storage_encoding::coord::Lsn(47)), 0).await.err().unwrap();
        assert_eq!(refused.code, rtdb_tx_contract::errors::MULTI_REPLAY);
        assert_eq!((state.head, state.last_masking()), (Lsn(7), Lsn(7)), "nothing shows which record below the opening masks");
        let accepted = marker(rtdb_storage_encoding::coord::Lsn(7));
        state.prepared_census = Some(PreparedCensus {
            predecessor: state.head, version: marker_version, sections: accepted.sections.clone(),
            fold: CensusTransition::Census(state.transactions.head().meta.census_fold().clone()),
        });
        state.apply(marker_lsn, accepted, 0).await.unwrap();
        assert_eq!((state.head, state.last_masking()), (marker_lsn, marker_lsn), "a restore masks");
        assert_eq!(state.transactions.head().meta.last_restore_marker(), Some(marker_version));
    }
}
