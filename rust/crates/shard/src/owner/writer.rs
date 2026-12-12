//! A shard writer (SHARD-v1 §3): one serial writer for a set of places, with its own live index and its own `U`
//! admission budget. It runs today's pipeline (admit → grant → prefetch → resolve → frame) at the exact `(v, t)` home
//! grants, and submits its frames to home, which appends them (stage 1, V9). It never holds the Logkeeper writer.
//!
//! The writer runs one batch at a time to its acknowledgement, so a refused batch withdraws only its own decisions. A
//! [`SHARD_STALE`](crate::SHARD_STALE) refusal re-admits the batch after catching up on what home forwards, unless the
//! catch-up shows this writer's epoch fenced, in which case the refusal is final. A submission whose outcome the writer
//! did not learn may have landed: the writer resolves it at once, as today's writer recovers after an `Unknown`. Home
//! fences the writer's epoch and reads its stream's end ([`OwnerPort::reopen`]), the writer applies what landed and
//! answers it, and a timed original that landed without its terminal is decided with no witness, the witness having
//! been lost with the answer. A port that cannot reopen leaves the outcome unknown: the writer catches up on what home
//! holds of its stream before it decides its next batch, and home keeps the submission's versions outstanding until
//! that batch's frame lands above them (V5).
//!
//! In stage 1 a shard other than home runs only row work (puts, deletes and erases of rows) for places it owns. Work for
//! another place, and every other operation, which home owns, is refused [`SHARD_MOVED`](crate::SHARD_MOVED).
//!
//! Each kind of write runs through the same batch ([`ShardRequest`]): an ordinary transaction or a granted serving
//! write whose grant is checked at its admission.
//!
//! A timed write is one record at one version `v`, judged at ordering against its deadline, and ends its batch. An
//! expired timed write is one receipted refusal at `v`; an expired timed global refuses and ships nothing. Home's own
//! timed write may write a global record: home owns every global record, so it is a home transaction like any other.
//! Its grant keeps the V6 gate shut through `v`, and home ships it to the other shards once it commits. There is no
//! second terminal record, and no `Settle`/`Refuse` pair for a timed write.
//!
//! The writer opens its batch's claims before the grant and verifies each against the places it owns at the head it
//! decides at. With peers it reads a claim's footprint on every shard at the version below its decision's; without, a
//! claim that reaches another shard's places is refused [`SHARD_CROSS_SHARD`](crate::SHARD_CROSS_SHARD). A request
//! whose rows lie on several shards is a cross-shard transaction (`writer/cross.rs`, SHARD-v1 §6) where the writer
//! has peers.
//!
//! The writer does not take a request's anchor as proof of where its rows lie: a request one of whose rows lies at a
//! place another shard owns is refused [`SHARD_MISROUTED`](crate::SHARD_MISROUTED), definitely, at its admission and
//! again at its decision.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};

use rtdb_value::schema::Schema;
use rtdb_fold_persisted::{
    catalog::{Admission, UnpublishedBudget}, head::HeadState, history::PlacedRange, persisted::ReadSet,
};
use rtdb_keys::claims::{Claim, ClaimVerifier};
use rtdb_value::coord::WriterEpoch;
use rtdb_tx::transact::{
    Cell, Decision, Receipt, RowEffect, GuardedWrite, TransactState, TransactionRecord,
};
use rtdb_writer::speculation::SpeculativeHead;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{cell::Cell as RowCell, error::{Anomaly, Result}, id::{EntityId, TableRef}, coord::Version, timestamp::Timestamp};

use rtdb_writer::writer::FEATURES;
use crate::claims::{ClaimOpener, SHARD_CROSS_SHARD, placed};
#[path = "../multi/writer/adoption.rs"]
mod adoption;
mod carries;
mod cross;
pub(crate) use cross::binding_incomplete;
#[cfg(test)]
pub(in crate) use cross::{owners_owed, require_every_owner, require_peers_for, split_keys};
mod entry;
mod fence;
mod tenure;
#[path = "../multi/writer/fold_set.rs"]
mod fold_set;
#[cfg(test)]
pub(in crate) use fold_set::AppendFolds;
pub use row_expiry::{row_cell, row_cell_by};
#[path = "../multi/writer/resolve.rs"]
mod resolve;
mod routers;
mod row_expiry;
#[path = "../multi/writer/hold.rs"]
mod hold;
#[path = "../multi/writer/scope_jobs.rs"]
mod scope_jobs;
#[path = "../multi/writer/scoped.rs"]
mod scoped;
pub(crate) use scoped::{ParkedWrite, RENEW_EVERY, WriteOutcome};
mod system;
mod turns;

pub use adoption::SHARD_TAIL_BELOW_HEAD;
pub(crate) use adoption::MergeRoot;
pub use cross::assemble_unique_claims;
use crate::owner::reads::peers::{PeerReads, peer_context};
#[cfg(test)]
pub(crate) use cross::select_indexed_guard;
pub use scope_jobs::{CompactionDebt, FreezeDebt, FREEZE_CLEAR_AFTER, JobsReport, PurgeReceipts, ScopeDues, ScopeJobs, read_compaction_debt, read_freeze_debt};
pub(crate) use scope_jobs::listed_compaction_debt;
#[cfg(test)]
pub(crate) use scope_jobs::compaction_debt;
#[cfg(test)]
pub(in crate) use cross::OwnerPartials;
pub use entry::ShardRequest;
pub(crate) use system::quota_restatement_timer;
use entry::{Kind, Ready};

use super::family::FamilyClosure;
use crate::owner::reads::fresh::{ShardProgress, ShardReader};
use rtdb_fold_core::erasure::LineageErasures;
use crate::{
    AppendTerms, Ask, FrameBatch, GlobalRecord, GrantAsk, Granted, ShardFrame, ShardGrant, ShardPort, is_definite, is_stale,
    home_only_anchor_elsewhere, misrouted, moved, stale,
};

/// The most transactions one batch decides: the pipeline's speculative suffix.
pub(crate) const BATCH: usize = 64;

/// How many times a batch is re-admitted after a [`SHARD_STALE`](crate::SHARD_STALE) refusal before the refusal is
/// final.
const READMISSIONS: usize = 8;

/// What a shard writer is built from.
pub struct ShardWriterParts {
    pub shard: ShardId,
    /// The shard's epoch, or home's writer epoch for home.
    pub epoch: u64,
    pub home_epoch: WriterEpoch,
    /// The shard's state at its head: its live index over its catalog, and its fold metadata.
    pub durable: TransactState,
    /// The shard's own `U`.
    pub unpublished: Arc<UnpublishedBudget>,
    pub buffers: Arc<BufferPool>,
    pub port: Arc<dyn ShardPort>,
    /// Opens the claims of each batch; every synchronous [`ClaimVerifier`] is one.
    pub claims: Arc<dyn ClaimOpener>,
    /// The shard's ordering clock, the floor of every grant it asks.
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// The highest global record the durable state has applied.
    pub globals_through: Version,
    /// Where the writer reads its database's lineage erasures: the fork family's closure (SHARD-v2 §12 as built).
    pub family: Arc<FamilyClosure>,
}

pub struct ShardWriter {
    shard: ShardId,
    epoch: u64,
    home_epoch: WriterEpoch,
    pipeline: SpeculativeHead,
    unpublished: Arc<UnpublishedBudget>,
    buffers: Arc<BufferPool>,
    port: Arc<dyn ShardPort>,
    claims: Arc<dyn ClaimOpener>,
    clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    globals_through: Version,
    /// The versions of the `Place` records whose tails this shard has adopted: an `Adopted` is keyed by its `Place`.
    adopted: BTreeSet<Version>,
    /// The merges whose `Adopted` this writer appended and has not composed yet, by their `Place`'s version, with the
    /// `Adopted`'s (SHARD-v2 R60 P1 §3): their readers wait until the composition folds.
    owed_compositions: BTreeMap<Version, Version>,
    /// Whether this shard applied a `Restored` whose escrow fold it has not run yet (SHARD-v2 R60 §3, R59): a restored database is a
    /// new incarnation, so the owner folds its headroom back, and home the blocks of absent owners, once the record is applied,
    /// whether a writer here applied it at the restore or a seat on another node applied it with its next grant.
    restored_fold_due: bool,
    /// Whether the base this shard started from, its giver's files taken over by reference, is listed by no root of its own
    /// yet: its next flush is due before its `Adopted` and, for a start that found the `Adopted`, at once.
    unrooted_base: bool,
    /// The census this shard held before it applied the tail of the `Place` keyed here: the merged census is that one and the
    /// giver's, since the giver's already counts its tail.
    census_before_merge: BTreeMap<Version, rtdb_fold_persisted::census::CensusFold>,
    /// The head and the grant requests in flight that this shard's fresh reads wait on (SHARD-v1 §4).
    progress: Arc<ShardProgress>,
    /// The version and log position of the last frame of this shard's own stream it has applied or appended: where a
    /// root of its state resumes its replay (SHARD-v1 §8).
    last_frame: Option<(Version, logkeeper_contract::Lsn)>,
    /// Whether the last submission's outcome is unknown: it may have landed or not, so the writer takes what home holds
    /// of its stream before it decides again. Home keeps its versions outstanding until this shard's next frame lands
    /// above them, or a fence (V5).
    uncertain: bool,
    /// The other shards' read sides, which a decision reads at the version below its own (SHARD-v1 §6.3 step 3); `None`
    /// reads this shard's own places only, as at N = 1.
    peers: Option<Arc<dyn PeerReads>>,
    /// The fork family's closure every decision reads under, re-read before each batch (SHARD-v2 §12 as built).
    family: Arc<FamilyClosure>,
    /// The lineage erasures the pipeline decides under now.
    erasures: Arc<LineageErasures>,
    /// This owner's automatic-expiry timer, armed from its own index's minimum (SHARD-v2 R69); read again at a new writer.
    row_expiry: row_expiry::OwnedExpiry,
    /// The automatic-expiry edits of what this owner folded rather than staged under its own append (a share, a replayed
    /// frame, a global drop), published before it decides above them (SHARD-v2 R69).
    folded_expiries: Vec<rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits>,
    /// The rows an erase this owner folded ended without a row effect naming them (a scoped erase's closure, an inherited
    /// family mask), published to its reaction custody with the folded expiries, before it decides above them (SHARD-v2 R73).
    erased_reactions: Vec<rtdb_writer::writer::row_deadlines::ErasedReactions>,
    /// The clock the sweep arms its timer on; `None` runs no sweep. No decision reads it.
    arming: Option<rtdb_writer::expiry::ArmingClock>,
    /// Locates a typed row's place name under its table: the one placer, [`declared_place`](rtdb_tx::typed::placer::declared_place),
    /// which a test replaces to put a place on another owner without hashing one.
    typed_places: rtdb_tx::typed::placer::TypedPlaces,
    /// Whether this owner's exact-cosine calibration pass has work to look for (SHARD-v2 ix-routers): set at a new seat, after an
    /// activation it ordered and after a place was adopted, cleared by a pass that found nothing to calibrate.
    calibration_due: bool,
    /// This writer instance's own name in the receipt keys of its system `Xact`s (SHARD-v2 R59), drawn at random once.
    system_nonce: [u8; 16],
    /// How many system `Xact`s this writer instance issued.
    system_sequence: u64,
    /// The staging ground the writer supplied for the operation the runtime runs now (SHARD-v2 R37, R57 §7): what a handoff
    /// carries or retires staged parts on, and a Stage or an Abandon allocates in. `None` outside such an operation.
    staging: Option<rtdb_writer::publication::StagingGround>,
    /// The anchor owners each request of the batch in flight attaches a unit at, by its index, where they are other shards
    /// (SHARD-v2 §5.1 K3): its single-shard decision was withdrawn and it runs again as an `Xact` with them.
    attaching: BTreeMap<usize, BTreeSet<ShardId>>,
    /// The requests of the batch in flight, by index, that the fold-set check at its append withdrew because each was decided
    /// over a request it refused (SHARD-v2 §5.1 K10): they are decided again ([`Self::rerun_cascaded`]).
    cascaded: BTreeSet<usize>,
    /// Where this writer arms the dues of the scoped-erase jobs it owes or orders (SHARD-v2 §5.1 R56). `None` arms none.
    scope_dues: Option<scope_jobs::ScopeDues>,
    scoped_runs: scoped::CoordinatorRuns,
    /// The reader a scoped coordinator captures a legal hold's descendants and undone intervals through (§2.10-H.2.1), injected
    /// at `Lane::spawn` beside `peers`. `None` captures nothing: a hold erase then waits, retryably (H.2.6).
    hold_capture: Option<Arc<dyn crate::HoldCapturePort>>,
    /// The consecutive turns whose hold capture could not complete (§2.10-H.2.6): the third raises `hold-capture-blocked`.
    hold_blocked: u32,
    /// The consecutive rounds a hold's inline copies exceeded `HOLD_INLINE_BYTES` (§2.10-H.15.7): the third raises
    /// `hold-capture-blocked` with cause `CaptureTooLarge`.
    hold_inline_rounds: std::sync::atomic::AtomicU32,
    /// The inline delta a hold's last round refused as too large, by its request (§2.10-H.15.7): its next turn pre-copies it before
    /// the allocation, so each round only shrinks the delta.
    hold_overflow: Option<([u8; 32], Vec<rtdb_typed::submit::FamilyHoldVersion>)>,
}

/// The answers of a batch: each request's planned reply, or the receipt its landed frame produced. A request committed
/// without its receipt fails alone: its timed write's single record failed, or its submission's outcome was lost
/// (`terminal_error`) and the reopen found it not appended.
fn replies_of(
    planned: Vec<Option<Planned>>, requests: &[Ready<'_>], mut receipts: Vec<Receipt>, terminal_error: Option<Anomaly>,
) -> Result<Vec<Result<Receipt>>> {
    planned.into_iter().zip(requests).map(|(planned, ready)| match planned {
        Some(Planned::Reply(reply)) => Ok(reply),
        Some(Planned::Frame { version, .. }) => Ok(receipts.iter()
            .position(|receipt| receipt.basis.position() == version.0 && receipt.key == ready.transact.key)
            .map(|found| receipts.swap_remove(found))
            .ok_or_else(|| terminal_error.clone()
                .unwrap_or_else(|| Anomaly::from_code(rtdb_writer::errors::MISSING_RECEIPT, "The committed transaction did not produce a receipt")))),
        None => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Every request of a batch is planned")),
    }).collect()
}

/// One request of a batch, admitted and granted.
struct Admitted {
    index: usize,
    admission: Admission,
    floor: Timestamp,
}

/// What one attempt at a batch decided for one request.
enum Planned {
    Reply(Result<Receipt>),
    Frame { version: Version, _admission: Admission },
}

impl ShardWriter {
    pub fn new(parts: ShardWriterParts) -> Result<Self> {
        let ShardWriterParts { shard, epoch, home_epoch, durable, unpublished, buffers, port, claims, clock, globals_through, family } = parts;
        let applied = durable.cut().basis.version();
        let progress = ShardProgress::new(applied, epoch);
        for (place, receiver, _) in durable.head().meta.shard_placement().flushed_places() {
            if receiver == shard && !durable.head().catalog().merge_composed(place) {
                progress.flushed_handoff_pending(place);
            }
        }
        progress.publish(durable.head(), applied);
        let mut pipeline = SpeculativeHead::new(durable, BATCH)?;
        let erasures = family.current();
        pipeline.set_lineage_erasures(Arc::clone(&erasures));
        Ok(Self {
            shard, epoch, home_epoch,
            pipeline,
            unpublished, buffers, port, claims, clock, globals_through, adopted: BTreeSet::new(), owed_compositions: BTreeMap::new(), restored_fold_due: false, unrooted_base: false, census_before_merge: BTreeMap::new(), progress, last_frame: None,
            uncertain: false,
            peers: None,
            family, erasures,
            row_expiry: Default::default(), folded_expiries: Vec::new(), erased_reactions: Vec::new(), arming: None, typed_places: rtdb_tx::typed::placer::declared_place, calibration_due: true,
            system_nonce: *uuid::Uuid::new_v4().as_bytes(), system_sequence: 0, staging: None, attaching: BTreeMap::new(),
            cascaded: BTreeSet::new(),
            scope_dues: None,
            scoped_runs: Default::default(),
            hold_capture: None,
            hold_blocked: 0,
            hold_inline_rounds: std::sync::atomic::AtomicU32::new(0),
            hold_overflow: None,
        })
    }

    /// A shard writer, caught up on what home forwards it before its first batch.
    pub async fn open(parts: ShardWriterParts) -> Result<Self> {
        let mut writer = Self::new(parts)?;
        writer.catch_up().await?;
        Ok(writer)
    }

    pub fn shard(&self) -> ShardId { self.shard }

    pub fn epoch(&self) -> u64 { self.epoch }

    /// Sends this writer's calls on home through `port` from now on: the runtime's `U` account, in front of home's own
    /// writer as of every other (SHARD-v2 §2). Called before the writer runs or hands out a reader.
    pub(crate) fn submit_through(&mut self, port: Arc<dyn ShardPort>) { self.port = port; }

    /// Serves one lease operation at this owner's writer, between folds of its retained floor.
    pub async fn owner_lease(
        &self, placement_epoch: u64, action: crate::OwnerLeaseAction,
    ) -> Result<crate::OwnerLeaseAnswer> {
        if placement_epoch != self.epoch || self.fenced() {
            return Err(Anomaly::from_code(rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ShardMoved).code(),
                "The running writer no longer holds the lease request's placement epoch"));
        }
        let installed = self.port.confirm_lease_epoch().await?;
        let epoch = crate::OwnerLeaseEpoch { placement: self.epoch, installed };
        let raised = self.head().meta.raised_floor().map_or(Version(0), |floor| Version(floor.position));
        self.reader().owner_lease(epoch, raised, action).await
    }

    /// This shard's read side, for fresh reads while the writer runs (SHARD-v1 §4).
    pub fn reader(&self) -> ShardReader {
        ShardReader::new(self.shard, self.home_epoch, Arc::clone(&self.port), Arc::clone(&self.progress))
    }

    /// Folds the keeper witnesses home's log carries into this writer's fold metadata, as a replay of home's log folds
    /// them frame by frame (SHARD-v1 §0): only home's writer does; a writer of another shard folds none, nor does its
    /// replay. The lower bound never falls.
    pub(crate) fn fold_witnessed(&mut self) -> Result<()> {
        if self.shard != ShardId::HOME {
            return Ok(());
        }
        let Some(lo) = self.port.carried_witness() else { return Ok(()) };
        if self.pipeline.meta().witnessed_lo().is_some_and(|folded| folded >= lo) {
            return Ok(());
        }
        self.pipeline.fold_control(|meta| Ok(meta.witnessed(lo)))
    }

    /// The shard's acknowledged head.
    pub fn head(&self) -> &HeadState { self.pipeline.durable().head() }

    /// The prefix ranges this shard owns, by the placement map it has applied; home also owns `Home` and every prefix
    /// no other shard's range covers.
    pub fn places(&self) -> Vec<PlacedRange> { self.head().meta.shard_placement().ranges_of(self.shard) }

    /// The stored events of the row `id` of `table` at this shard's head, read at its placed iid (SHARD-v1 §7): the
    /// place its table's class gives `locality`, its locality value, then `Iid::placed`; a table placed by `_id` places
    /// by `id`, and a home table's row is read at its home iid. Refused `Moved` where another shard owns the row's place,
    /// and [`PLACEMENT_LOCALITY`](rtdb_value::id::PLACEMENT_LOCALITY) where a table placed by a column is read without
    /// its locality value. The prefetch charges `memory`.
    pub async fn read_point(
        &self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<rtdb_format::event::StoredEvent>> {
        let head = self.head();
        let rows = rtdb_value::id::RowIids::new(head.snapshot().lineage_keys().table(table), head.snapshot().placement(table).clone());
        let iid = rows.of(id, locality).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
            "A point read of a table placed by a column names the row's locality value"))?;
        // Row-scoped (SHARD-v2 R57 §3): the row's one owner is the owner of its cell.
        let cell = if rows.class().is_home() { RowCell::Home } else { RowCell::At(iid.cell()) };
        let placement = head.meta.shard_placement();
        let owner = placement.owner(cell);
        if owner.shard != self.shard {
            return Err(moved(Version(placement.version()), owner.shard));
        }
        let mut admission = Admission::read(memory)?;
        let point = BTreeSet::from([rtdb_fold_persisted::persisted::ReadKey::Point { table: table.clone(), iid }]);
        let reads = rtdb_fold_persisted::persisted::prefetch(head, &self.buffers, &point, head.cut(), &mut admission).await?;
        Ok(reads.point(table, iid)?.to_vec())
    }

    /// The version and log position of the last frame of this shard's own stream it has applied or appended.
    pub fn last_frame(&self) -> Option<(Version, logkeeper_contract::Lsn)> { self.last_frame }

    /// Records that the frame at `version` of this shard's own stream lies at `lsn`: the stream's last frame, which
    /// a root of this shard's state resumes its replay from.
    pub(crate) fn note_frame(&mut self, version: Version, lsn: logkeeper_contract::Lsn) {
        if self.last_frame.is_none_or(|(last, _)| version > last) {
            self.last_frame = Some((version, lsn));
        }
    }

    /// Restores the listed root's adoption frontier and, if the root covers this incarnation, its local log position.
    pub(crate) fn note_listed_root(&mut self, root: &rtdb_fold_persisted::catalog::ShardRoot, own_since: Version) -> bool {
        self.note_rooted(root.frontier);
        let covers_own_log = root.frontier > own_since;
        if covers_own_log {
            self.note_frame(root.frontier, logkeeper_contract::Lsn(root.through.0));
        }
        covers_own_log
    }

    /// Whether the placement map this shard applied names another epoch for it: its writer was fenced (V9).
    pub fn fenced(&self) -> bool {
        self.shard != ShardId::HOME && self.head().meta.shard_placement().epoch(self.shard) != Some(self.epoch)
    }

    /// Applies what home forwards: the global records it has not applied, and its own stream's committed frames above
    /// its head, which a writer that takes over a fenced epoch's places finds there. Withdraws every speculative
    /// decision.
    pub async fn catch_up(&mut self) -> Result<()> {
        self.pipeline.withdraw();
        let forwarded = self.port.forwarded(self.shard, self.stream_applied(), self.globals_through).await?;
        // Whatever the last submission's outcome, this writer now takes what home appended of it.
        self.uncertain = true;
        let mut globals = forwarded.globals.into_iter().peekable();
        for frame in forwarded.frames {
            while let Some(global) = globals.next_if(|global| global.version < frame.fold_version()) {
                self.apply_global(&global).await?;
            }
            if self.fold_flushed_adoption(&frame).await? {
                self.note_frame(frame.version, frame.lsn);
                continue;
            }
            if let Record::Shard(ShardRecord::Adopted { place, root, giver_cover, .. }) = &frame.record {
                self.fold_merge_cover(frame.version, giver_cover.as_ref())?;
                if root.is_some() && !self.composed(Version(*place)) {
                    self.adopted.insert(Version(*place));
                    self.owed_compositions.insert(Version(*place), frame.version);
                } else {
                    self.note_adopted(Version(*place));
                }
                // The cells it holds changed: its expiry timer reads its index's minimum again (SHARD-v2 R69).
                self.reopen_row_expiry();
            }
            let Some((at, record)) = stream_record(frame.version, &frame.record, &frame.sections, self.head(), self.shard)? else {
                self.fold_own_controls(frame.version, &frame.sections)?;
                self.note_frame(frame.version, frame.lsn);
                continue;
            };
            self.note_router_copy(&record);
            self.note_closure(at, &record).await?;
            // Folded, not staged under this owner's own append: its automatic-expiry delta is published below (SHARD-v2 R69).
            let applied = self.pipeline.durable_mut().apply_prefetched_staged(&self.buffers, at.0, record).await?;
            self.note_folded(&applied);
            self.arm_applied_scope_jobs(&applied).await;
            self.note_frame(frame.version, frame.lsn);
        }
        self.uncertain = false;
        let mut applied_globals = false;
        for global in globals {
            self.apply_global(&global).await?;
            applied_globals = true;
        }
        self.pipeline.withdraw();
        self.settle_live();
        self.publish_folded_expiries().await?;
        // SHARD-v2 A13: the next `forwarded` call names `globals_through`, which home takes as this shard's
        // acknowledgement that it folded every global through it (a history floor raise is answered only once every
        // shard did). The call is idempotent: home keeps the highest `globals_through` it was told.
        if applied_globals && self.shard != ShardId::HOME {
            self.port.forwarded(self.shard, self.stream_applied(), self.globals_through).await?;
        }
        Ok(())
    }

    /// Runs the transactions `requests` and answers each, in order ([`ShardWriter::run`]).
    pub async fn transact(&mut self, requests: &[GuardedWrite]) -> Vec<Result<Receipt>> {
        let requests: Vec<ShardRequest> = requests.iter().cloned().map(ShardRequest::Plain).collect();
        self.run(&requests).await
    }

    /// The owners of split places `ready`'s claims reach (SHARD-v2 R57 §5): none for a writer without peers, which refuses such a
    /// claim instead ([`SHARD_CROSS_SHARD`]), and none while no place is split.
    async fn claim_owners(&self, ready: &Ready<'_>) -> BTreeSet<ShardId> {
        if self.peers.is_none() || ready.transact.claims().next().is_none() {
            return BTreeSet::new();
        }
        let opened = self.claims.open(ready.transact.claims().cloned().collect()).await;
        crate::placement::footprint::split_owners(&*opened, ready.transact.claims(), self.head())
    }

    /// Runs `requests` and answers each, in order. The writer group-commits them as the main writer does
    /// (`GroupCommitQueuedWrites`): every request that reaches no other shard, an adapter submission included, joins
    /// the batch in arrival order, is decided at its granted version on the speculative head after those before it,
    /// and the batch is one grant and one append. A cross-shard transaction shares its append with the writes queued ahead
    /// of it (SHARD-v2 §4 X4, R56): they are granted with it, decided before it, and land in the same append as its `Xact`.
    pub async fn run(&mut self, requests: &[ShardRequest]) -> Vec<Result<Receipt>> {
        let mut queued = self.run_queued(requests).await.into_iter().collect::<std::collections::VecDeque<_>>();
        let mut replies = Vec::with_capacity(requests.len());
        while let Some(outcome) = queued.pop_front() {
            let next = replies.len();
            match outcome {
                WriteOutcome::Answered(answer) => replies.push(answer),
                WriteOutcome::Parked(ParkedWrite::Take) => {
                    let later = queued.iter().take_while(|outcome| matches!(outcome, WriteOutcome::Parked(ParkedWrite::Take))).count();
                    queued.drain(..later);
                    tokio::time::sleep(RENEW_EVERY).await;
                    let retried = self.run_queued(&requests[next..next + 1 + later]).await;
                    for outcome in retried.into_iter().rev() {
                        queued.push_front(outcome);
                    }
                }
                WriteOutcome::Parked(pending) => {
                    tokio::time::sleep(RENEW_EVERY).await;
                    queued.push_front(self.resume_scoped(&requests[next], pending).await);
                }
            }
        }
        replies
    }

    /// Runs a queue batch up to each erase's next safe yield point.
    pub(crate) async fn run_queued(&mut self, requests: &[ShardRequest]) -> Vec<WriteOutcome> {
        let mut replies = Vec::with_capacity(requests.len());
        let mut batch = Vec::new();
        for request in requests {
            let ready = self.ready(request);
            let claimed = self.claim_owners(&ready).await;
            // SHARD-v2 §5.1 K1 and R56: an erase by unit is the framed tail of a placed batch.
            if let Some(units) = self.scoped_erase_of(&ready) {
                let neighbours = std::mem::take(&mut batch);
                match units {
                    Ok(units) => {
                        let (prefix, erase) = self.transact_scoped_after(&ready, units, &neighbours).await;
                        replies.extend(prefix.into_iter().map(WriteOutcome::Answered));
                        replies.push(erase);
                    }
                    Err(error) => {
                        replies.extend(self.transact_batch(&neighbours).await.into_iter().map(WriteOutcome::Answered));
                        replies.push(WriteOutcome::Answered(Err(error)));
                    }
                }
                continue;
            }
            if self.head().meta.shard_placement().registers_units() && cross::has_bindings(&ready.transact) {
                let neighbours = std::mem::take(&mut batch);
                if !neighbours.is_empty() {
                    replies.extend(self.transact_batch(&neighbours).await.into_iter().map(WriteOutcome::Answered));
                }
                replies.push(WriteOutcome::Answered(self.transact_binding(&ready, &claimed).await));
                continue;
            }
            // SHARD-v2 R73: a reaction edit is an ordering barrier, as at N = 1: the writes queued before it run as their own
            // batch and it runs as its own, so a stale cursor guard its owner's append refuses refuses no other write.
            if reacts(&ready.transact) {
                let neighbours = std::mem::take(&mut batch);
                if !neighbours.is_empty() {
                    replies.extend(self.transact_batch(&neighbours).await.into_iter().map(WriteOutcome::Answered));
                }
                match self.cross_participants(&ready, &claimed) {
                    Some(participants) => replies.extend(self.transact_cross_after(&[], &ready, participants).await.into_iter().map(WriteOutcome::Answered)),
                    None => replies.extend(self.transact_batch(std::slice::from_ref(&ready)).await.into_iter().map(WriteOutcome::Answered)),
                }
                continue;
            }
            match self.cross_participants(&ready, &claimed) {
                // A write on several shards is a cross-shard transaction (SHARD-v1 §6). The writes before it decide at the
                // head it reads and share its append.
                Some(participants) => {
                    let neighbours = std::mem::take(&mut batch);
                    replies.extend(self.transact_cross_after(&neighbours, &ready, participants).await.into_iter().map(WriteOutcome::Answered));
                }
                None => batch.push(ready),
            }
            if batch.len() == BATCH {
                replies.extend(self.transact_batch(&std::mem::take(&mut batch)).await.into_iter().map(WriteOutcome::Answered));
            }
        }
        if !batch.is_empty() {
            replies.extend(self.transact_batch(&batch).await.into_iter().map(WriteOutcome::Answered));
        }
        // SHARD-v2 R40: an attempt answered with a receipt settled, and its reservation's turn ends.
        for (request, reply) in requests.iter().zip(&mut replies) {
            match reply {
                WriteOutcome::Answered(Err(error)) if crate::errors::is_take_deferred(error) => {
                    *reply = WriteOutcome::Parked(ParkedWrite::Take);
                }
                WriteOutcome::Answered(answer) => self.finish_turns(std::slice::from_ref(request), std::slice::from_ref(answer)).await,
                WriteOutcome::Parked(_) => {}
            }
        }
        replies
    }

    /// Runs `requests` as one batch ([`Self::transact_batch_once`]), then re-plans each whose spend of an escrowed bound moved a row
    /// another shard holds ([`Self::replan_bound_spends`], SHARD-v2 R59).
    async fn transact_batch(&mut self, requests: &[Ready<'_>]) -> Vec<Result<Receipt>> {
        self.attaching.clear();
        self.cascaded.clear();
        let mut replies = self.transact_batch_once(requests).await;
        self.rerun_cascaded(requests, &mut replies).await;
        self.replan_bound_spends(requests, &mut replies).await;
        self.replan_attaches(requests, &mut replies).await;
        replies
    }

    /// Runs again, as a cross-shard transaction with the owners of the anchors it attaches at, each of `requests` whose
    /// single-shard decision attached a unit whose anchor lies at another shard ([`crate::errors::ATTACH_ELSEWHERE`], SHARD-v2
    /// §5.1 K3): the registration at the anchor and the marker here are one `Xact`. Nothing of the first attempt was staged.
    pub(crate) async fn replan_attaches(&mut self, requests: &[Ready<'_>], replies: &mut [Result<Receipt>]) {
        let attaching = std::mem::take(&mut self.attaching);
        for (index, (ready, reply)) in requests.iter().zip(replies.iter_mut()).enumerate() {
            let Some(owners) = attaching.get(&index) else { continue };
            if matches!(reply, Err(error) if error.code == crate::errors::ATTACH_ELSEWHERE) {
                let participants = owners.iter().copied().chain([self.shard]).collect();
                *reply = self.transact_cross(ready, self.xact_parties(participants, BTreeSet::new())).await;
            }
        }
    }

    /// Decides again, as a batch of their own, each of `requests` the fold-set check at its append withdrew because it was decided
    /// over a request it refused (SHARD-v2 §5.1 K10), up to [`READMISSIONS`] rounds; one still withdrawn then keeps its retryable
    /// answer. Nothing of a withdrawn decision was appended, and its versions were released.
    pub(crate) async fn rerun_cascaded(&mut self, requests: &[Ready<'_>], replies: &mut [Result<Receipt>]) {
        let mut cascaded: Vec<usize> = std::mem::take(&mut self.cascaded).into_iter().filter(|index| *index < requests.len()).collect();
        let mut rounds = 0;
        while !cascaded.is_empty() && rounds < READMISSIONS {
            rounds += 1;
            let again: Vec<Ready<'_>> = cascaded.iter().map(|index| requests[*index].again()).collect();
            // The attaches the outer batch planned stay keyed by its own indices; the round's are re-keyed to them.
            let outer = std::mem::take(&mut self.attaching);
            let answered = self.transact_batch_once(&again).await;
            let round = std::mem::replace(&mut self.attaching, outer);
            self.attaching.extend(round.into_iter().filter_map(|(at, owners)| cascaded.get(at).map(|index| (*index, owners))));
            let next: Vec<usize> = std::mem::take(&mut self.cascaded).into_iter().filter_map(|at| cascaded.get(at).copied()).collect();
            for (at, reply) in answered.into_iter().enumerate() {
                if let Some(index) = cascaded.get(at) {
                    replies[*index] = reply;
                }
            }
            cascaded = next;
        }
        self.cascaded.clear();
    }

    /// Runs again, as a cross-shard transaction with `Home`, each of `requests` whose single-shard decision moved an escrowed bound's
    /// row another shard holds ([`rtdb_tx::errors::BOUND_ELSEWHERE`], SHARD-v2 R59): a borrow or a refill from the parent at `Home` is an
    /// `Xact` between the block's owner and the parent's, and a reclaim's misses name every other owner. Nothing of the first attempt
    /// was staged. A writer with no peers answers the refusal as it is.
    pub(crate) async fn replan_bound_spends(&mut self, requests: &[Ready<'_>], replies: &mut [Result<Receipt>]) {
        if self.peers.is_none() {
            return;
        }
        for (ready, reply) in requests.iter().zip(replies.iter_mut()) {
            if let Err(error) = reply && error.code == rtdb_tx::errors::BOUND_ELSEWHERE {
                let owner = error.context.get("shard").and_then(|owner| owner.as_u64())
                    .and_then(|owner| u32::try_from(owner).ok()).map_or(ShardId::HOME, ShardId);
                *reply = self.transact_cross(ready, self.xact_parties(BTreeSet::from([owner]), BTreeSet::new())).await;
            }
        }
    }

    async fn transact_batch_once(&mut self, requests: &[Ready<'_>]) -> Vec<Result<Receipt>> {
        if let Err(error) = self.hold_family().await {
            return requests.iter().map(|_| Err(error.clone())).collect();
        }
        let mut readmissions = 0;
        // The batch's spend of `U` is held in this owner's block before any of it is admitted (SHARD-v2 R59).
        if let Err(error) = self.hold_quota_for(requests.iter().map(|ready| &*ready.transact)).await {
            return requests.iter().map(|_| Err(error.clone())).collect();
        }
        loop {
            match self.attempt(requests).await {
                Ok(replies) => return replies,
                Err(error) => {
                    self.pipeline.withdraw();
                    if crate::errors::is_take_deferred(&error) {
                        return requests.iter().map(|_| Err(error.clone())).collect();
                    }
                    // Anything but a definite refusal leaves the outcome unknown.
                    self.uncertain |= !is_definite(&error);
                    // §2.10-H.19 U9: a batch its stream's gate refused appended nothing, and its log voided every version of its
                    // grant at once through the hole path (`hold_gate_releases`): it runs again under a fresh grant, never at the same
                    // versions.
                    let retry = (is_stale(&error) || crate::owner::port::is_hold_gate_refusal(&error)) && readmissions < READMISSIONS
                        && match self.catch_up().await {
                        Ok(()) => !self.fenced(),
                        Err(_) => false,
                    };
                    if !retry {
                        return requests.iter().map(|_| Err(error.clone())).collect();
                    }
                    readmissions += 1;
                    // A re-admitted batch decides under the committed mask read again (SHARD-v2 §5.1 K9): its grant may come
                    // from a home that does not know the mark its first fence was read under.
                    if let Err(error) = self.hold_committed().await {
                        return requests.iter().map(|_| Err(error.clone())).collect();
                    }
                }
            }
        }
    }

    pub(crate) fn hold_gate(&self) -> Option<Arc<rtdb_unit_store::crypt::lineage::hold_fence::HoldGate>> {
        self.port.hold_gate()
    }

    /// Holds the fork family's closure before a decision (SHARD-v2 §12 as built), as the unsharded writer does before
    /// each write decision: where the database's chain holds another ledger, every other ledger's masking mark is read
    /// afresh first, so a decision begun after the family root acknowledged an erase by unit holds its closure. Every
    /// decision of the batch, a cross-shard coordinator's included, then reads its pipeline's lineage erasures. Nothing
    /// was submitted, so a failure here leaves no outcome unknown.
    pub(crate) async fn hold_family(&mut self) -> Result<()> {
        self.hold_committed().await
    }

    /// The owner's write fence (SHARD-v2 R52, R53): every decision of the batch reads the committed family mask, read afresh
    /// at the family's publication boundary ([`FamilyClosure::fence`]), so a write decided after an erase by unit was
    /// acknowledged anywhere in the family carries no closed unit, whether or not this owner folded the erase and whether or
    /// not any member resolved it. Nothing was submitted, so a failure here leaves no outcome unknown.
    pub(crate) async fn hold_committed(&mut self) -> Result<()> {
        self.read_committed_masks().await
    }

    async fn read_committed_masks(&mut self) -> Result<()> {
        let ancestors = self.pipeline.durable().head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let erasures = self.family.fence(ancestors).await?.for_write();
        if !Arc::ptr_eq(&erasures, &self.erasures) {
            self.pipeline.set_lineage_erasures(Arc::clone(&erasures));
            self.erasures = erasures;
        }
        Ok(())
    }

    /// The visible versions of every row of `table` this shard's head holds, by the ordered key index from its first key:
    /// erased versions are not read, so a row an erase masked here is not found.
    #[cfg(test)]
    pub(crate) async fn visible_rows(
        &self, table: &TableRef, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<(Vec<u8>, Vec<rtdb_format::event::StoredEvent>)>> {
        let head = self.head();
        let mut admission = Admission::read(memory)?;
        let seek = rtdb_fold_persisted::persisted::ReadKey::Seek { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
        let reads = rtdb_fold_persisted::persisted::prefetch(head, &self.buffers, &BTreeSet::from([seek]), head.cut(), &mut admission).await?;
        Ok(reads.seek(table, &[], &[])?.to_vec())
    }

    /// The lineage erasures this writer's decisions read now.
    #[cfg(test)]
    pub(crate) fn held_erasures(&self) -> &Arc<LineageErasures> { &self.erasures }

    /// Reads its decisions under `family` from now on, as a writer built over it does.
    #[cfg(test)]
    pub(crate) fn with_family(&mut self, family: Arc<FamilyClosure>) {
        self.erasures = family.current();
        self.pipeline.set_lineage_erasures(Arc::clone(&self.erasures));
        self.family = family;
    }

    /// One attempt at a batch: admits each request, asks one grant for those admitted, applies the global records the
    /// grant ships, decides each at its grant, submits the frames and acknowledges them. A refusal of the grant or of
    /// the submission fails the whole attempt, and nothing it decided is kept.
    async fn attempt(&mut self, requests: &[Ready<'_>]) -> Result<Vec<Result<Receipt>>> {
        self.settle().await?;
        self.fold_witnessed()?;
        // What this owner folded is in its automatic-expiry index before it decides above it (SHARD-v2 R69).
        self.publish_folded_expiries().await?;
        // The family mask this attempt's decisions read: the fold set the append checks against (SHARD-v2 §5.1 K9).
        let decided_under = Arc::clone(&self.erasures);
        let mut planned: Vec<Option<Planned>> = requests.iter().map(|_| None).collect();
        let mut admitted = Vec::new();
        for (index, ready) in requests.iter().enumerate() {
            match self.admit_ready(ready).await {
                Ok((admission, floor)) => admitted.push(Admitted { index, admission, floor }),
                Err(error) => planned[index] = Some(Planned::Reply(Err(error))),
            }
        }
        // Settles when the attempt ends, after its frames are acknowledged or its versions released (O-M1).
        let _requested = (!admitted.is_empty()).then(|| self.progress.request());
        if admitted.is_empty() {
            return replies_of(planned, requests, Vec::new(), None);
        }
        // Opened before the grant, so no grant waits on the token keys.
        let claims: Vec<Claim> = admitted.iter().map(|admitted| &requests[admitted.index])
            .flat_map(|ready| ready.transact.claims().cloned()).collect();
        let opened = self.claims.open(claims).await;
        let asks = admitted.iter().map(|admitted| {
            let ready = &requests[admitted.index];
            Ask::of(&ready.transact, admitted.floor, self.shard == ShardId::HOME && may_gate(&ready.transact))
        }).collect();
        let ask = GrantAsk {
            adopt_place: None, vector_seen: 0,
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: self.stream_applied(), asks,
        };
        let granted = self.port.grant(ask).await?;
        self.finish_plain_grant(requests, admitted, granted, &*opened, planned, &decided_under).await
    }

    /// Decides and settles a plain grant, including the joined-only reply of a deferred scoped erase.
    async fn finish_plain_grant(
        &mut self, requests: &[Ready<'_>], admitted: Vec<Admitted>, granted: Granted, opened: &dyn ClaimVerifier,
        mut planned: Vec<Option<Planned>>, decided_under: &Arc<LineageErasures>,
    ) -> Result<Vec<Result<Receipt>>> {
        let mut receipts = Vec::new();
        // Why a request committed without its receipt, or resolved as not landed, has none: its timed write's single
        // record failed to commit, or its submission's outcome was lost and the reopen found it not appended.
        let mut terminal_error = None;
        let versions: Vec<Version> = granted.grants.iter().flat_map(|grant| std::iter::once(grant.version).chain(grant.terminal)).collect();
        let marked = granted.erased_through;
        let decided = self.decide_granted(requests, admitted, granted, opened, &mut planned).await;
        // SHARD-v2 §5.1 K9, K10: a decision that lands a unit closed between it and this append is refused, and the decisions
        // made over it are withdrawn and decided again.
        let decided = match decided {
            Ok((frames, released)) => match self.folds_at_append(decided_under, marked).await {
                Ok(None) => Ok((frames, released)),
                Ok(Some(folds)) => self.cascade(&folds, frames, released, &mut planned).map(|(frames, released, _)| (frames, released)),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        let (mut frames, released) = match decided {
            Ok(decided) => decided,
            Err(error) => {
                // Nothing was submitted: every granted version is a hole, and home's gate must not wait on it.
                let batch = FrameBatch { terms: Default::default(),
                    shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames: Vec::new(), released: versions,
                };
                drop(self.port.submit(batch).await);
                return Err(error);
            }
        };
        if self.port.hold_gate().is_some() {
            let mark = decided_under.applied_ledger_mark(self.head().cut().basis.database_id());
            for frame in &mut frames { frame.hold_mask = Some(mark.clone()); }
        }
        if !frames.is_empty() || !released.is_empty() {
            // The earliest automatic expiry the frames arm, which the timer arms at once their append is durable (R69).
            let armed = frames.iter().filter_map(|frame| frame.expiries.earliest_armed()).map(Timestamp).min();
            // Where this writer's stream stood before the submission: a reopen reads what landed above it.
            let before = self.stream_applied();
            let batch = FrameBatch {
                terms: AppendTerms { admit_before: None }, shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames,
                released,
            };
            let submitted = match self.port.submit(batch).await {
                Ok(submitted) => submitted,
                Err(error) if is_definite(&error) => return Err(error),
                Err(error) => match self.reopen_lost(before).await {
                    // Resolved: what landed is answered, and the rest was not appended and never will be.
                    Ok(landed) => {
                        receipts = landed;
                        terminal_error = Some(error);
                        None
                    }
                    Err(_) => return Err(error),
                },
            };
            if let Some(bound) = submitted {
                self.note_frame(bound.through, bound.lsn);
                receipts = self.pipeline.acknowledge(bound.through.0)?;
                self.settle_live();
                self.arm_appended(armed);
            }
        }
        replies_of(planned, requests, receipts, terminal_error)
    }

    /// Settles what the last batch left: a submission whose outcome is unknown. The writer takes what home holds of its
    /// stream, so home's completeness and a handoff waiting on this shard go on (V5): no frame of its own is appended
    /// for it, and home's Mark (SHARD-v2 §3) is how a follower learns it.
    pub async fn settle(&mut self) -> Result<()> {
        if self.uncertain {
            self.catch_up().await?;
        }
        Ok(())
    }

    /// Supplies the staging ground of the operation the runtime runs now, or takes it back with `None` (SHARD-v2 R37).
    pub(crate) fn supply_staging(&mut self, ground: Option<rtdb_writer::publication::StagingGround>) { self.staging = ground; }

    /// The staging ground of the operation the runtime runs now, refused where none was supplied.
    pub(crate) fn staging_ground(&self) -> Result<rtdb_writer::publication::StagingGround> {
        self.staging.clone().ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
            "No staging ground was supplied to this shard writer for the operation it runs"))
    }

    /// Installs `edit`, an edit of this shard's own staging root built over the root it holds, as a control entry of its stream
    /// folded at the version it landed at (SHARD-v2 R37): a Stage or an Abandon at an owner of the parts' cells. A root that
    /// is `edit`'s result already answers at once; one that moved since `edit` was built is refused, and the edit is rebuilt.
    ///
    /// A lease-bearing Stage or renewal passes its `lease_cutoff` (SHARD-v2 R37, R71): the owner's append is granted strictly before
    /// it, on the keepers' witnessed time at home's grant, never on this node's clock. A grant at or past it appends nothing the
    /// edit carries and the edit is refused [`rtdb_writer::errors::STAGE_LEASE_LAPSED`]: the lease lapsed before the owner ordered it.
    pub(crate) async fn commit_staging_edit(
        &mut self, edit: rtdb_fold_persisted::history::StagingRootEdit, lease_cutoff: Option<Timestamp>,
    ) -> Result<()> {
        let held = self.pipeline.durable().head().meta.staging_root().clone();
        if held == edit.next {
            return Ok(());
        }
        if held != edit.predecessor {
            return Err(Anomaly::from_code(rtdb_writer::errors::STAGING_ROOT_MOVED, "The shard's staged-publication directory moved"));
        }
        let section = rtdb_value::schema::Framed::encode(&edit)?.into_untyped();
        let (version, fit) = self.append_control_frame_before(
            Record::Beacon, rtdb_history::Entry::new(vec![section.clone()])?, false, lease_cutoff,
        ).await?;
        if fit != rtdb_tx::time_window::WindowFit::Inside {
            return Err(Anomaly::from_code(rtdb_writer::errors::STAGE_LEASE_LAPSED, "The stage owner's append no longer admits the lease"));
        }
        self.pipeline.fold_control(|meta| meta.fold_control(&section, version.0))?;
        Ok(())
    }

    /// Folds the control sections a frame of this shard's own stream at `version` carries, in their order: its staging-root edits
    /// (SHARD-v2 R37), as [`Self::commit_staging_edit`] folded them when they landed, and at an owner other than home its named floor
    /// (R76), as [`Self::take_named_floors`] did. A replay, a catch-up and a reopen fold the same root and the same floor.
    pub(crate) fn fold_own_controls(&mut self, version: Version, sections: &rtdb_history::Entry) -> Result<()> {
        for section in crate::multi::floors::named_floor::owner_control_sections(sections, self.shard) {
            self.pipeline.fold_control(|meta| meta.fold_control(section, version.0))?;
        }
        if self.shard == ShardId::HOME
            && let Some(section) = sections.section(<rtdb_fold_persisted::history::FencesEnrolled as Schema>::NAME)
        {
            self.pipeline.fold_control(|meta| meta.fold_control(section, version.0))?;
        }
        Ok(())
    }

    /// Keeps `floors`, the whole set of the database's live named history holds home's floor mail hands every owner (R76), as this
    /// owner's own durable floor: one control entry of its stream releases each named hold it keeps that the set does not name, and
    /// takes each one it lacks, at the position home recorded it, folded at the version it landed at. Its trim, compaction and
    /// collection read the floor from its head from then on, whatever home answers. Idempotent: a head that keeps the set already
    /// appends nothing, so a delivery repeated after a lost reply lands once. Home keeps its own floor in its own record and takes none.
    pub async fn take_named_floors(&mut self, floors: &crate::NamedFloors) -> Result<()> {
        if self.shard == ShardId::HOME {
            return Ok(());
        }
        let meta = &self.pipeline.durable().head().meta;
        let sections = crate::multi::floors::named_floor::floor_sections(meta, floors, meta.witnessed_lo())?;
        if sections.is_empty() {
            return Ok(());
        }
        let version = self.append_control_frame(Record::Beacon, rtdb_history::Entry::new(sections.clone())?, false).await?;
        for section in &sections {
            self.pipeline.fold_control(|meta| meta.fold_control(section, version.0))?;
        }
        Ok(())
    }

    /// The lowest cursor a named history hold this owner keeps in its own stream holds (R76): no trim of its own log drops a frame
    /// above it ([`crate::multi::sharded::clears_named_floor`]). `None` while it keeps none.
    pub fn named_floor(&self) -> Option<Version> { crate::multi::floors::named_floor::named_floor_of(&self.head().meta) }

    /// Logs the K11 completion of each of `passes`, purge passes of the erase at `erased_at` of `issuer` whose rewrite claims
    /// named `database`, the one this shard's stream lives in, among the placed owners that await a checkpoint (R60 RE5(a)):
    /// one `PurgeLogged` naming `units`, the units the erase closed, appended to this shard's stream as a control entry and
    /// folded into its head at the version it landed at, which becomes the head's purge frontier of each unit. Answers one
    /// mark per pass, at that version, for the owner's record among the erase's progress records; a durable root of this
    /// shard that records the frontier is what the erase job then witnesses. Nothing is appended for no pass or no unit.
    /// Logged again after a lost answer, it lands at a later version, which only raises the frontier.
    pub async fn log_purge_completions(
        &mut self, database: uuid::Uuid, issuer: uuid::Uuid, erased_at: Version, units: BTreeSet<[u8; 32]>, passes: &BTreeSet<[u8; 16]>,
    ) -> Result<Vec<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>> {
        if units.is_empty() || passes.is_empty() {
            return Ok(Vec::new());
        }
        let logged = rtdb_fold_persisted::history::PurgeLogged { issuer: rtdb_value::coord::DatabaseId(*issuer.as_bytes()), erase: erased_at, units };
        let section = rtdb_value::schema::Framed::encode(&logged)?.into_untyped();
        let version = self.append_control_frame(Record::Beacon, rtdb_history::Entry::new(vec![section.clone()])?, false).await?;
        self.pipeline.fold_control(|meta| meta.fold_control(&section, version.0))?;
        Ok(passes.iter().map(|pass| rtdb_fold_persisted::ledger::erase_ledger::PurgeMark {
            database: *database.as_bytes(), pass: *pass, at: version.0,
        }).collect())
    }

    /// Whether this shard logged a purge completion (R60 RE5(a)) that the root its catalog last wrote or installed does not
    /// cover: a seat with a flush of its own writes its root, so the erase job finds the purge frontier in a durable root.
    pub(crate) fn purge_root_owed(&self) -> bool {
        let head = self.head();
        head.meta.purge_frontiers().values().max().is_some_and(|logged| Version(*logged) > head.catalog().frontier())
    }

    /// Appends `sections`, a Pass B control entry such as `Punctured`, as one frame of this writer's stream at a fresh
    /// grant, after catching up where an outcome is unknown.
    pub async fn append_control_sections(&mut self, sections: rtdb_history::Entry) -> Result<()> {
        self.append_control_frame(Record::Beacon, sections, false).await.map(drop)
    }

    /// Publishes the sample of the shared place `place` (named `name` under `key`'s table) at the pinned cut `cut`, as this
    /// shard, the owner of its anchor cell there (SHARD-v2 R57 §3.1): the record of every owner's exact partial summed at the
    /// cut ([`crate::anchor_sample`]) is appended to this shard's stream as a control entry and folded into its head at the
    /// version it landed at, so a replay, a follower and a failover fold the same record to the same history. Returns that
    /// version.
    #[allow(clippy::too_many_arguments)]
    pub async fn publish_text_sample(
        &mut self, reader: &rtdb_fold_persisted::history::ShardPlacement, cut: &crate::owner::reads::pinned::PinnedCut,
        sample: rtdb_value::coord::TimedCut, key: &rtdb_index::section::SectionKey, name: &[u8], place: rtdb_value::id::Place,
    ) -> Result<Version> {
        let record = crate::owner::reads::text_sum::anchor_sample(reader, self.shard, cut, sample, &self.head().meta, key, name, place)?;
        self.publish_text_record(&record).await
    }

    /// The locator of this shard's typed places over its head: the place a logical place of a table lies at, as its handoffs
    /// and a birth's holder filter (SHARD-v2 R60 P1 §4, K-b) locate it.
    pub fn locator(&self) -> rtdb_tx::typed::placer::Locator { rtdb_tx::typed::placer::Locator::new(self.head(), self.typed_places) }

    /// The places this shard is the anchor of and holds a published history of (SHARD-v2 R57 §3.1): the places its sampling
    /// tick walks, with the [`Place`](rtdb_value::id::Place) each lies at. A place that came to one owner again keeps its history
    /// and its partial, and is sampled as before: its statistics advance by the sum, never by a recount. A history this shard
    /// holds of a place whose anchor cell it no longer owns is a copy ([`Self::release_handed_histories`] drops it) and is never
    /// sampled; a place held whole advances at each commit, as at N = 1, and holds no history.
    pub fn anchored_text_places(&self) -> Result<Vec<(rtdb_index::section::SectionKey, Vec<u8>, rtdb_value::id::Place)>> {
        let head = self.head();
        let placement = head.meta.shard_placement();
        let locator = rtdb_tx::typed::placer::Locator::new(head, self.typed_places);
        let mut anchored = Vec::new();
        for (key, name) in head.meta.text_history_places() {
            let place = locator.place(&key.table, &name);
            if placement.owner_at(place.anchor_cell(), placement.version())?.shard == self.shard {
                anchored.push((key, name, place));
            }
        }
        Ok(anchored)
    }

    /// The shared places this shard holds its own partial of, each with the [`Place`](rtdb_value::id::Place) it lies at and the shard
    /// that owns its anchor cell (SHARD-v2 R57 §3.1): what the anchors' tick discovers a place born split by, since that place
    /// holds no set and no history until its anchor's first sample, and the anchor itself may own none of its rows.
    pub fn shared_text_places(
        &self,
    ) -> Result<Vec<(rtdb_index::section::SectionKey, Vec<u8>, rtdb_value::id::Place, ShardId)>> {
        let head = self.head();
        let placement = head.meta.shard_placement();
        let locator = rtdb_tx::typed::placer::Locator::new(head, self.typed_places);
        let mut shared = Vec::new();
        for (key, name) in head.meta.text_partial_places() {
            let place = locator.place(&key.table, &name);
            let anchor = placement.owner_at(place.anchor_cell(), placement.version())?.shard;
            shared.push((key, name, place, anchor));
        }
        Ok(shared)
    }

    /// Appends the anchor's sample `record`, already built over a pinned complete cut ([`crate::anchor_sample`]), to this
    /// shard's stream as a control entry and folds it into the head at the version it landed at. Returns that version.
    pub async fn publish_text_record(&mut self, record: &rtdb_fold_persisted::history::TextSamplePublished) -> Result<Version> {
        let section = rtdb_value::schema::Framed::encode(record)?.into_untyped();
        let version = self.append_control_frame(Record::Beacon, rtdb_history::Entry::new(vec![section.clone()])?, false).await?;
        self.pipeline.fold_control(|meta| meta.fold_control(&section, version.0))?;
        Ok(version)
    }

    /// Appends `sections`, a global record of the visible class on home's own stream, which gates every other shard's
    /// grants until it commits (SHARD-v2 §5): a history floor raise (A13). A `HistoryFloorRaised` among them folds into
    /// this writer's own head at the version it landed at, as every other shard folds it from home's globals. Returns
    /// that version.
    pub async fn append_global_sections(&mut self, sections: rtdb_history::Entry) -> Result<Version> {
        let appended = sections.clone();
        let version = self.append_control_frame(Record::Beacon, sections, true).await?;
        for section in appended.sections() {
            if section.family() == <rtdb_fold_persisted::sections::HistoryFloorRaised as Schema>::NAME
                || section.family() == <rtdb_fold_persisted::history::CarriesFolded as Schema>::NAME
            {
                self.pipeline.fold_control(|meta| meta.fold_control(section, version.0))?;
            }
        }
        self.globals_through = self.globals_through.max(version);
        self.settle_live();
        Ok(version)
    }

    /// Appends `sections`, a lineage record of home's own (a `ForkPinned`, SHARD-v2 R60 S1), on this writer's stream as a control
    /// entry that gates no other shard's grants, and folds each section into the head at the version it landed at, as a replay of
    /// the log folds it. Returns that version.
    pub async fn append_home_sections(&mut self, sections: rtdb_history::Entry) -> Result<Version> {
        let folded = sections.clone();
        let version = self.append_control_frame(Record::Beacon, sections, false).await?;
        for section in folded.sections() {
            self.pipeline.fold_control(|meta| meta.fold_control(section, version.0))?;
        }
        Ok(version)
    }

    async fn append_control_frame(&mut self, record: Record, sections: rtdb_history::Entry, global: bool) -> Result<Version> {
        self.append_control_frame_before(record, sections, global, None).await.map(|(version, _)| version)
    }

    /// Appends one control frame at a fresh grant, asking home for an instant strictly before `strictly_before` where it is given (SHARD-v2
    /// R37, R71): the grant's time is the keepers' witnessed bound at home, never this node's clock, so a lease-bearing edit is
    /// judged on keeper time at its own append. A grant home places at or past `strictly_before` still holds its version, so the frame is
    /// appended empty, carrying nothing; the answer names how the grant sat against the bound, and the caller folds nothing for one
    /// that sat late.
    async fn append_control_frame_before(
        &mut self, record: Record, sections: rtdb_history::Entry, global: bool, strictly_before: Option<Timestamp>,
    ) -> Result<(Version, rtdb_tx::time_window::WindowFit)> {
        debug_assert!(sections.is_empty() || record == Record::Beacon, "a frame carries a record or sections, never both");
        if self.uncertain {
            self.catch_up().await?;
        }
        let floor = (self.clock)();
        let window = rtdb_tx::time_window::TimeWindow { not_before: None, before: strictly_before };
        let ask = GrantAsk {
            adopt_place: None,
            vector_seen: 0,
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: self.stream_applied(),
            asks: vec![Ask { floor, time: rtdb_tx::system_time::TimeReq::Observed(floor.0), window, global }],
        };
        let _requested = self.progress.request();
        let granted = self.port.grant(ask).await?;
        self.take_granted(&granted).await?;
        let grant = granted.grants.first().copied()
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask"))?;
        self.check_grant(&grant)?;
        let fit = grant.fit;
        let (record, sections) = if fit == rtdb_tx::time_window::WindowFit::Inside {
            (record, sections)
        } else {
            (Record::Beacon, rtdb_history::Entry::default())
        };
        let batch = FrameBatch { terms: Default::default(),
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame::record(grant.version, record).with_sections(sections)], released: Vec::new(),
        };
        let before = self.stream_applied();
        match self.port.submit(batch).await {
            Ok(Some(bound)) => {
                self.note_frame(bound.through, bound.lsn);
                // The frame folds nothing, but it is the stream's head now: a fresh read waits for the writer's
                // acknowledged head to reach it (SHARD-v1 §4), so the writer acknowledges it.
                self.settle_live();
                Ok((grant.version, fit))
            }
            Ok(None) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appended no control frame")),
            Err(error) if is_definite(&error) => Err(error),
            Err(error) => match self.reopen_lost(before).await {
                Ok(_) if self.last_frame.is_some_and(|(last, _)| last >= grant.version) => {
                    self.settle_live();
                    Ok((grant.version, fit))
                }
                Ok(_) => Err(error),
                Err(_) => {
                    self.uncertain = true;
                    Err(error)
                }
            },
        }
    }

    /// Folds what a grant ships before anything is decided at it (V6, SHARD-v1 §6.8): the frames home appended on this
    /// shard's stream on its behalf, a cross-shard `Slot` and its ending, interleaved by version with the global
    /// records, each of which applies before any later version. A share folds at its slot's version, below every
    /// decision this writer makes at the grant.
    async fn take_granted(&mut self, granted: &Granted) -> Result<()> {
        let mut globals = granted.globals.iter().peekable();
        let mut folded = false;
        for frame in &granted.stream {
            if frame.version <= self.stream_applied() {
                continue;
            }
            while let Some(global) = globals.next_if(|global| global.version < frame.fold_version()) {
                self.apply_global(global).await?;
            }
            if !folded {
                self.pipeline.withdraw();
                folded = true;
            }
            if self.fold_flushed_adoption(frame).await? {
                self.note_frame(frame.version, frame.lsn);
                continue;
            }
            if let Some((at, record)) = stream_record(frame.version, &frame.record, &frame.sections, self.head(), self.shard)? {
                self.note_router_copy(&record);
                self.note_closure(at, &record).await?;
                // A copy home appended on this owner's behalf carries no delta: it is published as it folds (SHARD-v2 R69).
                let applied = self.pipeline.durable_mut().apply_prefetched_staged(&self.buffers, at.0, record).await?;
                self.note_folded(&applied);
                self.arm_applied_scope_jobs(&applied).await;
            } else {
                self.fold_own_controls(frame.version, &frame.sections)?;
            }
            self.note_frame(frame.version, frame.lsn);
        }
        for global in globals {
            self.apply_global(global).await?;
        }
        if folded {
            self.settle_live();
        }
        // Before anything is decided at the grant, above what it folded (SHARD-v2 R69).
        self.publish_folded_expiries().await
    }

    /// The last version of this writer's own stream it has applied or noted, which home's stream head for this shard
    /// passes once home appended a frame on its behalf that it has not folded (SHARD-v1 §6.8).
    pub(crate) fn stream_through(&self) -> Version { self.stream_applied() }

    /// The last version of this writer's own stream it has applied or noted: an appended frame not yet applied leaves the cut
    /// below it, and the last frame noted covers it.
    fn stream_applied(&self) -> Version {
        let applied = Version(self.pipeline.durable().cut().basis.position());
        self.last_frame.map_or(applied, |(last, _)| last.max(applied))
    }

    /// Resolves a submission whose outcome this writer did not learn, as today's writer recovers after an `Unknown`
    /// (SHARD-v1 §3, §5, V5, V9): home fences this writer's epoch and reads its stream's frames above `before`
    /// ([`OwnerPort::reopen`]), so nothing of the submission lands later; the writer applies what landed, takes the
    /// fence's epoch, and catches up. Returns the receipts what landed releases. A failed reopen leaves the writer as
    /// the failure left it, its outcome unknown.
    async fn reopen_lost(&mut self, before: Version) -> Result<Vec<Receipt>> {
        self.pipeline.withdraw();
        let reopened = self.port.reopen(self.shard, self.epoch, self.home_epoch, before, Vec::new()).await?;
        self.hold_epoch(reopened.epoch);
        self.uncertain = true;
        let mut receipts = Vec::new();
        for frame in reopened.landed {
            if self.fold_flushed_adoption(&frame).await? {
                self.note_frame(frame.version, frame.lsn);
                continue;
            }
            if let Record::Shard(ShardRecord::Adopted { place, root, giver_cover, .. }) = &frame.record {
                self.fold_merge_cover(frame.version, giver_cover.as_ref())?;
                if root.is_some() && !self.composed(Version(*place)) {
                    self.adopted.insert(Version(*place));
                    self.owed_compositions.insert(Version(*place), frame.version);
                } else {
                    self.note_adopted(Version(*place));
                }
                // The cells it holds changed: its expiry timer reads its index's minimum again (SHARD-v2 R69).
                self.reopen_row_expiry();
            }
            if let Some((at, record)) = stream_record(frame.version, &frame.record, &frame.sections, self.head(), self.shard)? {
                // A coordinator's own `Xact` share among them was never staged under its append: its delta is published by
                // the catch-up below, and staging a landed frame's delta again changes nothing (SHARD-v2 R69).
                self.note_closure(at, &record).await?;
                let applied = self.pipeline.recover_staged(at.0, record)?;
                self.note_folded(&applied);
                self.arm_applied_scope_jobs(&applied).await;
                receipts.extend(applied.receipt);
            } else {
                self.fold_own_controls(frame.version, &frame.sections)?;
            }
            self.note_frame(frame.version, frame.lsn);
        }
        // The fence's `Place`, which names this writer's new epoch, and whatever else home forwards.
        self.catch_up().await?;
        self.settle_live();
        Ok(receipts)
    }

    /// Applies the grant's global records, then decides each admitted request at its grant (§3 step 3), and returns
    /// the frames to submit and the granted versions left unwritten.
    async fn decide_granted(
        &mut self, requests: &[Ready<'_>], admitted: Vec<Admitted>, granted: Granted, opened: &dyn ClaimVerifier,
        planned: &mut [Option<Planned>],
    ) -> Result<(Vec<ShardFrame>, Vec<Version>)> {
        if granted.grants.len() != admitted.len() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask"));
        }
        self.take_granted(&granted).await?;
        let buffers = Arc::clone(&self.buffers);
        // Checked at the head the batch decides at, after the globals the grant shipped moved any place. A writer with
        // peers reads a claim's footprint on every shard at the version below its decision's (SHARD-v1 §6.3 step 3), so
        // its claims may reach any place; one without reads its own places only.
        let restricted = placed(opened, requests.iter().flat_map(|ready| ready.transact.claims()), self.head(), self.shard);
        let claims: &dyn ClaimVerifier = if self.peers.is_some() { opened } else { &restricted };
        let mut frames = Vec::new();
        let mut released = Vec::new();
        for (Admitted { index, mut admission, floor }, grant) in admitted.into_iter().zip(granted.grants) {
            self.check_grant(&grant)?;
            let ready = &requests[index];
            let request: &GuardedWrite = &ready.transact;
            let floor = floor.max(grant.witnessed_lo);
            // A write with a `not_before` is judged on the keepers' witnessed lower bound, as today's writer judges it
            // (Pass E-window): the shard's own clock may be past `not_before` while the witnessed bound is not, and the
            // write is then not yet, with no receipt.
            let window_now = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };
            // The globals the grant shipped may have moved the place away.
            if let Err(error) = self.route(request) {
                released.push(grant.version);
                released.extend(grant.terminal);
                planned[index] = Some(Planned::Reply(Err(error)));
                continue;
            }
            if let Some((deadline, _)) = row_expiry::linked_due(request)
                && (grant.witnessed_lo < deadline || grant.time.ok().is_none_or(|time| time < deadline))
            {
                released.push(grant.version);
                released.extend(grant.terminal);
                planned[index] = Some(Planned::Reply(Err(rtdb_tx::decide::window_pending(std::time::Duration::from_micros(
                    rtdb_writer::expiry::CLOCK_RETRY_MICROS as u64,
                )))));
                continue;
            }
            // A claim this writer cannot read is refused before the decision, definitely, as every other cross-shard
            // refusal is (SHARD-v1 §13 A3): its versions are released and no receipt is written.
            if self.peers.is_none()
                && let Some(error) = request.claims().find_map(|claim| claims.verify(claim).err().filter(|error| error.code == crate::errors::SHARD_CROSS_SHARD))
            {
                released.push(grant.version);
                released.extend(grant.terminal);
                planned[index] = Some(Planned::Reply(Err(error)));
                continue;
            }
            let memory = Arc::clone(self.pipeline.durable().memory());
            let peers = peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, memory, BTreeSet::from([self.shard]));
            let request = match self.bind_tenure_fences(request, grant) {
                Ok(request) => request,
                Err(error) => {
                    released.push(grant.version);
                    released.extend(grant.terminal);
                    planned[index] = Some(Planned::Reply(Err(error)));
                    continue;
                }
            };
            let request = request.as_ref();
            // SHARD-v2 R40: a decision that carries a reservation turn keeps its candidate, which home's book orders it by.
            let ordered = request.turn().is_some();
            let mut candidate = None;
            let typed_places = self.typed_places;
            let decided = cross::resolve_across(&mut self.pipeline, &buffers, peers, self.shard, request, &mut admission, typed_places,
                |pipeline, reads: &ReadSet, request, answers| {
                    let base = if ordered { Some(pipeline.read_head(request)?) } else { None };
                    let kernel = rtdb_tx::request::Request::Write(Box::new(request.clone()));
                    let write = rtdb_tx::decide::WriteContext::new(FEATURES, claims, None)
                        .with_visibility(ready.visibility).with_typed_places(typed_places).with_single_shard(self.shard)
                        .with_counter_epoch(rtdb_value::coord::WriterEpoch(self.epoch));
                    let write = match answers {
                        Some(answers) => write.with_answer_replays(answers),
                        None => write,
                    };
                    let context = rtdb_tx::decide::DecisionContext::for_write(grant.frame(), window_now, write);
                    let decided = rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?)?;
                    if let (Some(base), Decision::Append { position, .. }) = (&base, &decided) {
                        candidate = Some(turns::candidate(pipeline, reads, base, Version(*position))?);
                    }
                    Ok(decided)
                }).await;
            // Ordered before anything of it is submitted: a deferred or lapsed attempt's decision is withdrawn, holding no effect.
            let decided = match (decided, candidate.as_ref()) {
                (Ok(Decision::Append { position, entry }), Some(candidate)) => match self.order_turn(request, candidate, window_now).await {
                    Ok(()) => Ok(Decision::Append { position, entry }),
                    Err(error) => {
                        self.pipeline.withdraw_from(position);
                        Err(error)
                    }
                },
                (decided, _) => decided,
            };
            // SHARD-v2 §5.1 K3: a decision that attaches a unit whose anchor another shard owns is withdrawn, staging nothing, and
            // runs again as an `Xact` with that shard ([`Self::replan_attaches`]). A writer with no peers keeps it: it owns every
            // cell it decides.
            let decided = match decided {
                Ok(Decision::Append { position, entry }) if self.peers.is_some() => {
                    let elsewhere = attaches_elsewhere(&entry, self.head(), self.shard)?;
                    if elsewhere.is_empty() {
                        Ok(Decision::Append { position, entry })
                    } else {
                        self.pipeline.withdraw_from(position);
                        self.attaching.insert(index, elsewhere);
                        Err(Anomaly::from_code(crate::errors::ATTACH_ELSEWHERE, "A write attaches a unit whose anchor another shard owns"))
                    }
                }
                decided => decided,
            };
            planned[index] = Some(match decided {
                Ok(Decision::Append { position, entry }) => {
                    if position != grant.version.0 {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision appends at the version it was granted"));
                    }
                    // The automatic-expiry delta this decision staged travels to the owner's own append (SHARD-v2 R69).
                    let expiries = self.staged_expiries(grant.version)?;
                    let changes_table_placement = self.shard == ShardId::HOME
                        && (self.pipeline.newest_staged().is_some_and(|(_, write)| write.renews_tables())
                            || matches!(TransactionRecord::from_entry(&entry)?,
                                Some(TransactionRecord::Tx(tx)) if !tx.declared_placements().is_empty()));
                    let mut frame = ShardFrame::sections(grant.version, entry).with_expiries(expiries);
                    if changes_table_placement {
                        let head = self.pipeline.read_head(request)?;
                        frame.placed_tables = Some(head.snapshot().table_catalog().placements_by_oid()
                            .into_iter().map(|(oid, _)| oid).collect());
                    }
                    frame.fence_read = request.fence_read_count();
                    frames.push(frame);
                    released.extend(grant.terminal);
                    Planned::Frame { version: grant.version, _admission: admission }
                }
                Ok(Decision::Answer(receipt)) => {
                    released.push(grant.version);
                    released.extend(grant.terminal);
                    Planned::Reply(Ok(receipt))
                }
                Ok(Decision::NotYet { retry_after }) => {
                    released.push(grant.version);
                    released.extend(grant.terminal);
                    Planned::Reply(Err(rtdb_tx::decide::window_pending(retry_after)))
                }
                Ok(Decision::NeedReads(_)) => {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision asked for reads after its read rounds ended"));
                }
                Err(error) => {
                    released.push(grant.version);
                    released.extend(grant.terminal);
                    Planned::Reply(Err(error))
                }
            });
        }
        Ok((frames, released))
    }

    /// Admission (§3 step 2): the request is this shard's to run, and its bytes fit the block of the database's `U` this shard holds
    /// (SHARD-v2 R59). `U` is one escrowed bound held in the escrow's rows: an unplaced database holds all of it, a placed one holds it
    /// as per-owner blocks, and an admission within the block is this shard's own spend, asking nobody. The batch moved its block first
    /// where it was short ([`ShardWriter::hold_quota`]). A system `Xact`, which moves the block itself, is admitted outside it.
    async fn admit(&self, request: &GuardedWrite) -> Result<Admission> {
        if request.validates_only() {
            return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "A shard writer runs no validation; it answers at a read"));
        }
        self.route(request)?;
        if system::is_system(request) {
            return self.unpublished.admit_system(request.admission_bytes()?);
        }
        let max_l0 = {
            let head = self.pipeline.durable().head();
            request.tables().iter().map(|table| head.catalog().l0_count(table)).max().unwrap_or(0)
        };
        self.admit_quota(request.admission_bytes()?, max_l0, erases(request)).await
    }

    /// Holds the room in this owner's block of `U` that `requests` need ([`ShardWriter::hold_quota`]): every one's admission bytes but
    /// a system `Xact`'s, which moves the block itself. A batch of system `Xact`s alone holds nothing.
    pub(crate) async fn hold_quota_for<'r>(&mut self, requests: impl IntoIterator<Item = &'r GuardedWrite>) -> Result<()> {
        let mut bytes = None::<u64>;
        for request in requests.into_iter().filter(|request| !system::is_system(request)) {
            bytes = Some(bytes.unwrap_or(0).saturating_add(request.admission_bytes()?));
        }
        match bytes {
            Some(bytes) => self.hold_quota(bytes).await,
            None => Ok(()),
        }
    }

    /// Admits `bytes` against this shard's block of `U`, asking nobody: the block is leased once the placement this writer holds names
    /// owners, and a batch moves it before its admissions where it is short ([`ShardWriter::hold_quota`]). Every admission of this
    /// writer but a system `Xact`'s goes through it.
    ///
    /// A write is refused `rtdb/erasure-behind` while this database's physical removal is throttled (SHARD-v2 §5.1 K11); an
    /// admission that `erasing` (an erase, a router change or a resolution, the maintenance of its removal) never is.
    pub(crate) async fn admit_quota(&self, bytes: u64, max_l0: u32, erasing: bool) -> Result<Admission> {
        self.lease_quota();
        if erasing { self.unpublished.admit_erasing(bytes, max_l0) } else { self.unpublished.admit(bytes, max_l0) }
    }

    /// Admission of one request ready to decide: [`ShardWriter::admit`] and a granted serving write's grant current.
    async fn admit_ready(&self, ready: &Ready<'_>) -> Result<(Admission, Timestamp)> {
        let admission = self.admit(&ready.transact).await?;
        let floor = (self.clock)();
        ready.kind.check_grant(floor)?;
        Ok((admission, floor))
    }

    /// Routes by the request's anchor place (§3 step 1): a place another shard owns is refused `Moved` with the
    /// placement map's version, and so is any operation but row work on a shard other than home. The anchor is not
    /// trusted for the rows: a row at a place another shard owns is refused [`SHARD_MISROUTED`](crate::SHARD_MISROUTED).
    fn route(&self, request: &GuardedWrite) -> Result<()> {
        if let Some((_, order)) = row_expiry::linked_due(request) {
            return self.route_escrow_due(order);
        }
        let placement = self.head().meta.shard_placement();
        if let Some(settlement) = request.owner_counter_settlement() {
            let owner = ShardId(settlement.serving_owner);
            return if owner == self.shard { Ok(()) } else { Err(moved(Version(placement.version()), owner)) };
        }
        // Home runs a home-only write, so a `Moved` to its anchor's owner would come straight back: refused definitely.
        // The anchor routes by its first cell, which names the coordinator only: rows decide the participants by their own cells.
        let anchor = request.anchor.anchor_cell();
        if self.shard == ShardId::HOME && home_only(request) && placement.owner(anchor).shard != ShardId::HOME {
            return Err(home_only_anchor_elsewhere(Version(placement.version()), placement.owner(anchor).shard));
        }
        let owner = placement.owner(anchor);
        if owner.shard != self.shard {
            return Err(moved(Version(placement.version()), owner.shard));
        }
        if self.shard != ShardId::HOME && home_only(request) {
            return Err(moved(Version(placement.version()), ShardId::HOME));
        }
        // A typed submission over placed tables is coordinated by the owner of its anchor, at the head this writer holds now
        // (SHARD-v2 §4): one whose places that owner does not all hold becomes a cross-shard transaction
        // ([`ShardWriter::cross_participants`]) before it reaches here. A stale anchor names the owner it moved to, and a
        // global record that writes another shard's place is refused (§5).
        if let Some((_, submit)) = request.adapter_submit() && submit.sweep_entries().is_none() {
            let reach = rtdb_tx::typed::spread::reach(self.head().snapshot(), submit);
            if !reach.is_home() {
                let anchor = reach.anchor(placement).ok_or_else(typed_global_mixed)?;
                let owner = placement.owner(anchor.anchor_cell()).shard;
                if owner != self.shard {
                    return Err(misrouted(Version(placement.version()), owner));
                }
                if self.peers.is_none() && reach.reaches_beyond(placement, self.shard) {
                    return Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
                        "A shard writer with no peers reads and writes its own places only"));
                }
            }
        }
        if let Some(cell) = misplaced_row(request, self.head(), self.shard) {
            return Err(misrouted(Version(placement.version()), placement.owner(cell).shard));
        }
        Ok(())
    }

    /// Takes `epoch`, the epoch a fence of this writer's own stream gave it, and hands it to every reader of this writer
    /// at once, so none reads under the fenced one (V9).
    fn hold_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
        self.progress.hold_epoch(epoch);
    }

    /// Registers the epoch of the home that took over (SHARD-v2 §7): from now on a grant of an older home epoch is
    /// refused by [`ShardWriter::check_grant`], so a deposed home that still grants cannot place a version below the
    /// new home's first acknowledged one on this shard. Frames this writer already holds granted are admitted by home
    /// under the frame-validity conditions of §7, never by this epoch.
    pub fn register_home(&mut self, home_epoch: WriterEpoch) {
        self.home_epoch = self.home_epoch.max(home_epoch);
    }

    /// A grant names this shard and its epochs (V9).
    fn check_grant(&self, grant: &ShardGrant) -> Result<()> {
        if (grant.shard, grant.epoch, grant.home_epoch) != (self.shard, self.epoch, self.home_epoch) {
            return Err(stale("A grant names another shard or epoch"));
        }
        Ok(())
    }

    /// Applies a global record before any later version (V6): its definitions and custody changes fold into the
    /// shard's metadata at the time home's record took, a `Place` into its placement map, and a `Restored` restores the
    /// shard's own rows and its global replica ([`ShardWriter::apply_restored`]). An erase-ledger record or another
    /// masking record is applied in stage 1 as the ordering point it is, and its effects on the shard's own rows are
    /// built with the erasure of shards.
    async fn apply_global(&mut self, global: &GlobalRecord) -> Result<()> {
        if global.version <= self.globals_through {
            return Ok(());
        }
        for section in global.sections.sections() {
            match section.family() {
                <rtdb_history::admission::SchemaAdmitted as Schema>::NAME => {
                    let admission: rtdb_history::admission::SchemaAdmitted = section.decode()?;
                    let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
                    self.pipeline.fold_control(|owner| owner.admit_schemas(admission.clone(), &inventory))?;
                }
                <rtdb_fold_persisted::history::edep_cover::EdepHeadRestore as Schema>::NAME => {
                    if let Some((_, cover)) = rtdb_fold_persisted::history::edep_cover::EdepHeadRestore::read(&global.sections)? {
                        self.pipeline.fold_control(|head| head.with_stamped_restore_head(global.version, &cover, false))?;
                    }
                }
                <rtdb_history::lineage::Restored as Schema>::NAME => {
                    self.apply_restored(global.version, &global.sections).await?;
                }
                <rtdb_fold_persisted::sections::CensusRegisterEdit as Schema>::NAME => {
                    let edit: rtdb_fold_persisted::sections::CensusRegisterEdit = section.decode()?;
                    let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                        .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The census register edit carries no persisted census snapshot"))?
                        .decode()?;
                    let durable = self.pipeline.durable();
                    let census = durable.head().load_edited_census(edit.previous, &edit.declaration, &snapshot.entries, Some(self.shard)).await?;
                    self.rebase(durable.head().clone().with_edited_census(global.version.0, census))?;
                }
                <rtdb_fold_persisted::sections::LineageMask as Schema>::NAME => {
                    let mask: rtdb_fold_persisted::sections::LineageMask = section.decode()?;
                    let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = global.sections
                        .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
                        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The lineage mask carries no persisted census snapshot"))?
                        .decode()?;
                    let head = self.pipeline.durable().head();
                    let census = head.load_lineage_mask_census(&snapshot.entries, self.shard).await?;
                    // The mask's erases, then this owner's text sources the record's rows name retired from what it holds, once
                    // (SHARD-v2 R57 §3.1, R51), then the kept counts of its counted rows (R44).
                    let folded = crate::owner::reads::text_sum::fold_lineage_mask(head, self.shard, global.version, &mask, census)?;
                    self.rebase(crate::kept_owner::settle_masked_rows(folded, self.shard, global.version, &mask.rows)?)?;
                }
                // SHARD-v2 A13, A21: a history floor raise folds at home's version `vg`, raising this shard's read floor
                // before any later version; the shard acknowledges it through its next `forwarded` call.
                <rtdb_fold_persisted::sections::HistoryFloorRaised as Schema>::NAME => {
                    self.pipeline.fold_control(|meta| meta.fold_control(section, global.version.0))?;
                }
                // These controls fold at home's version: R60 P1 settles the carries and R84 installs enrollment.
                <rtdb_fold_persisted::history::FencesEnrolled as Schema>::NAME
                | <rtdb_fold_persisted::history::CarriesFolded as Schema>::NAME => {
                    self.pipeline.fold_control(|owner| owner.fold_control(section, global.version.0))?;
                }
                _ => {}
            }
        }
        match &global.record {
            // A head carried over from an earlier writer of this shard may hold the `Place` at `v` already, above the
            // records it was handed over with: it folds once (SHARD-v1 §9 step 3), as `exact::fold_global` does.
            Record::Shard(ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. })
                if global.version.0 <= self.pipeline.durable().head().meta.shard_placement().version() => {}
            Record::Shard(place @ (ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. })) => {
                self.pipeline.withdraw();
                self.pipeline.durable_mut().fold_place(place, global.version.0, self.shard)?;
                self.pipeline.withdraw();
                // A `Place` that gives this shard cells another shard owned leaves its partials with the giver until the
                // `Adopted` moves them (SHARD-v2 R57 §3.1): a read at a cut at or above this version waits for it. Only a handoff of
                // cells inside a place can leave a place's partials with a giver that still owns other cells of it, so a handoff of
                // whole places (every N = 1 handoff, and the earlier design's) leaves the read as it was.
                // A merge into home waits the same way, whatever cells it moves (SHARD-v2 R60 P1 §3, M4): home's catalog holds the
                // moved cells' rows only once the merge's `Adopted` composed them, so a read of them at or above the `Place` waits.
                let version = global.version;
                let receives = !self.adopted.contains(&version) && self.pipeline.durable().head().meta.shard_placement()
                    .changes(version.0.saturating_sub(1), version.0).iter()
                    .any(|change| change.to.shard == self.shard && change.from.iter().any(|from| *from != self.shard)
                        && (self.shard == ShardId::HOME || matches!(place, ShardRecord::FlushedPlace { .. })
                            || change.places.iter().filter_map(rtdb_fold_persisted::history::PlacedRange::cells).any(|range| !range.is_place_aligned())));
                if receives {
                    if matches!(place, ShardRecord::FlushedPlace { .. }) {
                        self.progress.flushed_handoff_pending(global.version);
                    } else {
                        self.progress.handoff_pending(global.version);
                    }
                }
            }
            Record::Shard(adopted @ ShardRecord::AdoptedRoots { .. }) if self.shard != ShardId::HOME => {
                self.pipeline.fold_control(|meta| meta.fold_shard_record(adopted, global.version.0))?;
            }
            // Stage 2: the prepared database, where a shard's stream lives and the version lease (SHARD-v1 §9, V7), which
            // every shard's placement map holds, as every replay of home's log folds them.
            Record::Shard(stage_2 @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. }
                | ShardRecord::ShardSuccession { .. } | ShardRecord::ScanCovered { .. })) => {
                self.pipeline.fold_control(|meta| meta.fold_shard_record(stage_2, global.version.0))?;
                // The receiver of a handoff of a place's anchor cell took the published history at its carry, before this record:
                // a giver that keeps other cells of the place keeps only its share (SHARD-v2 R57 §3.1).
                if let Record::Shard(ShardRecord::Adoption { place, shard }) = &global.record {
                    self.release_handed_histories(*place, *shard)?;
                    self.release_handed_clearance(*place)?;
                }
            }
            _ => {}
        }
        // A global transaction is home's transaction entry: its metadata sections and its `TxBatch` (Pass B).
        if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&global.sections)? {
            self.pipeline.fold_global(tx.metadata(), global.version.0, tx.receipt().system_time)?;
            // A table's placement class reaches every shard here (SHARD-v1 V6, §7), before any later version:
            // the shard keys and routes the table's rows by it from its next decision on.
            let placements = tx.declared_placements();
            if !placements.is_empty() {
                self.rebase(self.pipeline.durable().head().with_declared_placements(&placements)?)?;
            }
            // An erase by unit closes its units on this shard at the record's own version (SHARD-v2 A13): the shard's
            // erased-units ledger, in the placement map its root persists and a replay of home's log rebuilds.
            let closed: Vec<[u8; 32]> = rtdb_tx::erased_units::closed_by(tx.effects()).into_iter().map(|digest| digest.0).collect();
            self.close_units(&closed, global.version)?;
            // A definition that ends an escrowed bound deletes the bound's blocks lying here, at the record's version (SHARD-v2 R59).
            self.fold_bound_deletes(&tx, global.version).await?;
            // A dropped table's automatic expiries end on every owner (SHARD-v2 R69); home's append of the record ended its own.
            if self.shard != ShardId::HOME {
                self.note_dropped(tx.row_removals().tables);
            }
        }
        self.globals_through = global.version;
        Ok(())
    }

    /// Closes the units `digests` in the shard's erased-units ledger at the version `at` of the erase's global record
    /// (SHARD-v2 A13), in the durable head and in the metadata every staged decision publishes, so the next decision of
    /// the shard, which reads the ledger at the version below it, refuses a row carrying one of them.
    pub(crate) fn close_units(&mut self, digests: &[[u8; 32]], at: Version) -> Result<()> {
        if digests.is_empty() {
            return Ok(());
        }
        self.pipeline.fold_control(|meta| Ok(meta.close_units(digests, at.0)))
    }

    /// Notes the rows `record`, a transaction this owner is about to fold at `at`, ends by a scoped erase's closure of its units
    /// (SHARD-v2 §5.1 K6): read off the head before the closure folds, every row of this owner carrying one of the units, which
    /// the closure ends whether or not the share names it. The reaction interests whose selection holds one observe the erase
    /// at `at` once they are published ([`Self::publish_folded_expiries`], R73). A transaction that closes nothing notes nothing.
    pub(crate) async fn note_closure(&mut self, at: Version, record: &TransactionRecord) -> Result<()> {
        let TransactionRecord::Tx(tx) = record;
        let units: BTreeSet<[u8; 32]> = tx.effects().iter().flat_map(|effect| match effect {
            rtdb_tx::transact::Effect::Closure { units } => units.clone(),
            _ => Vec::new(),
        }).collect();
        if units.is_empty() {
            return Ok(());
        }
        let rows = self.pipeline.durable().head().closed_unit_rows(&self.buffers, &units).await?;
        self.note_erased(at, rows);
        Ok(())
    }

    /// Notes `rows`, ended at this owner at `at` by an erase no row effect of which names them, for its reaction custody
    /// (SHARD-v2 R73).
    pub(crate) fn note_erased(&mut self, at: Version, rows: Vec<rtdb_fold_persisted::head::ErasedRow>) {
        if !rows.is_empty() {
            self.erased_reactions.push(rtdb_writer::writer::row_deadlines::ErasedReactions::new(at, rows));
        }
    }

    /// The shard's `U` counts its live index once a batch is in it.
    /// Its fresh reads see the head it applied, and the serving layer the state it applied there.
    /// The frames of its own stream that fold no batch, a global record on home's stream or a root's publication, move
    /// the head too: the stream holds them, so the one reader rule's round finds the head at them.
    fn settle_live(&self) {
        let durable = self.pipeline.durable();
        self.unpublished.set_live(durable.head().live().live_batch_bytes());
        let applied = durable.cut().basis.version().max(self.last_frame.map_or(Version(0), |(version, _)| version));
        self.progress.publish(durable.head(), applied);
    }

    /// Makes this owner's calibration pass due when `record` is a router change it folds as a participant's copy of an `Xact`
    /// (SHARD-v2 R57 §3): every owner calibrates its own copy of an activated generation on its own rows, whichever owner
    /// coordinated the activation.
    fn note_router_copy(&mut self, record: &TransactionRecord) {
        let TransactionRecord::Tx(tx) = record;
        self.calibration_due |= tx.is_router_change();
    }
}

/// The transaction record the committed frame at `version` of a shard's own stream folds, and the version it folds at:
/// a transaction, timed or not, at the frame's own version, and a cross-shard share at the decision's `v`
/// (SHARD-v2 §4), the transaction's one serialization point on every participant: a participant's copy of it, or the
/// share its coordinator's own `Xact` carries. `None` for a record that folds no transaction: a refused or voided
/// decision, and a copy with no writes. A share writes the transaction's receipt row only
/// where `own`, by `head`'s placement map, owns the transaction's anchor ([`rtdb_tx::log_entry::share_for`]).
pub(crate) fn stream_record(
    version: Version, record: &Record, sections: &rtdb_history::Entry, head: &HeadState, own: ShardId,
) -> Result<Option<(Version, TransactionRecord)>> {
    // A transaction is its entry's `TxBatch` section (Pass B), whatever its record.
    if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(sections)? {
        let tx = if tx.metadata().owner_counter_edit().is_some() { tx.with_kept_owner(own) } else { tx };
        return Ok(Some((version, TransactionRecord::Tx(tx))));
    }
    Ok(match record {
        Record::Shard(record) => match record.share_of() {
            Some((v, share)) => {
                let transaction = rtdb_tx::log_entry::share_for(share, head, own)?;
                let TransactionRecord::Tx(tx) = &transaction;
                // A resumed Home can re-mail a copy already covered by this owner's installed state.
                if matches!(record, ShardRecord::Copy { .. }) && tx.carries_r114_global()
                    && Version(v) <= head.cut().basis.version()
                {
                    return Ok(None);
                }
                Some((Version(v), transaction))
            }
            None => None,
        },
        _ => None,
    })
}

/// Whether an entry's sections carry a transaction (a `TxBatch` section, Pass B).
pub(crate) fn holds_transaction(sections: &rtdb_history::Entry) -> bool {
    sections.section(<rtdb_fold_persisted::sections::TxBatch as Schema>::NAME).is_some()
}

/// The first cell a row of a placed table that `request` writes lies at and `shard` does not own by `head`'s placement
/// map (SHARD-v1 §3, §7, SHARD-v2 R57 §3): a put at its row's cell, a delete or an erase by `_id` of a table placed by `_id`
/// at its id's cell, a placed delete or erase at its locality value's cell, and an erase by iid at its iid's cell. A row whose
/// place the request does not name is left to the decision: a locality cell the decision fills in, and a delete or an erase
/// by `_id` alone of a table placed by another column, which the decision keys only where a put of the same request named its
/// place, and otherwise refuses. A row of a home table is not checked: in stage 1 a row of a table no `PLACE BY` places lies
/// where its request's anchor routes it.
/// The shards other than `own` that the anchor changes and markers of the decided `entry` lie at by `head`'s placement
/// (SHARD-v2 §5.1 K2, K3): empty for a decision that attaches nothing, or only at anchors and cells `own` owns.
fn attaches_elsewhere(entry: &rtdb_history::Entry, head: &HeadState, own: ShardId) -> Result<BTreeSet<ShardId>> {
    let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(entry)? else { return Ok(BTreeSet::new()) };
    let placement = head.meta.shard_placement();
    Ok(tx.effects().iter().filter_map(|effect| match effect {
        rtdb_tx::transact::Effect::Anchor { unit, .. } => Some(placement.owner(unit.cell()).shard),
        rtdb_tx::transact::Effect::Marker { cell, .. } => Some(placement.owner(*cell).shard),
        _ => None,
    }).filter(|shard| *shard != own).collect())
}

fn misplaced_row(request: &GuardedWrite, head: &HeadState, shard: ShardId) -> Option<RowCell> {
    let placement = head.meta.shard_placement();
    row_cells(request, head).into_iter().find(|cell| placement.owner(*cell).shard != shard)
}

/// The cell of each row of a placed table `request` writes whose place it names, by `head`'s lineage keys and table classes
/// ([`misplaced_row`] says which rows): the cells a cross-shard transaction takes its slots by (SHARD-v1 §6.1), each row's
/// own, which one owner holds. A typed submission adds the cells of the rows it writes
/// ([`rtdb_tx::typed::spread::reach`]), and its derived entries lie at those cells too.
pub(crate) fn row_cells(request: &GuardedWrite, head: &HeadState) -> Vec<RowCell> {
    let keys = head.snapshot().lineage_keys();
    let rows_of = |table: &TableRef| rtdb_value::id::RowIids::new(keys.table(table), head.snapshot().placement(table).clone());
    let mut cells = Vec::new();
    // A typed submission's rows lie where its tables place them: at the cell its keys carry in a table placed by it, and
    // at `Home` in a table no `place_by` places (SHARD-v2).
    if let Some((_, submit)) = request.adapter_submit() && submit.sweep_entries().is_none() {
        cells.extend(rtdb_tx::typed::spread::reach(head.snapshot(), submit).cells().iter().copied());
    }
    for effect in request.then.rows.iter().chain(&request.otherwise.rows) {
        match effect {
            RowEffect::Put { table, rows, .. } => {
                let iids = rows_of(table);
                if iids.class().is_home() {
                    continue;
                }
                for row in rows {
                    let locality = match iids.locality_column() {
                        None => Some(row.id.clone()),
                        Some(column) => match row.cells.get(column) {
                            Some(Cell::Value(value)) => value.owned_entity_id().ok(),
                            _ => None,
                        },
                    };
                    cells.extend(locality.and_then(|locality| iids.cell(&row.id, Some(&locality))));
                }
            }
            RowEffect::Delete { table, ids, .. } | RowEffect::Erase { table, ids, .. } => {
                let iids = rows_of(table);
                if iids.class().column() == Some("_id") {
                    cells.extend(ids.iter().filter_map(|id| iids.cell(id, None)));
                }
            }
            RowEffect::ErasePlaced { table, rows, .. } => {
                let iids = rows_of(table);
                if !iids.class().is_home() {
                    cells.extend(rows.iter().filter_map(|row| iids.cell(&row.id, Some(&row.locality))));
                }
            }
            RowEffect::DeletePlaced { table, rows, .. } => {
                let iids = rows_of(table);
                if !iids.class().is_home() {
                    cells.extend(rows.iter().filter_map(|row| iids.cell(&row.id, Some(&row.locality))));
                }
            }
        }
    }
    cells
}

/// Whether `request` does anything but row work: a definition, custody, a store, a source, an adapter submission or a
/// branch. Home owns all of it. The adapter submissions a shard other than home runs are its own expiry sweep, which
/// only deletes the rows it expires at the places the shard owns, anchored at the place of its page (SHARD-v2 R11), and a
/// typed submission over placed tables that one owner decides, which names the place of its rows as its anchor
/// ([`ShardWriter::route`] checks it: the admission anchors it, a definition, a drop and an erase are global records and
/// stay at `Home`).
pub(crate) fn home_only(request: &GuardedWrite) -> bool {
    request.adapter_submit().is_some_and(|(_, submit)| submit.sweep_entries().is_none() && request.anchor.is_home())
        || request.adapter_submit().is_some_and(|(_, submit)| submit.has_fence_writes() || submit.sets_global())
        || !request.then.catalog.is_empty() || !request.otherwise.catalog.is_empty()
}

/// Whether `request` edits a reaction enrollment or advances a reaction cursor (SHARD-v2 R73).
pub(crate) fn reacts(request: &GuardedWrite) -> bool {
    request.adapter_submit().is_some_and(|(_, submit)| submit.has_reaction_edits())
}

/// Every custody owner of a reaction edit at `placement` (SHARD-v2 R73, R57 §1): home and every shard the map gives a range.
/// Every owner holds the enrollments and their stock, and a logical cursor's custody slots lie at the owners of its member
/// place's cells, which an advance names no table to locate by, so a reaction edit, inline, staged or published, reaches
/// all of them in its one `Xact`.
pub(crate) fn custody_owners(placement: &rtdb_fold_persisted::history::ShardPlacement) -> impl Iterator<Item = ShardId> + '_ {
    placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()).chain([ShardId::HOME])
}

/// Whether `request` erases by unit, alone or beside writes: the physical-removal throttle never refuses it (SHARD-v2 §5.1 K11).
pub(crate) fn erases(request: &GuardedWrite) -> bool {
    request.adapter_submit().is_some_and(|(_, submit)| submit.erases())
}

/// The refusal for an operation outside R114 whose global effect cannot carry remote writes.
/// Erase by unit uses scoped admission first (SHARD-v2 §5.1, R71).
/// Definite: nothing of it was granted.
pub(crate) fn typed_global_mixed() -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::GLOBAL_MIXED,
        "This global write cannot be combined with effects at another owner")
}

/// The refusal of a read that reaches the places of more than one shard where only one owner can serve it: a typed read
/// over a placed table's index sections or change feed (SHARD-v2 §4). Unsupported, retryable by no one: it is never admitted.
pub fn cross_shard(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_CROSS_SHARD, message)
}

/// Whether a framed request must be ordered as a Home global (R114).
fn global_xact(request: &GuardedWrite) -> bool {
    request.adapter_submit().is_some_and(|(_, submit)| rtdb_tx::typed::spread::can_commit_global(submit))
}

/// Whether home's own `request` may write a global record of the visible class (V6): anything but puts and deletes,
/// since an erase masks.
fn may_gate(request: &GuardedWrite) -> bool {
    request.adapter.is_some() || !request.then.catalog.is_empty() || !request.otherwise.catalog.is_empty()
        || request.then.rows.iter().chain(&request.otherwise.rows)
            .any(|effect| !matches!(effect, RowEffect::Put { .. } | RowEffect::Delete { .. } | RowEffect::DeletePlaced { .. }))
}
