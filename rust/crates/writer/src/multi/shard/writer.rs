//! A shard writer (SHARD-v1 §3): one serial writer for a set of places, with its own live index and its own `U`
//! admission budget. It runs today's pipeline (admit → grant → prefetch → resolve → frame) at the exact `(v, t)` home
//! grants, and submits its frames to home, which appends them (stage 1, V9). It never holds the Logkeeper writer.
//!
//! The writer runs one batch at a time to its acknowledgement, so a refused batch withdraws only its own decisions. A
//! [`SHARD_STALE`](super::SHARD_STALE) refusal re-admits the batch after catching up on what home forwards, unless the
//! catch-up shows this writer's epoch fenced, in which case the refusal is final. A submission whose outcome the writer
//! did not learn may have landed: the writer resolves it at once, as today's writer recovers after an `Unknown`. Home
//! fences the writer's epoch and reads its stream's end ([`ShardPort::reopen`]), the writer applies what landed and
//! answers it, and a timed original that landed without its terminal is decided with no witness, the witness having
//! been lost with the answer. A port that cannot reopen leaves the outcome unknown: the writer catches up on what home
//! holds of its stream before it decides its next batch, and home keeps the submission's versions outstanding until
//! that batch's frame lands above them (V5).
//!
//! In stage 1 a shard other than home runs only row work (puts, deletes and erases of rows) for places it owns. Work for
//! another place, and every other operation, which home owns, is refused [`SHARD_MOVED`](super::SHARD_MOVED).
//!
//! Each kind of write runs through the same batch ([`ShardRequest`]): a granted serving write checks its grant at its
//! admission, a funded write verifies its funding at the head and asks its receiver time as a floor of its grant, and
//! a workload request, which home runs, is prepared at home's head. A funded or a workload request runs alone.
//!
//! A timed write takes a framed grant `(v, v + 1)` and ends its batch. Its original is appended at `v`; its terminal is
//! decided by the keepers' witness `hi` at the append that held the original, which home returns with the bound (§5),
//! and appended at `v + 1`. Home's own timed write may write a global record: home owns every global record, so it is a
//! home transaction like any other. Its grant keeps the V6 gate shut through `v + 1`, and home ships it to the other
//! shards at its `Settle`, or not at all on a `Refuse`.
//!
//! The writer opens its batch's claims before the grant and verifies each against the places it owns at the head it
//! decides at. With peers it reads a claim's footprint on every shard at the version below its decision's; without, a
//! claim that reaches another shard's places is refused [`SHARD_CROSS_SHARD`](super::SHARD_CROSS_SHARD). A request
//! whose rows lie on several shards is a cross-shard transaction (`writer/cross.rs`, SHARD-v1 §6) where the writer
//! has peers.
//!
//! The writer does not take a request's anchor as proof of where its rows lie: a request one of whose rows lies at a
//! place another shard owns is refused [`SHARD_MISROUTED`](super::SHARD_MISROUTED), definitely, at its admission and
//! again at its decision.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_fold_persisted::{
    head::HeadState, meta::{PlacedRange, place_effect}, persisted::ReadSet, table_catalog::{Admission, UnpublishedBudget},
};
use rtdb_keys::claims::{Claim, ClaimVerifier};
use rtdb_value::coord::WriterEpoch;
use rtdb_tx::transact::{
    Cell, Decision, Effect, FundedDecisionInput, FundingInput, Op, Receipt, Terminal, Transact, TransactState, TransactionRecord,
    workload,
};
use crate::speculation::SpeculativeHead;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, coord::Version, timestamp::Timestamp};

use super::super::writer::{FEATURES, log_record};
use super::claims::{ClaimOpener, SHARD_CROSS_SHARD, placed};
mod adoption;
mod cross;
mod entry;

pub use adoption::SHARD_TAIL_BELOW_HEAD;
pub use cross::PeerReads;
pub use entry::{FundedEntry, ShardRequest, WorkloadEntry};
use entry::{Kind, Ready, TerminalClock, receipt_of};

use super::read::{ShardProgress, ShardReader};
use super::port::{
    AppendTerms, Ask, FrameBatch, GlobalRecord, GrantAsk, Granted, SHARD_UNSUPPORTED, ShardFrame, ShardGrant, ShardPort, is_definite, is_stale, misrouted,
    moved, stale,
};

/// The most transactions one batch decides: the pipeline's speculative suffix.
pub(super) const BATCH: usize = 64;

/// How many times a batch is re-admitted after a [`SHARD_STALE`](super::SHARD_STALE) refusal before the refusal is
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
    adopted: BTreeSet<u64>,
    /// The head and the grant requests in flight that this shard's fresh reads wait on (SHARD-v1 §4).
    progress: Arc<ShardProgress>,
    /// The version and log position of the last frame of this shard's own stream it has applied or appended: where a
    /// root of its state resumes its replay (SHARD-v1 §8).
    last_frame: Option<(Version, logkeeper_contract::Lsn)>,
    /// Whether the last submission's outcome is unknown: it may have landed or not, so the writer takes what home holds
    /// of its stream before it decides again. Home keeps its versions outstanding until this shard's next frame lands
    /// above them, or a fence (V5).
    uncertain: bool,
    /// The terminal a failed submission left owed: its timed write's original is committed and pending, and the writer
    /// settles it before its next batch ([`ShardWriter::settle_owed`]).
    owed: Option<OwedTerminal>,
    /// The other shards' read sides, which a decision reads at the version below its own (SHARD-v1 §6.3 step 3); `None`
    /// reads this shard's own places only, as at N = 1.
    peers: Option<Arc<dyn PeerReads>>,
}

/// A committed timed write's terminal that did not land, or may not have: its original's version, the witness its
/// terminal is decided by, and the `admit_before` its `Settle` is appended under.
#[derive(Clone, Copy, Debug)]
struct OwedTerminal {
    original: Version,
    upper: Timestamp,
    admit_before: Option<Timestamp>,
}

/// One request of a batch, admitted and granted.
struct Admitted {
    index: usize,
    admission: Admission,
    floor: Timestamp,
    /// A funded request's funding, verified at the head.
    funding: Option<FundingInput>,
}

/// What one attempt at a batch decided for one request.
enum Planned {
    Reply(Result<Receipt>),
    Frame { version: Version, _admission: Admission },
}

impl ShardWriter {
    pub fn new(parts: ShardWriterParts) -> Result<Self> {
        let ShardWriterParts { shard, epoch, home_epoch, durable, unpublished, buffers, port, claims, clock, globals_through } = parts;
        let applied = Version(durable.cut().basis.position());
        let progress = ShardProgress::new(applied, epoch);
        progress.publish(durable.head(), applied);
        Ok(Self {
            shard, epoch, home_epoch,
            pipeline: SpeculativeHead::new(durable, BATCH)?,
            unpublished, buffers, port, claims, clock, globals_through, adopted: BTreeSet::new(), progress, last_frame: None,
            uncertain: false,
            owed: None,
            peers: None,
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

    /// Sends this writer's calls on home through `port` from now on: the runtime's trim gate, in front of home's own
    /// writer as of every other (SHARD-v1 §8 "Trim, stage 1"). Called before the writer runs or hands out a reader.
    pub(crate) fn submit_through(&mut self, port: Arc<dyn ShardPort>) { self.port = port; }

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
        self.pipeline.fold_control(rtdb_fold_persisted::meta::FoldMetaEffect::Witnessed { lo })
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
        let rows = rtdb_keys::lineage::RowIids::new(head.snapshot.lineage_keys().table(table), head.snapshot.placement(table).clone());
        let iid = rows.of(id, locality).ok_or_else(|| Anomaly::incorrect(rtdb_value::id::PLACEMENT_LOCALITY,
            "A point read of a table placed by a column names the row's locality value"))?;
        let place = if rows.class().is_home() {
            Place::Home
        } else {
            let mut prefix = [0; 4];
            prefix.copy_from_slice(&iid.0[..4]);
            Place::At(prefix)
        };
        let placement = head.meta.shard_placement();
        let owner = placement.owner(place);
        if owner.shard != self.shard {
            return Err(moved(placement.version(), owner.shard));
        }
        let mut admission = Admission::read(memory)?;
        let point = BTreeSet::from([rtdb_fold_persisted::persisted::ReadKey::Point { table: table.clone(), iid }]);
        let reads = rtdb_fold_persisted::persisted::prefetch(head, &self.buffers, &point, head.cut(), &mut admission).await?;
        Ok(reads.point(table, iid)?.to_vec())
    }

    /// The version and log position of the last frame of this shard's own stream it has applied or appended.
    pub fn last_frame(&self) -> Option<(Version, logkeeper_contract::Lsn)> { self.last_frame }

    /// Records that the frame at `version` of this shard's own stream lies at `lsn`.
    pub(crate) fn note_frame(&mut self, version: Version, lsn: logkeeper_contract::Lsn) {
        if self.last_frame.is_none_or(|(last, _)| version > last) {
            self.last_frame = Some((version, lsn));
        }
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
        self.uncertain = false;
        let mut globals = forwarded.globals.into_iter().peekable();
        for frame in forwarded.frames {
            while let Some(global) = globals.next_if(|global| global.version < frame.version) {
                self.apply_global(&global).await?;
            }
            self.note_frame(frame.version, frame.lsn);
            if let Record::Shard(ShardRecord::Adopted { place, .. }) = &frame.record {
                self.adopted.insert(*place);
            }
            let Some((at, record)) = stream_record(frame.version, &frame.record, self.head(), self.shard)? else { continue };
            self.pipeline.durable_mut().apply(at.0, record)?;
        }
        for global in globals {
            self.apply_global(&global).await?;
        }
        self.pipeline.withdraw();
        self.settle_live();
        Ok(())
    }

    /// Runs the transactions `requests` and answers each, in order ([`ShardWriter::run`]).
    pub async fn transact(&mut self, requests: &[Transact]) -> Vec<Result<Receipt>> {
        let requests: Vec<ShardRequest> = requests.iter().cloned().map(ShardRequest::Plain).collect();
        self.run(&requests).await.into_iter().map(|reply| reply.and_then(receipt_of)).collect()
    }

    /// Runs `requests` and answers each, in order: a receipt, or a workload request's answer. A timed write ends its
    /// batch, so no later decision of the batch assumes its terminal; a funded or a workload request runs alone.
    pub async fn run(&mut self, requests: &[ShardRequest]) -> Vec<Result<workload::Reply>> {
        let mut replies = Vec::with_capacity(requests.len());
        let mut batch = Vec::new();
        for request in requests {
            let alone = request.alone();
            if alone && !batch.is_empty() {
                replies.extend(self.transact_batch(&std::mem::take(&mut batch)).await);
            }
            let ends = match self.ready(request).await {
                Ok(ready) => match self.cross_participants(&ready) {
                    // A write on several shards is a cross-shard transaction (SHARD-v1 §6), which runs alone. The batch
                    // before it decides at the head it reads.
                    Some(participants) => {
                        if !batch.is_empty() {
                            replies.extend(self.transact_batch(&std::mem::take(&mut batch)).await);
                        }
                        replies.push(self.transact_cross(&ready, participants).await);
                        false
                    }
                    None => {
                        let ends = alone || ready.kind.framed(&ready.transact);
                        batch.push(ready);
                        ends
                    }
                },
                // Answered at its preparation, alone: no batch is open.
                Err(reply) => {
                    replies.push(reply);
                    false
                }
            };
            if ends || batch.len() == BATCH {
                replies.extend(self.transact_batch(&std::mem::take(&mut batch)).await);
            }
        }
        if !batch.is_empty() {
            replies.extend(self.transact_batch(&batch).await);
        }
        replies
    }

    async fn transact_batch(&mut self, requests: &[Ready<'_>]) -> Vec<Result<workload::Reply>> {
        let mut readmissions = 0;
        loop {
            match self.attempt(requests).await {
                Ok(replies) => return replies,
                Err(error) => {
                    self.pipeline.withdraw();
                    // Anything but a definite refusal leaves the outcome unknown.
                    self.uncertain |= !is_definite(&error);
                    let retry = is_stale(&error) && readmissions < READMISSIONS && match self.catch_up().await {
                        Ok(()) => !self.fenced(),
                        Err(_) => false,
                    };
                    if !retry {
                        return requests.iter().map(|_| Err(error.clone())).collect();
                    }
                    readmissions += 1;
                }
            }
        }
    }

    /// One attempt at a batch: admits each request, asks one grant for those admitted, applies the global records the
    /// grant ships, decides each at its grant, submits the frames and acknowledges them. A refusal of the grant or of
    /// the submission fails the whole attempt, and nothing it decided is kept.
    async fn attempt(&mut self, requests: &[Ready<'_>]) -> Result<Vec<Result<workload::Reply>>> {
        self.settle().await?;
        self.fold_witnessed()?;
        let mut planned: Vec<Option<Planned>> = requests.iter().map(|_| None).collect();
        let mut admitted = Vec::new();
        for (index, ready) in requests.iter().enumerate() {
            match self.admit_ready(ready).await {
                Ok((admission, floor, funding)) => admitted.push(Admitted { index, admission, floor, funding }),
                Err(error) => planned[index] = Some(Planned::Reply(Err(error))),
            }
        }
        let mut receipts = Vec::new();
        // Why a request committed without its receipt, or resolved as not landed, has none: its timed write's terminal
        // failed, or its submission's outcome was lost and the reopen found it not appended.
        let mut terminal_error = None;
        // Settles when the attempt ends, after its frames are acknowledged or its versions released (O-M1).
        let _requested = (!admitted.is_empty()).then(|| self.progress.request());
        if !admitted.is_empty() {
            // Opened before the grant, so no grant waits on the token keys.
            // A request whose route verified its claims brings them.
            let claims: Vec<Claim> = admitted.iter().map(|admitted| &requests[admitted.index])
                .filter(|ready| ready.kind.claims().is_none())
                .flat_map(|ready| ready.transact.claims().cloned()).collect();
            let opened = self.claims.open(claims).await;
            let asks = admitted.iter().map(|admitted| {
                let ready = &requests[admitted.index];
                let mut ask = Ask::of(&ready.transact, admitted.floor, self.shard == ShardId::HOME && may_gate(&ready.transact));
                ask.framed = ready.kind.framed(&ready.transact);
                ask
            }).collect();
            let ask = GrantAsk {
                shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
                applied_through: Version(self.pipeline.durable().cut().basis.position()), asks,
            };
            let granted = self.port.grant(ask).await?;
            let versions: Vec<Version> = granted.grants.iter().flat_map(|grant| std::iter::once(grant.version).chain(grant.terminal)).collect();
            let decided = self.decide_granted(requests, admitted, granted, &*opened, &mut planned).await;
            let (frames, released, timed, admit_before) = match decided {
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
            if !frames.is_empty() || !released.is_empty() {
                // Where this writer's stream stood before the submission: a reopen reads what landed above it.
                let before = self.stream_applied();
                let alone = requests.iter().any(|ready| ready.transact.adapter_submit().is_some());
                let batch = FrameBatch {
                    terms: AppendTerms { admit_before, alone }, shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames,
                    released,
                };
                let submitted = match self.port.submit(batch).await {
                    Ok(submitted) => submitted,
                    Err(error) if is_definite(&error) => return Err(error),
                    Err(error) => match self.reopen_lost(before, timed.map(|(version, _)| version)).await {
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
                    // The original is committed: a failed terminal fails the timed write's reply, never the batch.
                    if let Some((version, clock)) = timed {
                        let (upper, settle_before) = match clock {
                            TerminalClock::Witness => (bound.upper, None),
                            TerminalClock::Unguarded => (Timestamp::MAX, None),
                            TerminalClock::Checked(index) => match &requests[index].kind {
                                // A workload's `Settle` is appended under its cutoff, as today's is.
                                Kind::Workload { entry, admission, .. } =>
                                    (self.workload_terminal_clock(entry, bound.upper).await, admission.cutoff()),
                                _ => (bound.upper, None),
                            },
                        };
                        match self.terminal(version, upper, settle_before).await {
                            Ok(settled) => receipts.extend(settled),
                            Err(error) => terminal_error = Some(error),
                        }
                    }
                }
            }
        }
        planned.into_iter().zip(requests).map(|(planned, ready)| match planned {
            Some(Planned::Reply(reply)) => Ok(reply.map(workload::Reply::Receipt)),
            // A request committed without its receipt fails alone: its timed write's terminal failed.
            Some(Planned::Frame { version, .. }) => Ok(receipts.iter()
                .position(|receipt| receipt.basis.position() == version.0 && receipt.key == ready.transact.key)
                .map(|found| workload::Reply::Receipt(receipts.swap_remove(found)))
                .ok_or_else(|| terminal_error.clone()
                    .unwrap_or_else(|| Anomaly::fault("rtdb/missing-receipt", "The committed transaction did not produce a receipt")))),
            None => Err(Anomaly::fault("rtdb/transaction-order", "Every request of a batch is planned")),
        }).collect()
    }

    /// Settles what the last batch left: a terminal still owed, which no later decision may assume (its timed write
    /// was answered already), and a submission whose outcome is unknown.
    async fn settle(&mut self) -> Result<()> {
        if self.owed.is_some() {
            self.settle_owed().await?;
        }
        if self.uncertain {
            self.catch_up().await?;
        }
        Ok(())
    }

    /// Closes the holes a submission whose outcome this writer did not learn leaves (V5, SHARD-v1 §9 step 4): catches
    /// up on what home holds of its stream, then appends a marker frame at a fresh grant, above every version it was
    /// granted, so home's completeness and a handoff waiting on this shard go on without its next batch. Does nothing
    /// while no outcome is unknown.
    pub async fn close_holes(&mut self) -> Result<()> {
        if !self.uncertain {
            return Ok(());
        }
        self.append_control(Record::Beacon).await
    }

    /// Covers this writer's stream while it is idle (V5, SHARD-v1 §4): where its stream lies below a frame home
    /// appended since ([`ShardPort::lags`]), or a submission's outcome is unknown, appends a marker frame at a fresh
    /// grant, above every version this shard was granted. A shard is complete through `v` iff its stream holds a frame
    /// at or above `v`, or the sequencer's `last_grant` is in it or voided by a fence; a follower sees no grant, only
    /// the log, so the marker is how `last_grant` reaches it, and it proves completeness from the stream alone. The
    /// lane calls this once its writer has waited idle for the lane's `IDLE_MARK`, which bounds how long
    /// a follower waits on an idle shard. A terminal still owed is settled first, since a marker above it would leave
    /// its version a hole. Does nothing once the writer is fenced. Returns whether it appended a marker.
    pub async fn mark_idle(&mut self) -> Result<bool> {
        if self.fenced() {
            return Ok(false);
        }
        let uncertain = self.uncertain;
        if !(uncertain || self.owed.is_some() || self.port.lags(self.shard)) {
            return Ok(false);
        }
        if self.owed.is_some() {
            self.settle_owed().await?;
        }
        if self.pipeline.awaiting_terminal().next().is_some() || !(uncertain || self.port.lags(self.shard)) {
            return Ok(false);
        }
        self.append_control(Record::Beacon).await?;
        Ok(true)
    }

    /// Appends `record`, a control record that takes no time and folds into no shard's rows (a marker `Beacon`, home's
    /// `Punctured`), as one frame of this writer's stream at a fresh grant, after catching up where an outcome is
    /// unknown.
    pub async fn append_control(&mut self, record: Record) -> Result<()> {
        if self.uncertain {
            self.catch_up().await?;
        }
        let floor = (self.clock)();
        let ask = GrantAsk {
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: Version(self.pipeline.durable().cut().basis.position()),
            asks: vec![Ask { floor, time: rtdb_tx::system_time::TimeReq::Observed(floor.0), lead: None, framed: false, global: false }],
        };
        let _requested = self.progress.request();
        let granted = self.port.grant(ask).await?;
        self.take_granted(&granted).await?;
        let grant = granted.grants.first().copied()
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A grant answers every ask"))?;
        self.check_grant(&grant)?;
        let batch = FrameBatch { terms: Default::default(),
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame { version: grant.version, record }], released: Vec::new(),
        };
        let before = self.stream_applied();
        match self.port.submit(batch).await {
            Ok(Some(bound)) => {
                self.note_frame(bound.through, bound.lsn);
                // The frame folds nothing, but it is the stream's head now: a fresh read waits for the writer's
                // acknowledged head to reach it (SHARD-v1 §4), so the writer acknowledges it.
                self.settle_live();
                Ok(())
            }
            Ok(None) => Err(Anomaly::fault("rtdb/transaction-order", "Home appended no control frame")),
            Err(error) if is_definite(&error) => Err(error),
            Err(error) => match self.reopen_lost(before, None).await {
                Ok(_) if self.last_frame.is_some_and(|(last, _)| last >= grant.version) => {
                    self.settle_live();
                    Ok(())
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
            while let Some(global) = globals.next_if(|global| global.version < frame.version) {
                self.apply_global(global).await?;
            }
            if !folded {
                self.pipeline.withdraw();
                folded = true;
            }
            self.note_frame(frame.version, frame.lsn);
            if let Some((at, record)) = stream_record(frame.version, &frame.record, self.head(), self.shard)? {
                self.pipeline.durable_mut().apply(at.0, record)?;
            }
        }
        for global in globals {
            self.apply_global(global).await?;
        }
        if folded {
            self.settle_live();
        }
        Ok(())
    }

    /// The last version of this writer's own stream it has applied or noted, which home's stream head for this shard
    /// passes once home appended a frame on its behalf that it has not folded (SHARD-v1 §6.8).
    pub(crate) fn stream_through(&self) -> Version { self.stream_applied() }

    /// The last version of this writer's own stream it has applied or noted: a pending timed original leaves the cut
    /// below it, and the last frame noted covers it.
    fn stream_applied(&self) -> Version {
        let applied = Version(self.pipeline.durable().cut().basis.position());
        self.last_frame.map_or(applied, |(last, _)| last.max(applied))
    }

    /// Resolves a submission whose outcome this writer did not learn, as today's writer recovers after an `Unknown`
    /// (SHARD-v1 §3, §5, V5, V9): home fences this writer's epoch and reads its stream's frames above `before`
    /// ([`ShardPort::reopen`]), so nothing of the submission lands later; the writer applies what landed, takes the
    /// fence's epoch, and catches up. A timed original at `timed` that landed without its terminal keeps its terminal
    /// version, which home grants again, and is decided with no witness, as today's recovery refuses a pending write
    /// whose decision it lost; one that did not land releases it. Returns the receipts what landed releases. A failed
    /// reopen leaves the writer as the failure left it, its outcome unknown.
    async fn reopen_lost(&mut self, before: Version, timed: Option<Version>) -> Result<Vec<Receipt>> {
        self.pipeline.withdraw();
        let owed: Vec<Version> = timed.and_then(|original| original.0.checked_add(1)).map(Version).into_iter().collect();
        let reopened = self.port.reopen(self.shard, self.epoch, self.home_epoch, before, owed.clone()).await?;
        self.hold_epoch(reopened.epoch);
        self.uncertain = false;
        let mut receipts = Vec::new();
        for frame in reopened.landed {
            self.note_frame(frame.version, frame.lsn);
            if let Record::Shard(ShardRecord::Adopted { place, .. }) = &frame.record {
                self.adopted.insert(*place);
            }
            if let Some((at, record)) = stream_record(frame.version, &frame.record, self.head(), self.shard)? {
                receipts.extend(self.pipeline.recover_decoded(at.0, record)?);
            }
        }
        // The fence's `Place`, which names this writer's new epoch, and whatever else home forwards.
        self.catch_up().await?;
        let pending = |writer: &Self, original: Version| matches!(writer.pipeline.durable().recover_pending(),
            Some(TransactionRecord::Refuse { tx }) if tx == original.0);
        match timed {
            Some(original) if pending(self, original) => {
                receipts.extend(self.submit_terminal(original, Timestamp::MAX, None).await?);
            }
            _ if !owed.is_empty() => {
                // The original did not land: its terminal version is a hole, which no completeness waits on.
                let release = FrameBatch { terms: Default::default(),
                    shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames: Vec::new(), released: owed,
                };
                drop(self.port.submit(release).await);
            }
            _ => {}
        }
        self.settle_live();
        Ok(receipts)
    }

    /// The terminal of the timed write whose original was appended at `version`, decided by `upper`, the keepers'
    /// witness `hi` at the append that held the original (SHARD-v1 §5), appended at `version + 1`, a `Settle` under
    /// `admit_before`; returns the receipts it releases. Where its submission fails the terminal may have landed or not,
    /// and home holds its version no longer, so the writer settles it at once ([`ShardWriter::settle_owed`]); a
    /// settlement that fails too leaves it owed, and the next batch settles it first. A `Settle` home refused late is
    /// settled as a `Refuse`, decided with no witness, as today's recovery refuses the original whose `Settle` its
    /// append refused. The failed submission's error is the answer either way it fails.
    async fn terminal(&mut self, version: Version, upper: Timestamp, admit_before: Option<Timestamp>) -> Result<Vec<Receipt>> {
        match self.submit_terminal(version, upper, admit_before).await {
            Ok(receipts) => Ok(receipts),
            Err(error) => {
                let late = error.code == rtdb_tx::transaction_api::workload::denied().code;
                let upper = if late { Timestamp::MAX } else { upper };
                self.owed = Some(OwedTerminal { original: version, upper, admit_before });
                self.settle_owed().await.map_err(|_| error)
            }
        }
    }

    /// Settles the terminal a failed submission left owed, as today's writer recovers after an `Unknown` (SHARD-v1 §3,
    /// §5): home fences this writer's epoch and reads its stream's end ([`ShardPort::reopen`]), the writer applies what
    /// landed and takes the fence's epoch, and a terminal that did not land is decided again by the same witness, so to
    /// the same record, and submitted at the version home grants it again. Returns the receipts it releases.
    async fn settle_owed(&mut self) -> Result<Vec<Receipt>> {
        let Some(OwedTerminal { original, upper, admit_before }) = self.owed else { return Ok(Vec::new()) };
        let terminal = Version(original.0.checked_add(1)
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A timed write's terminal version is exhausted"))?);
        self.pipeline.withdraw();
        // The original is acknowledged and pending: only what follows it is in doubt.
        let reopened = self.port.reopen(self.shard, self.epoch, self.home_epoch, original, vec![terminal]).await?;
        self.hold_epoch(reopened.epoch);
        let mut receipts = Vec::new();
        for frame in reopened.landed {
            self.note_frame(frame.version, frame.lsn);
            if let Some((at, record)) = stream_record(frame.version, &frame.record, self.head(), self.shard)? {
                receipts.extend(self.pipeline.recover_decoded(at.0, record)?);
            }
        }
        // The fence's `Place`, which names this writer's new epoch, and whatever else home forwards.
        self.catch_up().await?;
        if self.pipeline.durable().pending_before(original.0).is_some() {
            receipts.extend(self.submit_terminal(original, upper, admit_before).await?);
        }
        self.owed = None;
        Ok(receipts)
    }

    async fn submit_terminal(&mut self, version: Version, upper: Timestamp, admit_before: Option<Timestamp>) -> Result<Vec<Receipt>> {
        let Terminal { position, record, .. } = self.pipeline.terminal(version.0, upper)?;
        let frame = ShardFrame { version: Version(position), record: log_record(record)? };
        let settles = matches!(frame.record, Record::Settle { .. });
        let batch = FrameBatch { terms: AppendTerms { admit_before: admit_before.filter(|_| settles), alone: false },
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames: vec![frame], released: Vec::new(),
        };
        let bound = self.port.submit(batch).await?
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "Home appended no terminal frame"))?;
        self.note_frame(bound.through, bound.lsn);
        let receipts = self.pipeline.acknowledge(bound.through.0)?;
        self.settle_live();
        Ok(receipts)
    }

    /// Applies the grant's global records, then decides each admitted request at its grant (§3 step 3), and returns
    /// the frames to submit, the granted versions left unwritten, the version of the timed write the batch appends,
    /// whose terminal version stays granted until its terminal, with what decides that terminal, and the earliest
    /// `admit_before` a decision appended carries (SHARD-v1 §5). A decision that signed time already shows late fails
    /// the attempt; it runs alone in its batch.
    async fn decide_granted(
        &mut self, requests: &[Ready<'_>], admitted: Vec<Admitted>, granted: Granted, opened: &dyn ClaimVerifier,
        planned: &mut [Option<Planned>],
    ) -> Result<(Vec<ShardFrame>, Vec<Version>, Option<(Version, TerminalClock)>, Option<Timestamp>)> {
        if granted.grants.len() != admitted.len() {
            return Err(Anomaly::fault("rtdb/transaction-order", "A grant answers every ask"));
        }
        self.take_granted(&granted).await?;
        let buffers = Arc::clone(&self.buffers);
        // Checked at the head the batch decides at, after the globals the grant shipped moved any place. A writer with
        // peers reads a claim's footprint on every shard at the version below its decision's (SHARD-v1 §6.3 step 3), so
        // its claims may reach any place; one without reads its own places only.
        let restricted = placed(opened, requests.iter().filter(|ready| ready.kind.claims().is_none())
            .flat_map(|ready| ready.transact.claims()), self.head(), self.shard);
        let claims: &dyn ClaimVerifier = if self.peers.is_some() { opened } else { &restricted };
        let mut frames = Vec::new();
        let mut released = Vec::new();
        let mut timed = None;
        let mut admit_before: Option<Timestamp> = None;
        for (Admitted { index, mut admission, floor, funding }, grant) in admitted.into_iter().zip(granted.grants) {
            self.check_grant(&grant)?;
            let ready = &requests[index];
            let request: &Transact = &ready.transact;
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
            // A request whose route verified its claims is held to the places this shard owns too, unless it reads the
            // other shards.
            let own = ready.kind.claims().filter(|_| self.peers.is_none())
                .map(|verified| placed(verified, request.claims(), self.head(), self.shard));
            let claims: &dyn ClaimVerifier = match (&own, ready.kind.claims()) {
                (Some(own), _) => own,
                (None, Some(verified)) => verified,
                (None, None) => claims,
            };
            // A claim this writer cannot read is refused before the decision, definitely, as every other cross-shard
            // refusal is (SHARD-v1 §13 A3): its versions are released and no receipt is written.
            if self.peers.is_none()
                && let Some(error) = request.claims().find_map(|claim| claims.verify(claim).err().filter(|error| error.code == SHARD_CROSS_SHARD))
            {
                released.push(grant.version);
                released.extend(grant.terminal);
                planned[index] = Some(Planned::Reply(Err(error)));
                continue;
            }
            let memory = Arc::clone(self.pipeline.durable().memory());
            let peers = cross::peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, grant.time.ok(), memory);
            let decided = cross::resolve_across(&mut self.pipeline, &buffers, peers, request, &mut admission,
                |pipeline, reads: &ReadSet| match &ready.kind {
                    Kind::Plain | Kind::Granted { .. } => {
                        let kernel = rtdb_tx::request::Request::Write(Box::new(request.clone()));
                        let context = rtdb_tx::decide::DecisionContext::for_write(
                            grant.frame(),
                            window_now,
                            rtdb_tx::decide::WriteContext::new(FEATURES, claims, None),
                        );
                        super::super::writer::into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?)
                    }
                    Kind::Funded(entry) => pipeline.decide_funded(FundedDecisionInput {
                        frame: grant.frame(), request, now: floor, features: entry.features, authority: None,
                        funding: funding.ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A funded request's funding is verified"))?,
                        record_limit: entry.record_limit,
                    }, reads, claims),
                    Kind::Workload { admission: workload_admission, .. } => pipeline.decide_workload(grant.frame(), request,
                        reads, window_now, FEATURES, claims, workload_admission),
                }).await;
            planned[index] = Some(match decided {
                Ok(Decision::Append { position, record }) => {
                    if position != grant.version.0 {
                        return Err(Anomaly::fault("rtdb/transaction-order", "A decision appends at the version it was granted"));
                    }
                    if let Some(before) = Self::admit_before(&ready.kind, &record).await? {
                        admit_before = Some(admit_before.map_or(before, |earliest| earliest.min(before)));
                    }
                    let pending = self.pipeline.awaiting_terminal().any(|at| at == grant.version.0);
                    let clock = match (grant.terminal, pending) {
                        (Some(_), true) => Some(ready.kind.terminal_clock(&record, index)?),
                        _ => None,
                    };
                    frames.push(ShardFrame { version: grant.version, record: log_record(record)? });
                    // A timed write's receipt is its terminal's, at the version after its original.
                    let receipt_at = match (grant.terminal, clock) {
                        (Some(terminal), Some(clock)) => {
                            timed = Some((grant.version, clock));
                            terminal
                        }
                        (terminal, _) => {
                            released.extend(terminal);
                            grant.version
                        }
                    };
                    Planned::Frame { version: receipt_at, _admission: admission }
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
                    return Err(Anomaly::fault("rtdb/transaction-order", "A decision asked for reads after its read rounds ended"));
                }
                Err(error) => {
                    released.push(grant.version);
                    released.extend(grant.terminal);
                    Planned::Reply(Err(error))
                }
            });
        }
        Ok((frames, released, timed, admit_before))
    }

    /// Admission (§3 step 2): the request is this shard's to run, and its bytes fit the shard's own `U`.
    fn admit(&self, request: &Transact) -> Result<Admission> {
        if request.validates_only() {
            return Err(Anomaly::unsupported(SHARD_UNSUPPORTED, "A shard writer runs no validation; it answers at a read"));
        }
        self.route(request)?;
        let head = self.pipeline.durable().head();
        let max_l0 = request.tables().iter().map(|table| head.catalog.l0_count(table)).max().unwrap_or(0);
        self.unpublished.admit(request.admission_bytes()?, max_l0)
    }

    /// Admission of one request ready to decide: [`ShardWriter::admit`], a granted serving write's grant current, and
    /// a funded request's funding verified at the head. Returns the request's admission, the floor of its grant (a
    /// managed appointment's receiver time is one, as it was of today's decision), and its verified funding.
    async fn admit_ready(&self, ready: &Ready<'_>) -> Result<(Admission, Timestamp, Option<FundingInput>)> {
        let mut admission = self.admit(&ready.transact)?;
        let floor = (self.clock)();
        ready.kind.check_grant(floor)?;
        match &ready.kind {
            Kind::Funded(entry) => {
                let funding = self.verify_funding(&ready.transact, entry, &mut admission).await?;
                Ok((admission, floor.max(funding.receiver_time().unwrap_or(Timestamp::MIN)), Some(funding)))
            }
            _ => Ok((admission, floor, None)),
        }
    }

    /// Routes by the request's anchor place (§3 step 1): a place another shard owns is refused `Moved` with the
    /// placement map's version, and so is any operation but row work on a shard other than home. The anchor is not
    /// trusted for the rows: a row at a place another shard owns is refused [`SHARD_MISROUTED`](super::SHARD_MISROUTED).
    fn route(&self, request: &Transact) -> Result<()> {
        let placement = self.head().meta.shard_placement();
        let owner = placement.owner(request.anchor);
        if owner.shard != self.shard {
            return Err(moved(placement.version(), owner.shard));
        }
        if self.shard != ShardId::HOME && home_only(request) {
            return Err(moved(placement.version(), ShardId::HOME));
        }
        if let Some(place) = misplaced_row(request, self.head(), self.shard) {
            return Err(misrouted(placement.version(), placement.owner(place).shard));
        }
        Ok(())
    }

    /// Takes `epoch`, the epoch a fence of this writer's own stream gave it, and hands it to every reader of this writer
    /// at once, so none reads under the fenced one (V9).
    fn hold_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
        self.progress.hold_epoch(epoch);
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
        match &global.record {
            // A head carried over from an earlier writer of this shard may hold the `Place` at `v` already, above the
            // records it was handed over with: it folds once (SHARD-v1 §9 step 3), as `exact::fold_global` does.
            Record::Shard(ShardRecord::Place { .. })
                if global.version.0 <= self.pipeline.durable().head().meta.shard_placement().version() => {}
            Record::Shard(ShardRecord::Place { places, shard, epoch }) => {
                self.pipeline.withdraw();
                self.pipeline.durable_mut().fold_place(place_effect(places, *shard, *epoch, global.version.0), self.shard)?;
                self.pipeline.withdraw();
            }
            // Stage 2: the prepared database, where a shard's stream lives and the version lease (SHARD-v1 §9, V7), which
            // every shard's placement map holds, as every replay of home's log folds them.
            Record::Shard(stage_2 @ (ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. })) => {
                self.pipeline.fold_control(rtdb_tx::replay::stage_2_effect(stage_2, global.version)?)?;
            }
            Record::Restored { .. } => self.apply_restored(global.version, &global.record).await?,
            Record::CensusRegister { previous, declaration, census } => {
                let durable = self.pipeline.durable();
                let census = durable.head().load_edited_census(*previous, declaration, census, Some(self.shard)).await?;
                self.rebase(durable.head().clone().with_edited_census(global.version.0, census))?;
            }
            Record::LineageMask { erases, revocations, census } => {
                let head = self.pipeline.durable().head();
                let census = head.load_lineage_mask_census(census, self.shard).await?;
                self.rebase(head.clone().with_folded_lineage_mask(erases, revocations, census))?;
            }
            Record::Tx { payload, .. } => {
                if let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)? {
                    let time = tx.receipt().system_time;
                    let commit_ts = tx.commit_ts();
                    for effect in tx.effects() {
                        if let Effect::Meta(change) = effect
                            && change.addressed_table().is_none()
                        {
                            self.pipeline.fold_global(change.clone(), global.version.0, time, commit_ts)?;
                        }
                    }
                    // A table's placement class reaches every shard here (SHARD-v1 V6, §7), before any later version:
                    // the shard keys and routes the table's rows by it from its next decision on.
                    let placements = tx.declared_placements();
                    if !placements.is_empty() {
                        self.rebase(self.pipeline.durable().head().with_declared_placements(&placements)?)?;
                    }
                }
            }
            _ => {}
        }
        self.globals_through = global.version;
        Ok(())
    }

    /// The shard's `U` counts its live index once a batch is in it.
    /// Its fresh reads see the head it applied, and the serving layer the state it applied there.
    /// The frames of its own stream that fold no batch, a global record on home's stream or a root's publication, move
    /// the head too: the stream holds them, so the one reader rule's round finds the head at them.
    fn settle_live(&self) {
        let durable = self.pipeline.durable();
        self.unpublished.set_live(durable.head().live().live_batch_bytes());
        let applied = Version(durable.cut().basis.position()).max(self.last_frame.map_or(Version(0), |(version, _)| version));
        self.progress.publish(durable.head(), applied);
    }
}

/// The transaction record the committed frame at `version` of a shard's own stream folds, and the version it folds at:
/// a transaction or a timed write's terminal at the frame's own version, and a cross-shard share at its slot's
/// (SHARD-v1 §6), the transaction's one serialization point on every participant. `None` for a record that folds no
/// transaction: a slot, a coordinator's settle and a void fold nothing. A share writes the transaction's receipt row only
/// where `own`, by `head`'s placement map, owns the transaction's anchor ([`rtdb_tx::log_entry::share_for`]).
pub(super) fn stream_record(version: Version, record: &Record, head: &HeadState, own: ShardId) -> Result<Option<(Version, TransactionRecord)>> {
    Ok(match record {
        Record::Tx { payload, .. } => Some((version, TransactionRecord::decode(payload)?)),
        Record::Settle { tx } => Some((version, TransactionRecord::Settle { tx: tx.0 })),
        Record::Refuse { tx } => Some((version, TransactionRecord::Refuse { tx: tx.0 })),
        Record::Shard(ShardRecord::Apply { slot, share }) => Some((Version(*slot), rtdb_tx::log_entry::share_for(share, head, own)?)),
        _ => None,
    })
}

/// The first place a row of a placed table that `request` writes lies at and `shard` does not own by `head`'s
/// placement map (SHARD-v1 §3, §7): a put at its locality value's place, a delete or an erase by `_id` of a table
/// placed by `_id` at its id's place, a placed delete or erase at its locality value's place, and an erase by iid at its iid's
/// prefix. A row whose place the request does not name is left to the decision: a locality cell the decision fills in,
/// and a delete or an erase by `_id` alone of a table placed by another column, which the decision keys only where a
/// put of the same request named its place, and otherwise refuses. A row of a home table is not checked: in stage 1 a
/// row of a table no `PLACE BY` places lies where its request's anchor routes it.
fn misplaced_row(request: &Transact, head: &HeadState, shard: ShardId) -> Option<Place> {
    let placement = head.meta.shard_placement();
    row_places(request, head).into_iter().find(|place| placement.owner(*place).shard != shard)
}

/// The place of each row of a placed table `request` writes whose place it names, by `head`'s lineage keys and table
/// classes ([`misplaced_row`] says which rows): the places a cross-shard transaction takes its slots by (SHARD-v1 §6.1).
fn row_places(request: &Transact, head: &HeadState) -> Vec<Place> {
    let keys = head.snapshot.lineage_keys();
    let rows_of = |table: &TableRef| rtdb_keys::lineage::RowIids::new(keys.table(table), head.snapshot.placement(table).clone());
    let prefix_of = |iid: &rtdb_value::id::Iid| {
        let mut prefix = [0; 4];
        prefix.copy_from_slice(&iid.0[..4]);
        Place::At(prefix)
    };
    let mut places = Vec::new();
    for op in request.ops.iter().chain(&request.otherwise) {
        match op {
            Op::Put { table, rows, .. } => {
                let iids = rows_of(table);
                if iids.class().is_home() {
                    continue;
                }
                for row in rows {
                    let locality = match iids.locality_column() {
                        None => Some(row.id.clone()),
                        Some(column) => match row.cells.get(column) {
                            Some(Cell::Value(value)) => value.entity_id().ok(),
                            _ => None,
                        },
                    };
                    places.extend(locality.map(|locality| iids.place(&locality)));
                }
            }
            Op::Delete { table, ids, .. } | Op::Erase { table, ids, .. } => {
                let iids = rows_of(table);
                if iids.class().column() == Some("_id") {
                    places.extend(ids.iter().map(|id| iids.place(id)));
                }
            }
            Op::ErasePlaced { table, rows, .. } => {
                let iids = rows_of(table);
                if !iids.class().is_home() {
                    places.extend(rows.iter().map(|row| iids.place(&row.locality)));
                }
            }
            Op::DeletePlaced { table, rows, .. } => {
                let iids = rows_of(table);
                if !iids.class().is_home() {
                    places.extend(rows.iter().filter_map(|row| iids.of(&row.id, Some(&row.locality))).map(|iid| prefix_of(&iid)));
                }
            }
            Op::EraseIids { table, iids } => {
                if !head.snapshot.placement(table).is_home() {
                    places.extend(iids.iter().map(prefix_of));
                }
            }
            _ => {}
        }
    }
    places
}

/// Whether `request` does anything but row work: a definition, custody, a store, a source, an adapter submission or a
/// branch. Home owns all of it.
pub(super) fn home_only(request: &Transact) -> bool {
    request.ops.iter().chain(&request.otherwise).any(|op| {
        !matches!(op, Op::Put { .. } | Op::Delete { .. } | Op::DeletePlaced { .. } | Op::Erase { .. } | Op::ErasePlaced { .. } | Op::EraseIids { .. })
    })
}

/// Whether home's own `request` may write a global record of the visible class (V6): anything but puts and deletes,
/// since an erase masks.
fn may_gate(request: &Transact) -> bool {
    request.ops.iter().chain(&request.otherwise).any(|op| !matches!(op, Op::Put { .. } | Op::Delete { .. } | Op::DeletePlaced { .. }))
}
