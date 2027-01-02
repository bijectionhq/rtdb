//! The writer actor's speculative head (`RECONCILED.md` §3.4).
//!
//! Execution never waits for durability; only replies do. The writer decides each request against
//! a speculative head: the durable head with every staged write decided but not yet acknowledged
//! on top. When the log acknowledges a position, every decision through it becomes durable and
//! its receipt is released.
//! If the writer discards the suffix, it reports withdrawal for decisions definitely absent from the log and an unknown outcome for appends that may have landed.

use rtdb_value::error::public;
use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::{Arc, Weak};

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{live::StagedWrite, history::DbHead, persisted::{FootprintIndex, ReadFootprint, ReadKey, ReadSet, prefetch, prefetch_from, try_prefetch_live, try_prefetch_live_from}};
use rtdb_store::register::Db;
use rtdb_catalog::{Admission, StagingRoom};
use rtdb_unit_store::cache::BufferPool;
use rtdb_budget::memory::MemoryBudget;
use rtdb_domain::claim::evidence::ClaimVerifier;
use rtdb_tx::{decide::{DecisionContext, Dispatched, WriteContext, dispatch_request, read_keys as dispatch_read_keys}, replay::{Committed,
    StagedBatch, StagedFrame}, request::{PublicationDecision, Request}, transact::{Frame, HeadState, PreparedAppend, ResolvedTransact,
    WriteAuthority, GuardedWrite, TransactState}};
use rtdb_tx_contract::identity::TxKey;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_storage_encoding::coord::{Cut as Basis, SpeculativeGeneration, TimedCut as Cut, Version};
use rtdb_value::{error::{Anomaly, ConflictKind, Kind, OutcomeEffect, Result}, timestamp::Timestamp};

use crate::submitted as pipeline;
type Append = crate::submitted::Append<HeadDecision>;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adoption;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod applied;
mod candidate;
mod conflict_window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod durable;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod promotion;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod speculation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod speculation_w33_step;

pub(crate) use self::candidate::{HeadDecision, UnpublishedDecision};
pub(crate) use self::conflict_window::SnapshotMark;
use self::conflict_window::{ConflictWindow, WindowPremise};

/// The outcome of dispatching a request at the writer's exact predecessor.
pub(crate) enum SpeculationDecision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the durable head.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and receipts nothing.
    NotYet { retry_after: std::time::Duration },
    /// An unpublished candidate. Dropping it leaves the speculative prefix intact.
    Append(UnpublishedDecision),
    /// The trie-catalog decision for a [`Request::Publication`].
    Publication(PublicationDecision),
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

/// Only plain decisions made without replay or deadline evidence can construct this value.
pub(crate) struct PreResolved {
    pub(crate) mark: SnapshotMark,
    keys: BTreeSet<ReadKey>,
    context: ResolverContext,
    append: Box<rtdb_tx::transact::RebindableAppend>,
}

impl PreResolved {
    pub(crate) fn tables(&self) -> &[rtdb_storage_encoding::id::TableRef] { self.append.tables() }

    pub(crate) fn admission_bytes(&self, request: &GuardedWrite) -> Option<u64> {
        self.append.admission_bytes(request)
    }

    pub(crate) fn is_parallel_adapter_eligible(&self) -> bool {
        self.append.is_parallel_adapter_eligible()
    }

    pub(crate) fn footprint(&self) -> &ReadFootprint { self.append.footprint() }

    pub(crate) fn write(&self) -> &StagedWrite { self.append.write() }

    pub(crate) fn into_append(self) -> Box<rtdb_tx::transact::RebindableAppend> { self.append }
}

struct ResolverContext {
    features: &'static [&'static str],
    authority: Option<[u8; 32]>,
    visibility: Option<rtdb_domain::scope::DecisionScope>,
    epoch: rtdb_storage_encoding::coord::WriterEpoch,
    retention: std::time::Duration,
    erasure_bound: std::time::Duration,
}

impl ResolverContext {
    fn matches(&self, write: WriteContext<'_>, epoch: rtdb_storage_encoding::coord::WriterEpoch, durable: &TransactState) -> bool {
        let same_authority = self.authority == write.authority.map(|scope| scope.receipt_namespace);
        speculation_step::resolver_context_matches(
            self.features == write.features,
            self.epoch == epoch,
            same_authority,
            self.visibility.as_ref() == write.visibility,
            self.retention == durable.adapter_receipt_retention(),
            self.erasure_bound == durable.legal_erasure_bound(),
        )
    }
}

/// Passive: the speculative head as the writer last published it, shared by typed reads and callers prefetching writes.
/// Both read on the caller's task.
pub(crate) struct DecisionSnapshot {
    pub(crate) mark: SnapshotMark,
    head: HeadState,
    durable: HeadState,
    /// Only the live head owns this generation's strong reference.
    live: Weak<()>,
    memory: Arc<MemoryBudget>,
    adapter_receipt_retention: std::time::Duration,
    legal_erasure_bound: std::time::Duration,
}

impl DecisionSnapshot {
    pub(crate) fn head(&self) -> &HeadState { &self.head }

    pub(crate) fn acknowledged_cut(&self) -> Cut { self.durable.cut() }

    pub(crate) fn acknowledged_meta(&self) -> &DbHead { &self.durable.meta }

    pub(crate) fn is_live(&self) -> bool { speculation_step::snapshot_is_live(self.live.strong_count()) }

    pub(crate) async fn receipt_reads(
        &self, request: &GuardedWrite, authority: Option<WriteAuthority>, buffers: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<ReadSet> {
        if speculation_step::receipt_reads_expired(request.key.expired(self.durable.meta.effective_retry_floor())) {
            return Ok(ReadSet::empty(self.durable.cut()));
        }
        let namespace = authority.map(|scope| scope.receipt_namespace);
        let key = TransactState::anchored_receipt_read_key(&request.key, namespace, request.anchor);
        let keys = BTreeSet::from([key]);
        match try_prefetch_live(&self.durable, buffers, &keys, ReadSet::from(self.durable.cut()), admission)? {
            Ok(reads) => Ok(reads),
            Err(basis) => prefetch(&self.durable, buffers, &keys, basis, admission).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_preresolved(
        &self, prepared: PreparedAppend, request: &Arc<GuardedWrite>, reads: &ReadSet, keys: BTreeSet<ReadKey>,
        features: &'static [&'static str], authority: Option<WriteAuthority>,
        visibility: Option<&rtdb_domain::scope::DecisionScope>, epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
    ) -> Result<Option<PreResolved>> {
        if epoch.is_none() {
            return Ok(None);
        }
        let Some(epoch) = epoch else { return Ok(None) };
        let Some(append) = prepared.into_rebindable(request, &self.head, reads)? else { return Ok(None) };
        Ok(Some(PreResolved {
            mark: self.mark, keys, append: Box::new(append),
            context: ResolverContext {
                features, epoch, visibility: visibility.cloned(),
                authority: authority.map(|scope| scope.receipt_namespace),
                retention: self.adapter_receipt_retention, erasure_bound: self.legal_erasure_bound,
            },
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn prefetch_write_context<'a>(
        &'a self, cut: Cut, features: &'static [&'static str], claims: &'a (dyn ClaimVerifier + Sync),
        authority: Option<WriteAuthority>, visibility: Option<&'a rtdb_domain::scope::DecisionScope>,
        epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
        replays: Option<&'a rtdb_tx::transact::answer_replay::AnswerReplays>,
    ) -> Result<DecisionContext<'a>> {
        let mut write = WriteContext::new(features, claims, authority).with_visibility(visibility);
        if let Some(replays) = replays { write = write.with_answer_replays(replays); }
        if let Some(epoch) = epoch { write = write.with_counter_epoch(epoch); }
        write.adapter_receipt_retention = self.adapter_receipt_retention;
        write.legal_erasure_bound = self.legal_erasure_bound;
        let moment = Timestamp(speculation_step::prefetch_census_moment(cut.system_time.0, self.head.meta.census_fold().moment_time().0));
        let pos = speculation_step::prefetch_frame_position(self.mark.position)
            .ok_or_else(|| order_error("Prefetch frame position overflow"))?;
        let frame = Frame::at(Version(pos)).with_census_moment(moment);
        Ok(DecisionContext::for_write(frame, cut.system_time, write))
    }


    #[allow(clippy::too_many_arguments)]
    fn dispatch_prefetch_round(
        &self, kernel: &Request, reads: &ReadSet, cut: Cut, features: &'static [&'static str],
        claims: &(dyn ClaimVerifier + Sync), authority: Option<WriteAuthority>,
        visibility: Option<&rtdb_domain::scope::DecisionScope>, epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>,
        replays: Option<&rtdb_tx::transact::answer_replay::AnswerReplays>,
    ) -> Result<Option<Dispatched>> {
        let context = self.prefetch_write_context(cut, features, claims, authority, visibility, epoch, replays)?;
        match dispatch_request(&self.head, &self.memory, reads, kernel, context) {
            Err(error) if error.code == rtdb_tx::errors::ERASE_UNWITNESSED
                || error.code == rtdb_tx::errors::ERASE_STAMP_PENDING => Ok(None),
            dispatched => dispatched.map(Some),
        }
    }

    /// Resolve on the caller's task and retain the evidence even when the decision needs fresh dispatch.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prefetch(
        &self, request: &Arc<GuardedWrite>, features: &'static [&'static str], claims: &(dyn ClaimVerifier + Sync),
        authority: Option<WriteAuthority>, visibility: Option<&rtdb_domain::scope::DecisionScope>,
        epoch: Option<rtdb_storage_encoding::coord::WriterEpoch>, buffers: &Arc<BufferPool>,
        admission: &mut Admission, repair: Option<(ReadSet, BTreeSet<ReadKey>)>,
    ) -> Result<(ReadSet, Option<PreResolved>)> {
        let cut = self.head.cut();
        if request.key.expired(self.durable.meta.effective_retry_floor()) { return Ok((ReadSet::empty(cut), None)); }
        let kernel = Request::Write(Arc::clone(request));
        let valid_from = rtdb_tx::decide::read_valid_from(&self.head, &kernel);
        let mut keys = dispatch_read_keys(&self.head, &kernel, authority)?;
        let mut reads = self.first_reads(&keys, usable_repair(repair, valid_from), valid_from, buffers, admission).await?;
        let mut replays = self.answer_replays(request)?;
        let prepared = loop {
            let answers = replays.as_ref().map(|(answers, _)| answers);
            let more = match self.dispatch_prefetch_round(&kernel, &reads, cut, features, claims, authority, visibility, epoch, answers)? {
                Some(Dispatched::NeedReads(more)) => more,
                Some(Dispatched::Decided(prepared)) => break prepared,
                None | Some(Dispatched::Answered(_) | Dispatched::NotYet { .. } | Dispatched::Publication(_)) => return Ok((reads, None)),
            };
            if let Some((answers, replay_admission)) = &mut replays {
                answers.read_pending(buffers, replay_admission).await?;
            }
            reads = match try_prefetch_live_from(&self.head, buffers, &more, reads, valid_from, admission)? {
                Ok(reads) => reads,
                Err(basis) => prefetch_from(&self.head, buffers, &more, basis, valid_from, admission).await?,
            };
            retain_round_keys(&mut keys, more);
        };
        let resolved = self.build_preresolved(prepared, request, &reads, keys, features, authority, visibility, epoch)?;
        Ok((reads, resolved))
    }

    /// Only an adapter's write needs an answer cache and its admission across rounds.
    fn answer_replays(&self, request: &GuardedWrite) -> Result<Option<(rtdb_tx::transact::answer_replay::AnswerReplays, Admission)>> {
        if request.adapter.is_none() { return Ok(None); }
        let admission = Admission::read(&self.memory)?;
        Ok(Some((rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.memory), admission)))
    }

    /// Reads the first round of `keys`. An earlier preparation leaves only the keys that it misses, or that changed since.
    async fn first_reads(
        &self, keys: &BTreeSet<ReadKey>, repair: Option<(ReadSet, BTreeSet<ReadKey>)>, valid_from: Timestamp,
        buffers: &Arc<BufferPool>, admission: &mut Admission,
    ) -> Result<ReadSet> {
        let cut = self.head.cut();
        let Some((prior, mut missing)) = repair else {
            tracing::debug!(target: "rtdb::writer::commit", full_preparations = 1u64);
            return match try_prefetch_live_from(&self.head, buffers, keys, ReadSet::from(cut), valid_from, admission)? {
                Ok(reads) => Ok(reads),
                Err(basis) => prefetch_from(&self.head, buffers, keys, basis, valid_from, admission).await,
            };
        };
        missing.extend(keys.iter().filter(|key| !prior.contains(key)).cloned());
        let fresh = match try_prefetch_live_from(&self.head, buffers, &missing, ReadSet::from(cut), valid_from, admission)? {
            Ok(reads) => reads,
            Err(basis) => prefetch_from(&self.head, buffers, &missing, basis, valid_from, admission).await?,
        };
        tracing::debug!(target: "rtdb::writer::commit", repaired_preparations = 1u64);
        prior.rebase(cut, fresh)
    }
}

/// The prior reads and the keys that they miss, where they reach as far back in valid time as the request does.
fn usable_repair(repair: Option<(ReadSet, BTreeSet<ReadKey>)>, valid_from: Timestamp) -> Option<(ReadSet, BTreeSet<ReadKey>)> {
    repair.filter(|(prior, _)| prior.covers_valid_from(valid_from))
}

/// Whether nothing that was decided after `from`, and nothing in the wave, wrote what `reads` read, except the own receipt.
fn undisturbed(
    reads: &ReadSet, decided: &FootprintIndex, from: u64, wave: &FootprintIndex, receipt: rtdb_storage_encoding::id::Iid,
) -> bool {
    decided.reads_disjoint_after(reads, from, Some(receipt)) && wave.reads_disjoint_after(reads, 0, Some(receipt))
}

/// Whether `request` is a write that asks for a verdict alone.
fn validates_only(request: &Request) -> bool {
    matches!(request, Request::Write(write) if write.validates_only())
}

/// The append that a transaction's dispatch prepared, or the answer that stands without one.
fn prepared_or_answer(dispatched: Dispatched) -> Result<ControlFlow<SpeculationDecision, PreparedAppend>> {
    Ok(match dispatched {
        Dispatched::Decided(prepared) => ControlFlow::Continue(prepared),
        Dispatched::Answered(receipt) => ControlFlow::Break(SpeculationDecision::Answer(receipt)),
        Dispatched::NotYet { retry_after } => ControlFlow::Break(SpeculationDecision::NotYet { retry_after }),
        Dispatched::NeedReads(keys) => ControlFlow::Break(SpeculationDecision::NeedReads(keys)),
        Dispatched::Publication(_) => return Err(order_error("Transaction dispatch produced a publication")),
    })
}

/// Keep the entire first non-empty round, then move later keys into it.
fn retain_round_keys(keys: &mut BTreeSet<ReadKey>, more: BTreeSet<ReadKey>) {
    if let Some(pending) = speculation_step::install_round(keys.is_empty(), keys, more) {
        keys.extend(pending);
    }
}

type PendingQueue = order::Queue<StagedBatch, Arc<DbHead>>;
type InFlight = order::Pending<StagedBatch, Arc<DbHead>>;

impl InFlight {
    fn opening(&self) -> applied::Opening<'_> {
        let (tx, write) = (self.batch.transaction(), self.write());
        (write.predecessor(), write.tx_key(), tx.receipt(), tx.receipt_namespace())
    }

    fn write(&self) -> &Arc<StagedWrite> { self.batch.write() }
}

/// The writer actor's transient speculative head over the durable [`TransactState`].
pub struct SpeculativeHead {
    durable: TransactState,
    /// The pending queue owns the retry slots, writes, metadata and cuts.
    in_flight: PendingQueue,
    /// The sliding conflict window spans both sides of the acknowledgement boundary.
    conflicts: ConflictWindow,
    max_in_flight: usize,
    /// The erases of the database's lineage chain, which every head a decision reads applies.
    erasures: Arc<LineageErasures>,
    /// A read of the acknowledged prefix, independent of any staged writes.
    /// The physical image, masks and witness can change even at the same cut.
    durable_view: std::sync::OnceLock<HeadState>,
    /// Complete snapshots at the ends of the binary decomposition of the in-flight prefix.
    /// Each layer shares its predecessors and is merged only at the next power-of-two boundary.
    speculative_cache: std::sync::Mutex<Vec<(usize, HeadState)>>,
}

impl SpeculativeHead {
    /// `durable` is the folded state through the log's committed end, and `erasures` the lineage chain's erases as its
    /// database last read them. `max_in_flight` bounds the speculative suffix.
    pub fn new(
        durable: TransactState, erasures: Arc<LineageErasures>, max_in_flight: usize, entropy: &dyn bijection_effects::Entropy,
    ) -> Result<Self> {
        let incarnation = rtdb_effects::entropy::uuid_from(entropy).map_err(|_| rtdb_value::errors::entropy_failed())?;
        Ok(Self {
            durable,
            in_flight: order::Queue::new(),
            conflicts: ConflictWindow::new(incarnation),
            max_in_flight: speculation_step::effective_max_in_flight(max_in_flight),
            erasures,
            durable_view: std::sync::OnceLock::new(),
            speculative_cache: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn invalidate_speculative_cache(&mut self) {
        self.durable_view.take();
        self.speculative_cache.get_mut().unwrap_or_else(|e| e.into_inner()).clear();
    }

    /// Reads every later decision under `erasures`, the lineage chain's erases as its database last read them.
    pub fn set_lineage_erasures(&mut self, erasures: Arc<LineageErasures>) {
        if speculation_step::lineage_erasures_changed(Arc::ptr_eq(&self.erasures, &erasures)) {
            self.erasures = erasures;
            self.next_generation();
        }
    }

    /// The masks that the next decision reads under.
    pub(crate) fn lineage_erasures(&self) -> &LineageErasures { &self.erasures }

    /// Ends every [`DecisionSnapshot`] taken so far: a read set prefetched at one is read again at the writer's head.
    pub(crate) fn next_generation(&mut self) {
        self.conflicts.next_generation();
        self.invalidate_speculative_cache();
    }

    pub(crate) fn generation(&self) -> SpeculativeGeneration { self.conflicts.generation() }

    /// The head as a caller may prefetch at it: the speculative head, its position and generation.
    pub(crate) fn decision_snapshot(&self) -> Result<DecisionSnapshot> {
        Ok(DecisionSnapshot {
            mark: SnapshotMark { generation: self.conflicts.generation(), position: self.predecessor().basis.position() },
            head: self.speculative()?,
            durable: self.durable.head().clone(),
            live: self.conflicts.live_token(),
            memory: Arc::clone(self.durable.memory()),
            adapter_receipt_retention: self.durable.adapter_receipt_retention(),
            legal_erasure_bound: self.durable.legal_erasure_bound(),
        })
    }

    /// The footprints and events of the same contiguous decisions, including recently acknowledged ones.
    pub(crate) fn staged_since(&self, mark: SnapshotMark) -> Option<(Vec<&ReadFootprint>, Vec<&StagedWrite>)> {
        self.conflicts.retained_interval(mark, self.predecessor().basis.position())
    }

    /// Validate through the predecessor even when a receipt scan will stop at the durable cut.
    pub(crate) fn positioned_writes_since(&self, mark: SnapshotMark) -> Option<impl ExactSizeIterator<Item = (u64, &StagedWrite)>> {
        let history = self.conflicts.retained_range(mark, self.decided_through())?;
        Some(history.map(|entry| (entry.footprint.position(), entry.write.as_ref())))
    }

    /// Advance receipt evidence only through the durable part of the retained decision history.
    /// A snapshot can include staged positions beyond either end of this interval.
    pub(crate) fn advance_receipts(
        &self, generation: SpeculativeGeneration, reads: ReadSet, admission: &mut Admission,
    ) -> Result<Option<ReadSet>> {
        self.conflicts.advance_receipts_through(
            generation,
            self.durable.cut(),
            self.durable.head().snapshot().lineage_erasures(),
            reads,
            admission,
        )
    }

    /// The acknowledged state. Reads and `TxStatus` use only this.
    pub fn durable(&self) -> &TransactState { &self.durable }

    /// The log position of the acknowledged state's cut, which a publication moves only forward ([`durable::forward`]).
    pub(crate) fn durable_position(&self) -> u64 { self.durable.cut().basis.position() }

    /// Replaces the physical representation of the acknowledged prefix at exactly the cut already folded.
    pub(crate) fn rebase_acknowledged(&mut self, head: HeadState) -> Result<()> {
        self.invalidate_speculative_cache();
        self.durable.rebase(head)
    }

    /// A witness advances the clock lower bound without changing the rows read at a snapshot.
    pub(crate) fn fold_witness(&mut self, lo: Timestamp) -> Result<()> {
        self.invalidate_speculative_cache();
        self.durable.fold_control(|meta| Ok(meta.witnessed(lo)))?;
        self.update_staged_meta(|meta| Ok(Arc::new(meta.witnessed(lo))))
    }

    /// The metadata the next decision resolves over: the last staged decision's while writes are in flight,
    /// or the durable head's while nothing is staged.
    pub fn meta(&self) -> &DbHead {
        self.predecessor_meta()
    }

    fn predecessor_meta(&self) -> &Arc<DbHead> {
        self.in_flight.entries().back().map_or(&*self.durable.head().meta, |last| &last.meta)
    }

    /// Folds what a control frame carries ([`rtdb_tx::transact::TransactState::fold_control`]) into the durable head
    /// and into the metadata every staged decision publishes.
    pub fn fold_control(&mut self, fold: impl Fn(&DbHead) -> Result<DbHead>) -> Result<()> {
        self.next_generation();
        self.durable.fold_control(&fold)?;
        self.update_staged_meta(|meta| fold(meta.as_ref()).map(Arc::new))
    }

    fn update_staged_meta(&mut self, update: impl Fn(&Arc<DbHead>) -> Result<Arc<DbHead>>) -> Result<()> {
        for i in 0..self.in_flight() {
            let (_, meta) = self.in_flight.edit(i);
            *meta = update(meta)?;
        }
        Ok(())
    }

    /// The highest position decided.
    pub(crate) fn decided_through(&self) -> u64 {
        self.predecessor().basis.position()
    }

    /// The cut the next decision reads its predecessor from.
    pub(crate) fn predecessor(&self) -> Cut {
        self.in_flight.last_decided(self.durable.cut())
    }

    /// The time every next grant is strictly after. It covers the erases the lineage chain issued, whose stamps are
    /// another database's keeper ceilings: this database's own clock may still read below them.
    pub(crate) fn grant_predecessor_time(&self) -> Option<Timestamp> {
        self.durable.head().meta.grant_predecessor(self.predecessor().predecessor_time(), self.erasures.latest_inherited())
    }

    fn require_after_decided(&self, position: u64) -> Result<()> {
        if !speculation_step::require_after_decided_valid(position, self.decided_through()) {
            return Err(order_error("A reserved position must follow every position the writer decided"));
        }
        Ok(())
    }

    pub(crate) fn in_flight(&self) -> usize { self.in_flight.entries().len() }

    pub(crate) fn max_in_flight(&self) -> usize { self.max_in_flight }

    pub(crate) fn footprint_index(&self) -> &FootprintIndex { self.conflicts.footprint_index() }

    pub(crate) fn has_retained_range(&self, mark: SnapshotMark, through: u64) -> bool {
        self.conflicts.has_retained_range(mark, through)
    }

    /// The head a decision of `request` reads at.
    pub fn read_head(&self, request: &GuardedWrite) -> Result<HeadState> {
        if speculation_step::read_head_uses_durable(request.validates_only()) { self.durable_read() } else { self.speculative() }
    }

    fn root(&self) -> HeadState {
        self.durable.head().with_lineage_erasures(Arc::clone(&self.erasures))
    }

    fn durable_read(&self) -> Result<HeadState> {
        if let Some(head) = self.durable_view.get() { return Ok(head.clone()); }
        let root = self.root();
        let head = rtdb_fold_persisted::read::read(&root, None, root.cut())?.into_head()
            .with_applied_version(root.applied_version());
        Ok(self.durable_view.get_or_init(|| head).clone())
    }

    fn prune_speculative_prefixes(prefixes: &mut Vec<(usize, HeadState)>, len: usize) {
        while let Some(&(p, _)) = prefixes.last() {
            if speculation_step::speculative_prefix_fits(p, len, p & p.wrapping_neg()) { break; }
            prefixes.pop();
        }
    }

    /// The longest prefix of the staged writes whose head is known, and that head.
    fn staged_prefix(&self, prefixes: &[(usize, HeadState)]) -> (usize, HeadState) {
        match prefixes.last() {
            Some((length, head)) => (*length, head.clone()),
            None => (0, self.root()),
        }
    }

    fn speculative(&self) -> Result<HeadState> {
        let Some(last) = self.in_flight.entries().back() else { return self.durable_read() };
        let len = self.in_flight();
        let mut prefixes = self.speculative_cache.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::prune_speculative_prefixes(&mut prefixes, len);
        let (start, root) = self.staged_prefix(&prefixes);
        if start == len { return Ok(root); }
        let staged = self.in_flight.entries().range(start..).map(|decision| Arc::clone(decision.write())).collect::<Vec<_>>();
        let suffix = rtdb_fold_persisted::read::Suffix { writes: &staged, meta: &last.meta };
        let head = rtdb_fold_persisted::read::read(&root, Some(suffix), root.cut())?.into_head()
            .with_applied_version(root.applied_version());
        prefixes.push((len, head.clone()));
        Ok(head)
    }

    pub(crate) fn is_deciding(&self, key: &TxKey) -> bool {
        self.in_flight.is_deciding(key)
    }

    /// The head and first-round read keys for any closed [`Request`].
    pub fn read_keys_for(
        &self,
        request: &Request,
        authority: Option<WriteAuthority>,
    ) -> Result<(HeadState, BTreeSet<ReadKey>)> {
        let head = match request {
            Request::Write(write) => self.read_head(write)?,
            Request::Resolve(_) | Request::Router(_) | Request::RouterCalibration(_) => self.speculative()?,
            Request::Publication(_) => self.durable_read()?,
        };
        let keys = dispatch_read_keys(&head, request, authority)?;
        Ok((head, keys))
    }

    /// The transaction key of the newest staged write, or the durable head's while nothing is staged.
    pub(crate) fn tx_basis(&self) -> Option<rtdb_storage_encoding::position::TransactionKey> {
        self.in_flight.entries().back().map(|last| last.write().tx_key())
            .or_else(|| self.durable.head().snapshot().tx_basis())
    }

    fn preresolved_placement_ok(&self, resolved: &PreResolved, reads: &ReadSet, request: &GuardedWrite, staging_room: u64) -> bool {
        let meta = self.meta();
        let snapshot = self.durable.head().snapshot();
        let all_home = resolved.append.write().tables().keys().all(|table| snapshot.placement(table).is_home());
        let all_keys = resolved.keys.iter().all(|key| reads.contains(key));
        let has_publication = request.publication_live_until().is_some();
        speculation_step::parallel_placement_and_room_ok(
            meta.placed(),
            resolved.append.catalog_matches(meta),
            all_home,
            all_keys,
            resolved.append.write().retained_batch_bytes() <= staging_room,
            request.uses_erasure(),
            has_publication,
        )
    }

    fn parallel_preresolved_eligible(
        &self, resolved: &PreResolved, reads: &ReadSet, request: &GuardedWrite, write_ctx: WriteContext<'_>,
        epoch: rtdb_storage_encoding::coord::WriterEpoch, staging_room: u64,
    ) -> bool {
        let window = rtdb_tx::time_window::TimeWindow::of(request);
        let has_bounds = speculation_step::adapter_bounds_step(
            window.not_before.is_some(), request.window.not_before.is_some(), request.window.before.is_some(),
        );
        let first_ok = speculation_step::parallel_window_and_context_ok(
            resolved.is_parallel_adapter_eligible(),
            request.adapter.is_some(),
            has_bounds,
            request.retry_horizon().is_some(),
            resolved.context.matches(write_ctx, epoch, &self.durable),
            reads.cut().basis.position() == resolved.mark.position,
        );
        first_ok && self.preresolved_placement_ok(resolved, reads, request, staging_room)
    }

    /// The footprints of the decisions after `mark`, where these alone tell whether reads at `read_at` still stand.
    fn footprints_since(&self, mark: SnapshotMark, read_at: Cut) -> Option<&FootprintIndex> {
        let predecessor = self.predecessor();
        let history = self.conflicts.retained_range(mark, predecessor.basis.position())?;
        let index = self.conflicts.footprint_index();
        speculation_w33_step::history_stands(history.len(), read_at == predecessor, index.has_non_home_after(mark.position))
            .then_some(index)
    }

    fn parallel_receipt_iid(resolved: &PreResolved) -> Option<rtdb_storage_encoding::id::Iid> {
        let receipts_table = rtdb_fold_core::temporal::time_map::receipts_table_ref();
        resolved.append.write().tables().get(receipts_table)
            .and_then(|w| w.batch())
            .and_then(|b| b.header(0).ok())
            .map(|h| h.iid)
    }

    /// Validates whether `resolved` + `reads` is eligible for parallel order-rebinding alongside
    /// other strictly disjoint writes in the same wave. Returns `Some((identity, receipt_iid))` on pass.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn validate_preresolved_for_parallel(
        &self,
        resolved: &PreResolved,
        reads: &ReadSet,
        request: &GuardedWrite,
        write_ctx: WriteContext<'_>,
        epoch: rtdb_storage_encoding::coord::WriterEpoch,
        staging_room: u64,
        wave_identities: &BTreeSet<TxKey>,
        wave_footprints: &FootprintIndex,
    ) -> Option<(TxKey, rtdb_storage_encoding::id::Iid)> {
        if !self.parallel_preresolved_eligible(resolved, reads, request, write_ctx, epoch, staging_room) {
            return None;
        }
        let index = self.footprints_since(resolved.mark, reads.cut())?;
        let namespace = write_ctx.authority.map(|scope| scope.receipt_namespace);
        let identity = TxKey { namespace, key: request.key.clone() };
        let identity = speculation_step::wave_identity_step(
            self.is_deciding(&identity), wave_identities.contains(&identity), identity,
        )?;
        let receipt_iid = Self::parallel_receipt_iid(resolved)?;
        if !reads.receipts_match_only(request.anchor, namespace, request.key.as_bytes()) { return None; }
        undisturbed(reads, index, resolved.mark.position, wave_footprints, receipt_iid).then_some((identity, receipt_iid))
    }

    /// Sequentially folds census and advances `DbHead` for one payload produced by
    /// [`rtdb_tx::transact::RebindableAppend::rebind_adapter_parallel`].
    pub(crate) fn finalize_parallel_rebound(
        &self,
        identity: TxKey,
        frame: Frame,
        payload: rtdb_tx::transact::ReboundAppend,
        request: &GuardedWrite,
    ) -> Result<UnpublishedDecision> {
        self.require_append_room()?;
        self.require_after_decided(frame.position.0)?;
        let (prepared, footprint) = payload.finish_meta(self.meta())?.checked_after(&self.moved_over())?;
        self.unpublished(identity, frame, prepared, Some(footprint), Some(request))
    }

    fn serial_preresolved_eligible(
        &self, resolved: &PreResolved, reads: &ReadSet, request: &GuardedWrite, write: WriteContext<'_>,
        epoch: rtdb_storage_encoding::coord::WriterEpoch, staging_room: u64,
    ) -> bool {
        let window = rtdb_tx::time_window::TimeWindow::of(request);
        let allowed = speculation_step::rebind_window(
            request.adapter.is_some(), window.not_before.is_some(), window == rtdb_tx::time_window::TimeWindow::OPEN,
            request.window.not_before.is_some(), request.window.before.is_some(),
        );
        speculation_step::rebind_snapshot(
            resolved.context.matches(write, epoch, &self.durable), reads.cut().basis.position(), resolved.mark.position, allowed,
        ) && self.preresolved_placement_ok(resolved, reads, request, staging_room)
    }

    /// Validate every dependency against the retained suffix before consuming the provisional append.
    /// The caller has already checked the acknowledged retry ledger and excluded local turns.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn judge_preresolved(
        &self, resolved: PreResolved, reads: &mut ReadSet, request: &GuardedWrite, request_matched: bool,
        context: DecisionContext<'_>, epoch: rtdb_storage_encoding::coord::WriterEpoch, staging_room: u64,
    ) -> Result<Option<UnpublishedDecision>> {
        if !self.serial_preresolved_eligible(&resolved, reads, request, context.write, epoch, staging_room) {
            return Ok(None);
        }
        let namespace = context.write.authority.map(|scope| scope.receipt_namespace);
        let identity = TxKey { namespace, key: request.key.clone() };
        if !self.window_admits(&resolved, &identity, request, reads)? { return Ok(None); }
        self.require_append_room()?;
        self.require_after_decided(context.frame.position.0)?;
        self.rebind_candidate(*resolved.append, identity, reads, request, request_matched, context, staging_room)
    }

    /// Whether no write in flight has the key and nothing decided since the snapshot touches what the candidate read.
    fn window_admits(&self, resolved: &PreResolved, identity: &TxKey, request: &GuardedWrite, reads: &mut ReadSet) -> Result<bool> {
        let premise = WindowPremise {
            mark: resolved.mark,
            predecessor: self.predecessor(),
            identity,
            anchor: request.anchor,
            candidate_tables: resolved.append.write().tables(),
        };
        Ok(!self.is_deciding(identity) && self.conflicts.admit_conflict_window(&premise, reads)?)
    }

    /// Moves the candidate behind the current predecessor. `None` where the request has to be decided afresh.
    #[allow(clippy::too_many_arguments)]
    fn rebind_candidate(
        &self, append: rtdb_tx::transact::RebindableAppend, identity: TxKey, reads: &ReadSet, request: &GuardedWrite,
        request_matched: bool, context: DecisionContext<'_>, staging_room: u64,
    ) -> Result<Option<UnpublishedDecision>> {
        let Some(moved) = append.rebind_order(
            request, request_matched, reads, context.frame, context.now, self.predecessor(), self.meta(), self.tx_basis(),
            context.write.claims, self.durable.memory(),
        )? else { return Ok(None) };
        // The check reports the incident. The request is decided afresh where its moved record may not be appended.
        let checked = moved.checked_after(&self.moved_over()).map(|pair| (pair.0.write().retained_batch_bytes(), pair));
        let Some((prepared, footprint)) = speculation_step::checked_rebound_step(checked, staging_room) else { return Ok(None) };
        self.unpublished(identity, context.frame, prepared, Some(footprint), Some(request)).map(Some)
    }

    /// The head that a moved record is checked over: the last decision in flight. The check reads metadata and placements only,
    /// so the rows in flight are left out: a moved decision writes tables whose placement the durable rows state.
    fn moved_over(&self) -> HeadState {
        let durable = self.durable.head();
        HeadState::new(durable.snapshot().clone(), Arc::clone(durable.catalog()), Arc::clone(self.predecessor_meta()))
    }

    /// Dispatches any closed [`Request`] and prepares transaction decisions without advancing the head.
    pub(crate) fn decide_kernel(
        &self,
        request: &Request,
        reads: &ReadSet,
        mut context: DecisionContext<'_>,
        resident: Option<&HeadState>,
        staging_room: StagingRoom,
    ) -> Result<SpeculationDecision> {
        self.require_resident(request, resident)?;
        context.write.adapter_receipt_retention = self.durable.adapter_receipt_retention();
        context.write.legal_erasure_bound = self.durable.legal_erasure_bound();

        let Some(identity) = request_identity(request, context.write.authority)? else {
            return self.decide_publication(request, reads, context);
        };
        if self.is_deciding(&identity) {
            return Err(pending_error());
        }
        if validates_only(request) { return self.decide_validation(request, reads, context); }
        self.decide_append(identity, request, reads, context, resident, staging_room)
    }

    /// A router decision reads the head that its caller holds, which is the one after the last decision.
    fn require_resident(&self, request: &Request, resident: Option<&HeadState>) -> Result<()> {
        let router = matches!(request, Request::Router(_) | Request::RouterCalibration(_));
        let last = self.in_flight.entries().back().map(InFlight::cut);
        let at_last_cut = resident.map(|resident| last.unwrap_or_else(|| self.durable.cut()) == resident.cut());
        if !speculation_w33_step::resident_stands(router, at_last_cut) {
            return Err(order_error("A router decision requires its resident speculative head"));
        }
        Ok(())
    }

    fn decide_publication(&self, request: &Request, reads: &ReadSet, context: DecisionContext<'_>) -> Result<SpeculationDecision> {
        let head = self.durable_read()?;
        match dispatch_request(&head, self.durable.memory(), reads, request, context)? {
            Dispatched::Publication(decision) => Ok(SpeculationDecision::Publication(decision)),
            _ => Err(order_error("Publication dispatch produced a transaction")),
        }
    }

    /// Answers a write that only validates, at the durable head.
    fn decide_validation(&self, request: &Request, reads: &ReadSet, mut context: DecisionContext<'_>) -> Result<SpeculationDecision> {
        let position = self.durable.cut().frontier(self.durable.head().applied_version());
        context.frame = Frame::at(position);
        let head = self.durable_read()?;
        match dispatch_request(&head, self.durable.memory(), reads, request, context)? {
            Dispatched::Answered(receipt) => Ok(SpeculationDecision::Answer(receipt)),
            Dispatched::NotYet { retry_after } => Ok(SpeculationDecision::NotYet { retry_after }),
            Dispatched::NeedReads(keys) => Ok(SpeculationDecision::NeedReads(keys)),
            Dispatched::Decided(..) | Dispatched::Publication(_) => Err(order_error("A validation cannot append")),
        }
    }

    /// Decides over the speculative head, and prepares what the decision appends.
    fn decide_append(
        &self, identity: TxKey, request: &Request, reads: &ReadSet, context: DecisionContext<'_>,
        resident: Option<&HeadState>, staging_room: StagingRoom,
    ) -> Result<SpeculationDecision> {
        self.require_append_room()?;
        self.require_after_decided(context.frame.position.0)?;
        let frame = context.frame;
        let head = match resident {
            Some(resident) => resident.clone(),
            None => self.speculative()?,
        };
        let prepared = match prepared_or_answer(dispatch_request(&head, self.durable.memory(), reads, request, context)?)? {
            ControlFlow::Continue(prepared) => prepared,
            ControlFlow::Break(answer) => return Ok(answer),
        };
        staging_room.require(prepared.write().retained_batch_bytes())?;
        let caller = match request { Request::Write(write) => Some(&**write), _ => None };
        self.unpublished(identity, frame, prepared, None, caller).map(SpeculationDecision::Append)
    }

    /// The only constructor of an append candidate. It marks the `request` it orders before the candidate exists, so an
    /// exchange whose mark is unset has appended nothing. A candidate no exchange waits on names no request.
    fn unpublished(
        &self, identity: TxKey, frame: Frame, prepared: PreparedAppend, footprint: Option<ReadFootprint>,
        request: Option<&GuardedWrite>,
    ) -> Result<UnpublishedDecision> {
        if let Some(request) = request { request.decide_append(); }
        let cut = prepared.cut();
        let position = self.in_flight
            .next_position(self.durable.cut(), cut, frame.position, footprint.as_ref().map(ReadFootprint::position))
            .ok_or_else(|| order_error("The prepared cut must follow the last decision and match the candidate's version and conflict footprint"))?;
        let footprint = match footprint {
            Some(existing) => existing,
            None => ReadFootprint::of(position, prepared.write())?,
        };
        UnpublishedDecision::of(self.generation(), Arc::clone(self.predecessor_meta()), identity, prepared, footprint)
    }

    fn require_append_room(&self) -> Result<()> {
        if !speculation_step::append_room_available(self.in_flight(), self.max_in_flight) {
            return Err(Anomaly::from_code(
                crate::errors::PIPELINE_FULL,
                "The writer has the maximum number of unacknowledged transactions",
            ));
        }
        Ok(())
    }

    /// Installs the candidate after checking admission and before consuming the grant.
    pub(crate) fn stage_decided(&mut self, candidate: UnpublishedDecision) -> Result<HeadDecision> {
        let UnpublishedDecision { generation, predecessor, pending, footprint, decision } = candidate;
        let Some(pending) = speculation_step::stage_decision_step(
            generation == self.generation(), Arc::ptr_eq(&predecessor, self.predecessor_meta()),
            pending.write().predecessor() == self.tx_basis(), pending.owns_original(InFlight::opening), pending,
        ) else {
            return Err(order_error("The decision no longer matches its ordered predecessor or receipt"));
        };
        let pending = order::stage(&mut self.in_flight, pending).map_err(|why| match why {
            order::Refused::Occupied => pending_error(),
            order::Refused::Regressed => order_error("A staged decision must follow every pending position"),
        })?;
        self.conflicts.record_written(footprint, Arc::clone(pending.write()));
        Ok(decision)
    }

    pub(crate) fn staged_erasure(&self, position: u64) -> Option<&ResolvedTransact> {
        self.in_flight.entries().back().filter(|pending| pending.position() == position).map(|pending| pending.batch.transaction())
    }

    /// Updates the pending record and its speculative metadata before either is exposed to append. Returns the settled
    /// decision to append: settling can change its evidence, which the frame header commits and the body records.
    pub(crate) fn settle_erased_staging(
        &mut self, position: u64, decision: HeadDecision, edit: rtdb_fold_persisted::history::StagingRootEdit,
    ) -> Result<HeadDecision> {
        let n = self.in_flight();
        let back = self.in_flight.entries().back();
        if !speculation_step::settle_erased_position_matches(back.is_some(), back.map_or(0, InFlight::position), position) {
            return Err(order_error("The staging release has no pending transaction"));
        }
        let (batch, pending_meta) = self.in_flight.edit(n - 1);
        let installed = pending_meta.staging_root();
        let delta = rtdb_fold_persisted::history::StagingRootEdit::new(installed.clone(), edit.next.clone());
        let delta = rtdb_storage_encoding::schema::Framed::encode(&delta)?;
        let meta = Arc::new(pending_meta.fold_control(&delta, position)?);
        let decision = decision.settle_erased_staging(batch, edit)?;
        *pending_meta = meta;
        self.invalidate_speculative_cache();
        Ok(decision)
    }

    /// Bind exactly the pending prefix, leaving its keys in flight through installation and evidence publication.
    pub(crate) fn apply_staged_group(
        &self, state: &mut Committed, writes: &mut [crate::acknowledged::Frame<Append>],
    ) -> Result<Option<Vec<Receipt>>> {
        if self.durable.cut() != state.transactions.cut()
            || self.durable.head().snapshot().tx_basis() != state.transactions.head().snapshot().tx_basis()
        {
            return Ok(None);
        }
        let Some(mut frames) = promotion::pair(&self.in_flight, writes, InFlight::opening) else {
            return Ok(None);
        };
        state.apply_staged_group(&mut frames)
    }

    /// The committed fold applied every frame in this transaction group.
    /// Compare complete, unmodified receipts before retiring any key.
    pub(crate) fn acknowledge_applied(
        &mut self, through: Version, applied: TransactState, receipts: Vec<Receipt>,
        runtime: &dyn bijection_effects::Monotonic,
    ) -> Result<Vec<Receipt>> {
        let next = applied.succeeding_writer(&self.durable);
        let drained = applied::commit(
            &mut self.in_flight, &receipts, through, &mut self.durable, next,
            |state| (state.head().applied_version(), state.cut(), state.head().snapshot().tx_basis()),
            InFlight::opening, |decided, receipt| decided == receipt,
        ).map_err(|why| match why {
            applied::Failure::Receipt => invalid_record(),
            applied::Failure::Predecessor => Anomaly::from_code(rtdb_fold_persisted::errors::OVERLAY_ORDER,
                "A committed write does not follow the snapshot basis"),
        })?;
        if drained.len() >= 16 {
            bijection_effects::release(runtime, drained);
        }
        self.witness_in_flight();
        self.invalidate_speculative_cache();
        Ok(receipts)
    }

    /// Raises the clock bound of the decisions in flight to the durable one. The applied fold already includes every keeper
    /// witness, so only later decisions still need its bound.
    fn witness_in_flight(&mut self) {
        let Some(lo) = self.durable.head().meta.witnessed_lo() else { return };
        for i in 0..self.in_flight() {
            let (_, meta) = self.in_flight.edit(i);
            if meta.witnessed_lo() < Some(lo) { *meta = Arc::new(meta.witnessed(lo)); }
        }
    }

    /// Folds every acknowledged decision through `through` into the durable state and returns
    /// their receipts in position order.
    pub fn acknowledge(&mut self, through: u64) -> Result<Vec<Receipt>> {
        let released = adoption::apply(
            &mut self.in_flight, through, &mut self.durable,
            |mut candidate, entry| {
                let tx = entry.batch.transaction();
                let receipt = candidate.adopt_staged(&entry.batch, Arc::clone(&entry.meta), entry.cut())?;
                Ok((candidate, receipt, entry.write().tx_key(), tx.receipt_namespace()))
            },
            invalid_record,
        )?;
        if !released.is_empty() {
            self.invalidate_speculative_cache();
        }
        Ok(released)
    }

    /// Whether every decision through `through` still holds the rows staged from its record. Once a settlement rewrote a
    /// receipt, only the fold of the record's own entry has its rows.
    pub(crate) fn holds_rows_through(&self, through: u64) -> bool {
        self.in_flight.entries().iter().take_while(|entry| entry.position() <= through)
            .all(|entry| entry.batch.installable().is_some())
    }

    /// Drops every unacknowledged decision and returns their keys.
    pub fn withdraw(&mut self) -> Vec<TxKey> {
        self.end_generation_and_withdraw_from(0)
    }

    /// Ends the current generation, then removes unacknowledged decisions at or above `position`.
    pub fn end_generation_and_withdraw_from(&mut self, position: u64) -> Vec<TxKey> {
        self.next_generation();
        order::withdraw_from(&mut self.in_flight, position)
    }
}

/// The key that a request is decided under. A publication has none: it orders no transaction.
fn request_identity(request: &Request, authority: Option<WriteAuthority>) -> Result<Option<TxKey>> {
    Ok(Some(match request {
        Request::Write(write) => TxKey { namespace: authority.map(|authority| authority.receipt_namespace), key: write.key.clone() },
        Request::Resolve(resolution) => resolution.retry().0,
        Request::Router(router) => router.retry()?,
        Request::RouterCalibration(router) => router.retry()?,
        Request::Publication(_) => return Ok(None),
    }))
}

fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

fn invalid_record() -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::INVALID_RESOLVED_TRANSACTION, "The record cannot be applied at the committed position")
}

/// `rtdb/transaction-pending`: the key is still being decided. The log may already hold its record while the
/// acknowledgement is on its way, so the answer never says that the write was not applied.
pub(crate) fn pending_error() -> Anomaly {
    Anomaly::from_code(
        crate::errors::TRANSACTION_PENDING,
        "The timed transaction is waiting for a terminal record",
    ).with_prior_use_unknown()
}

/// The answer of a status that is no receipt. A miss, and a row of another transaction under the key, keep their
/// meaning. Any other error stopped the lookup, such as a full memory budget or a read that expired. It says nothing
/// about the key's write, which may stand.
pub(crate) fn unread_status(error: Anomaly) -> Anomaly {
    let looked_up = error.code == rtdb_tx_contract::errors::UNKNOWN_TRANSACTION
        || error.has_detail(public::KEY_CONFLICT);
    if looked_up || error.effect() == OutcomeEffect::MayHaveApplied { error } else { error.with_prior_use_unknown() }
}

#[cfg(test)]
mod tests {
    use {rtdb_storage_encoding::coord::SpaceId, rtdb_budget::memory::MemoryBudget};
    use rtdb_fold_persisted::catalog::PageCache;
    use rtdb_tx::{decide::WriteContext, request::PublicationRequest, transact::{CatalogEffect, Decision, Declaration, Effects, Lookup,
        RowEffect, Window}};
    use rtdb_tx_contract::transaction_api::TIMED_TRANSACT;
    use rtdb_storage_encoding::id::{EntityId, TableRef};

    use super::*;

    #[test]
    fn later_prefetch_rounds_transfer_their_key_buffers_and_keep_the_whole_plan() {
        let mut keys = BTreeSet::new();
        let mut expected = BTreeSet::new();
        for n in 1..=4 {
            let receipt = TransactState::receipt_read_key(&delete(&[n; 16]).key, Some([n; 32]));
            let range = ReadKey::Range { table: TableRef::new("public", "docs"), lo: vec![n; 512], hi: vec![n + 1; 512] };
            let ReadKey::Range { lo, hi, .. } = &range else { unreachable!() };
            let buffers = (lo.as_ptr() as usize, hi.as_ptr() as usize);
            expected.extend([receipt.clone(), range.clone()]);
            let lookup = range.clone();
            retain_round_keys(&mut keys, BTreeSet::from([receipt, range]));
            let ReadKey::Range { lo, hi, .. } = keys.get(&lookup).unwrap() else { unreachable!() };
            assert_eq!((lo.as_ptr() as usize, hi.as_ptr() as usize), buffers);
            retain_round_keys(&mut keys, BTreeSet::from([lookup]));
            retain_round_keys(&mut keys, BTreeSet::new());
            assert_eq!(keys, expected);
        }
    }

    #[test]
    fn replay_admission_belongs_only_to_adapter_prefetch() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let pipeline = speculative(&store);
        let snapshot = pipeline.decision_snapshot()?;
        assert!(snapshot.answer_replays(&delete(&[1; 16]))?.is_none());
        let adapter = adapter_write(2, vec![], vec![adapter_put_other(b"p", b"k", "value")], None);
        let (_, admission) = snapshot.answer_replays(&adapter)?.unwrap();
        assert_eq!(admission.charged(), 0);
        assert!(Arc::ptr_eq(admission.reservation().budget(), pipeline.durable().memory()));
        Ok(())
    }

    #[test]
    fn adapter_rebinding_rejects_each_lower_bound_and_an_explicit_upper_bound() {
        for (effective, lower, upper) in [(true, false, false), (false, true, false), (false, false, true)] {
            assert!(speculation_step::adapter_bounds_step(effective, lower, upper));
            assert!(!speculation_step::rebind_window(true, effective, false, lower, upper));
        }
        assert!(!speculation_step::adapter_bounds_step(false, false, false));
        assert!(speculation_step::rebind_window(true, false, false, false, false));
    }

    #[test]
    fn only_a_checked_rebound_within_budget_keeps_its_footprint() {
        use speculation_step::checked_rebound_step;

        let checked: std::result::Result<_, ()> = Ok((9, (17, 23)));
        assert_eq!(checked_rebound_step(checked, 9), Some((17, 23)));
        assert_eq!(checked_rebound_step(checked, 8), None);
        assert_eq!(checked_rebound_step::<(u64, u64), _>(Err(()), u64::MAX), None);
    }

    #[test]
    fn staging_requires_the_original_generation_metadata_basis_and_receipt() {
        use speculation_step::stage_decision_step;

        assert_eq!(stage_decision_step(true, true, true, true, 17), Some(17));
        assert_eq!(stage_decision_step(false, true, true, true, 17), None);
        assert_eq!(stage_decision_step(true, false, true, true, 17), None);
        assert_eq!(stage_decision_step(true, true, false, true, 17), None);
        assert_eq!(stage_decision_step(true, true, true, false, 17), None);
    }

    #[test]
    fn a_wave_accepts_only_an_identity_absent_from_both_sets() {
        assert_eq!(speculation_step::wave_identity_step(false, false, 17), Some(17));
        assert_eq!(speculation_step::wave_identity_step(true, false, 17), None);
        assert_eq!(speculation_step::wave_identity_step(false, true, 17), None);
        assert_eq!(speculation_step::wave_identity_step(true, true, 17), None);
    }

    fn speculative(store: &Arc<UnitStore>) -> SpeculativeHead {
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([1; 16]),
            store,
            PageCache::new(MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        SpeculativeHead::new(TransactState::new(head, MemoryBudget::new(1 << 24)), LineageErasures::none(), 8, rtdb_effects::system::entropy().as_ref()).unwrap()
    }

    #[test]
    fn a_status_lookup_that_did_not_end_never_says_that_nothing_applied() {
        use rtdb_value::error::{BusyKind, IncorrectKind, InterruptedKind, LimitKind, RouteRefusal};

        for kind in [
            Kind::Busy(BusyKind::ResourceExhausted), Kind::Interrupted(InterruptedKind::Cancelled),
            Kind::Route(RouteRefusal::NoWriter), Kind::Conflict(ConflictKind::ReadExpired),
            Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RequestSize)),
        ] {
            let stopped = Anomaly::from_code(kind.code(), "stopped");
            assert_eq!(stopped.effect(), OutcomeEffect::NotApplied);
            assert_eq!(unread_status(stopped).effect(), OutcomeEffect::MayHaveApplied, "{kind:?}");
        }
        for code in [rtdb_tx_contract::errors::UNKNOWN_TRANSACTION, rtdb_tx::errors::IDEMPOTENCY_KEY, Kind::Conflict(ConflictKind::RetryHistoryLost).code()] {
            let answered = Anomaly::from_code(code, "answered");
            assert_eq!(unread_status(answered.clone()), answered);
        }
    }

    #[test]
    fn repeated_durable_reads_share_only_the_same_image_masks_and_witness() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut writer = speculative(&store);
        let first = writer.decision_snapshot()?;
        let again = writer.durable_read()?;
        assert!(std::ptr::eq(first.head.snapshot(), again.snapshot()));

        let same_cut = writer.durable().head().clone();
        writer.rebase_acknowledged(same_cut)?;
        let rebased = writer.durable_read()?;
        assert_eq!(rebased.cut(), first.head.cut());
        assert!(!std::ptr::eq(rebased.snapshot(), first.head.snapshot()));

        let masks = Arc::new(LineageErasures::default());
        writer.set_lineage_erasures(Arc::clone(&masks));
        let changed = writer.durable_read()?;
        assert!(Arc::ptr_eq(changed.snapshot().lineage_erasures(), &masks));
        assert!(!Arc::ptr_eq(rebased.snapshot().lineage_erasures(), &masks));

        writer.fold_witness(Timestamp(42))?;
        let witnessed = writer.durable_read()?;
        assert_eq!(witnessed.meta.witnessed_lo(), Some(Timestamp(42)));
        assert_ne!(changed.meta.witnessed_lo(), witnessed.meta.witnessed_lo());
        assert!(std::ptr::eq(witnessed.snapshot(), writer.decision_snapshot()?.head.snapshot()));
        Ok(())
    }

    #[test]
    fn rebuilding_the_head_never_reuses_its_generation() {
        let store = rtdb_unit_store::memory::writer();
        let mut original = speculative(&store);
        let old = original.decision_snapshot().unwrap();
        assert!(old.is_live());
        original.withdraw();
        assert!(!old.is_live());
        let replacement = speculative(&store);
        let new = replacement.decision_snapshot().unwrap();
        assert_eq!(old.mark.generation.generation, new.mark.generation.generation);
        assert_ne!(old.mark.generation, new.mark.generation);
        drop(replacement);
        assert!(!new.is_live());
    }

    #[tokio::test]
    async fn withdrawing_an_observed_suffix_ends_its_generation() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let before = head.decision_snapshot().unwrap();
        decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(6)), &delete(&[2; 16])).await.unwrap();
        let observed = head.decision_snapshot().unwrap();
        assert_eq!(observed.mark.position, 6, "the read observed the frame decided at 6");
        assert!(observed.is_live());
        assert!(head.staged_since(observed.mark).is_some(), "the head the read observed is still the head's");

        let dropped = head.end_generation_and_withdraw_from(6);

        assert_eq!(dropped.len(), 1, "only the refused decision and those above it are withdrawn");
        assert!(!observed.is_live(), "the generation the read captured over the withdrawn frame ended");
        assert!(!before.is_live());
        assert!(head.staged_since(observed.mark).is_none(), "the observed head is never brought forward");
        let after = head.decision_snapshot().unwrap();
        assert_ne!(after.mark.generation, observed.mark.generation, "the head's generation advanced");
        assert_eq!(after.mark.generation.incarnation, observed.mark.generation.incarnation);
        assert!(after.mark.generation.generation > observed.mark.generation.generation);
        assert_eq!(after.mark.position, 5, "the decision below the refused one stays decided");
        assert_eq!(head.decided_through(), 5);
    }

    fn delete(key: &[u8]) -> GuardedWrite {
        let key = rtdb_domain::retry_identity::RetryIdentity::decode_ledger_bytes(key)
            .unwrap_or_else(|_| rtdb_domain::retry_identity::RetryIdentity::perpetual(key).unwrap());
        GuardedWrite {
            key,
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            then: vec![RowEffect::Delete {
                table: TableRef::new("public", "docs"),
                ids: vec![EntityId::Binary(b"a".to_vec())],
                valid: None,
            }].into(),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: None,
            request_digest: None,
            request_memory: None, 
            anchor: Default::default(),
        }
    }

    struct NoClaims;
    impl ClaimVerifier for NoClaims {
        fn verify(&self, _: &rtdb_domain::claim::evidence::Claim) -> Result<rtdb_domain::claim::evidence::ClaimEvidence> {
            Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb/claim", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "No claims in this test"))
        }
    }

    async fn decide_at(
        head_state: &mut SpeculativeHead,
        store: &Arc<UnitStore>,
        frame: Frame,
        request: &GuardedWrite,
    ) -> Result<Decision> {
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(store),
            1 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_catalog::Admission::read(&budget).unwrap();
        let kernel = Request::Write(Arc::new(request.clone()));
        let (head, keys) = head_state.read_keys_for(&kernel, None)?;
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await?;
        let context = DecisionContext::for_write(frame, Timestamp(1_000), WriteContext::new(&[], &NoClaims, None));
        loop {
            match head_state.decide_kernel(&kernel, &reads, context, None, admission.room_to_stage())? {
                SpeculationDecision::NeedReads(more) => {
                    reads.merge(
                        rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await?,
                    )?;
                }
                SpeculationDecision::Answer(receipt) => return Ok(Decision::Answer(receipt)),
                SpeculationDecision::NotYet { retry_after } => return Ok(Decision::NotYet { retry_after }),
                SpeculationDecision::Append(candidate) => {
                    let position = candidate.cut().basis.position();
                    admission.hold_staged(candidate.write().retained_batch_bytes())?;
                    let decision = head_state.stage_decided(candidate)?.materialize()?;
                    return Ok(Decision::Append { position, entry: decision.body().unwrap().clone() });
                }
                SpeculationDecision::Publication(_) => unreachable!("write never produces publication"),
            }
        }
    }

    fn literal_put(key: u8, id: u8) -> GuardedWrite {
        use rtdb_tx::transact::{Cell, Row};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        GuardedWrite {
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"), if_absent: false,
                rows: vec![Row {
                    id: EntityId::Integer(i64::from(id)), valid: Some(Interval::ALL.into()),
                    cells: StructFields::from([("v".into(), Cell::Value(Value::I64(i64::from(key))))]),
                }],
            }]),
            ..delete(&[key; 16])
        }
    }

    fn guarded_insert() -> GuardedWrite {
        GuardedWrite {
            guards: vec![rtdb_tx::transact::Guard::Version {
                table: TableRef::new("public", "docs"), id: EntityId::Integer(1),
                valid_at: Some(Timestamp(500)), expect: rtdb_tx::transact::Version::Absent,
            }],
            ..literal_put(3, 2)
        }
    }

    const EPOCH: rtdb_storage_encoding::coord::WriterEpoch = rtdb_storage_encoding::coord::WriterEpoch(7);

    fn judge_context() -> DecisionContext<'static> {
        let frame = Frame::at(Version(3)).granted(rtdb_tx::transact::GrantedTime {
            predecessor: Some(Timestamp(1_001)), request: rtdb_tx::system_time::TimeReq::Observed(20_000), lead: None,
        }).with_witnessed_lower(Timestamp(19_000)).with_census_moment(Timestamp(21_000));
        DecisionContext::for_write(frame, Timestamp(19_000), WriteContext::new(&[], &NoClaims, None).with_counter_epoch(EPOCH))
    }

    async fn resolve_before_intervening_put(
        pipeline: &mut SpeculativeHead, store: &Arc<UnitStore>, buffers: &Arc<BufferPool>, admission: &mut Admission,
        request: &GuardedWrite, intervening_id: u8,
    ) -> Result<(ReadSet, PreResolved)> {
        decide_at(pipeline, store, Frame::at(Version(1)), &literal_put(1, 0)).await?;
        pipeline.acknowledge(1)?;
        let snapshot = pipeline.decision_snapshot()?;
        let (reads, resolved) = snapshot.prefetch(&Arc::new(request.clone()), &[], &NoClaims, None, None, Some(EPOCH), buffers, admission, None).await?;
        let resolved = resolved.expect("literal write on an existing table");
        decide_at(pipeline, store, Frame::at(Version(2)), &literal_put(2, intervening_id)).await?;
        Ok((reads, resolved))
    }

    #[tokio::test]
    async fn only_the_original_predecessor_can_stage_a_candidate() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut pipeline = speculative(&store);
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(pipeline.durable().memory())?;
        let mut write = literal_put(5, 1);
        write.key = rtdb_domain::retry_identity::RetryIdentity::bounded(Timestamp(110), [5; 16]).unwrap();
        let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 10 })?;
        pipeline.fold_control(|meta| meta.fold_control(&section, 0))?;
        pipeline.fold_witness(Timestamp(100))?;
        let kernel = Request::Write(Arc::new(write));
        let (head, keys) = pipeline.read_keys_for(&kernel, None)?;
        let mut reads = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;
        let decide = |owner: &SpeculativeHead, set: &ReadSet, position, lower| {
            let frame = Frame::at(Version(position)).with_witnessed_lower(Timestamp(lower));
            let context = DecisionContext::for_write(frame, Timestamp(lower), WriteContext::new(&[], &NoClaims, None));
            owner.decide_kernel(&kernel, set, context, None, StagingRoom::UNBOUNDED)
        };
        let empty = ReadSet::empty(head.cut());
        assert!(matches!(decide(&pipeline, &empty, 5, 100)?, SpeculationDecision::NeedReads(_)));
        let first = loop {
            match decide(&pipeline, &reads, 5, 100)? {
                SpeculationDecision::NeedReads(more) =>
                    reads.merge(prefetch(&head, &buffers, &more, head.cut(), &mut admission).await?)?,
                SpeculationDecision::Append(candidate) => break candidate,
                _ => panic!("expected an append at the inclusive maximum window"),
            }
        };
        assert_eq!(decide(&pipeline, &reads, 5, 110).err().unwrap().code, rtdb_domain::errors::KEY_EXPIRED);
        pipeline.fold_witness(Timestamp(101))?;
        assert_eq!(pipeline.predecessor(), head.cut());
        assert_eq!(pipeline.stage_decided(first).err().unwrap().code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
        assert_eq!(pipeline.in_flight(), 0);
        let SpeculationDecision::Append(delayed) = decide(&pipeline, &reads, 5, 101)? else { panic!("expected candidate") };
        let SpeculationDecision::Append(aborted) = decide(&pipeline, &reads, 5, 101)? else { panic!("expected duplicate") };
        let _ = pipeline.stage_decided(aborted)?;
        assert_eq!(pipeline.withdraw().len(), 1);
        assert_eq!(pipeline.predecessor(), head.cut());
        assert_eq!(pipeline.stage_decided(delayed).err().unwrap().code, rtdb_fold_persisted::errors::TRANSACTION_ORDER);
        assert_eq!(pipeline.in_flight(), 0);
        let SpeculationDecision::Append(fresh) = decide(&pipeline, &reads, 5, 101)? else { panic!("expected new turn") };
        let SpeculationDecision::Append(rival) = decide(&pipeline, &reads, 7, 101)? else { panic!("expected rival") };
        let _ = pipeline.stage_decided(fresh)?;
        assert!(pipeline.stage_decided(rival).is_err());
        assert_eq!(pipeline.in_flight(), 1);
        assert_eq!(pipeline.acknowledge(5)?.len(), 1);
        assert_eq!(decide(&pipeline, &reads, 7, 100).err().unwrap().code, rtdb_fold_persisted::errors::READ_SET_CUT);
        assert_eq!(pipeline.in_flight(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_matches_fresh_dispatch_after_disjoint_put() -> Result<()> {
        compare_rebound(guarded_insert()).await?;
        let mut sql_style = literal_put(3, 2);
        sql_style.key = rtdb_domain::retry_identity::RetryIdentity::bounded(Timestamp(30_000_000), sql_style.key.as_bytes()).unwrap();
        if let RowEffect::Put { rows, .. } = &mut sql_style.then.rows[0] {
            rows[0].valid = Some(rtdb_tx_contract::valid_time::ValidTime::new(
                rtdb_tx_contract::valid_time::ValidTimeBound::TransactionMicros(0),
                rtdb_tx_contract::valid_time::ValidTimeBound::Instant(Timestamp::MAX),
            )?);
        }
        compare_rebound(sql_style).await?;
        let mut removal = delete(&[3; 16]);
        removal.then = Effects::rows(vec![RowEffect::Delete {
            table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(0)],
            valid: Some(rtdb_value::time::Interval::ALL.into()),
        }]);
        compare_rebound(removal).await?;
        let mut relative_delete = delete(&[3; 16]);
        relative_delete.then = Effects::rows(vec![RowEffect::Delete {
            table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(0)],
            valid: None,
        }]);
        compare_rebound(relative_delete).await
    }

    fn materialized(mut decision: UnpublishedDecision) -> Result<UnpublishedDecision> {
        decision.decision = decision.decision.materialize()?;
        Ok(decision)
    }

    async fn compare_rebound(request: GuardedWrite) -> Result<()> {
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_storage_encoding::schema::Schema;

        let store = rtdb_unit_store::memory::writer();
        let mut pipeline = speculative(&store);
        let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 60_000_000 })?;
        pipeline.fold_control(|meta| meta.fold_control(&section, 0))?;
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(pipeline.durable().memory())?;
        let (mut reads, resolved) = resolve_before_intervening_put(&mut pipeline, &store, &buffers, &mut admission, &request, 4).await?;
        let context = judge_context();
        let fast = pipeline.judge_preresolved(resolved, &mut reads, &request, false, context, EPOCH, u64::MAX)?
            .expect("disjoint write");
        let kernel = Request::Write(Arc::new(request));
        let (head, keys) = pipeline.read_keys_for(&kernel, None)?;
        let fresh = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;
        let SpeculationDecision::Append(slow) = pipeline.decide_kernel(&kernel, &fresh, context, None, StagingRoom::UNBOUNDED)?
            else { panic!("fresh write must append") };
        let (fast, slow) = (materialized(fast)?, materialized(slow)?);
        assert_eq!(fast.cut(), slow.cut());
        assert_eq!(fast.cut().basis.position(), 3);
        assert_eq!(fast.write().tx_key(), slow.write().tx_key());
        assert_eq!(fast.write().predecessor(), slow.write().predecessor());
        let fast_bytes = fast.write().retained_batch_bytes();
        let slow_bytes = slow.write().retained_batch_bytes();
        let max_slab = fast.write().row_count()?.saturating_mul(128).saturating_add(1024);
        assert!(
            fast_bytes >= slow_bytes && fast_bytes - slow_bytes <= max_slab,
            "rebound retained bytes should track fresh dispatch within slab overhead: fast={fast_bytes}, slow={slow_bytes}, max_slab={max_slab}",
        );
        assert_eq!(fast.footprint, slow.footprint);
        assert_eq!(fast.pending.batch.transaction().receipt(), slow.pending.batch.transaction().receipt());
        assert_eq!(fast.pending.meta.snapshots()?, slow.pending.meta.snapshots()?);
        assert_eq!(fast.pending.meta.census_fold().moment_time(), Timestamp(21_000));
        assert_eq!(fast.decision.body().unwrap().section(TxBatch::NAME).unwrap().bytes(), slow.decision.body().unwrap().section(TxBatch::NAME).unwrap().bytes());
        assert_eq!(fast.decision.body(), slow.decision.body());
        assert_eq!(fast.write().tables().len(), slow.write().tables().len());
        for (table, actual) in fast.write().tables() {
            let expected = &slow.write().tables()[table];
            assert_eq!(actual.column_types(), expected.column_types());
            let actual = actual.batch().unwrap();
            let expected = expected.batch().unwrap();
            assert_eq!(actual.headers(), expected.headers());
            assert_eq!(actual.arrow(), expected.arrow());
            for (left, right) in actual.arrow().columns().iter().zip(expected.arrow().columns()) {
                let mut arrays = vec![(left.to_data(), right.to_data())];
                while let Some((a, b)) = arrays.pop() {
                    assert_eq!(a.buffers(), b.buffers());
                    assert_eq!(a.nulls().map(|n| n.validity()), b.nulls().map(|n| n.validity()));
                    assert_eq!(a.child_data().len(), b.child_data().len());
                    arrays.extend(a.child_data().iter().cloned().zip(b.child_data().iter().cloned()));
                }
            }
        }
        Ok(())
    }

    fn multi_row_put(key: u8, start_id: i64, count: usize, relative_valid: bool, extra_col_every_other: bool) -> GuardedWrite {
        use rtdb_tx::transact::{Cell, Row};
        use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

        let valid = if relative_valid {
            Some(rtdb_tx_contract::valid_time::ValidTime::new(
                rtdb_tx_contract::valid_time::ValidTimeBound::TransactionMicros(0),
                rtdb_tx_contract::valid_time::ValidTimeBound::Instant(Timestamp::MAX),
            ).unwrap())
        } else {
            Some(Interval::ALL.into())
        };
        let rows = (0..count).map(|offset| {
            let id = start_id + offset as i64;
            let mut cells = StructFields::from([("v".into(), Cell::Value(Value::I64(i64::from(key) * 100 + offset as i64)))]);
            if extra_col_every_other && offset % 2 == 0 {
                cells.insert("note".into(), Cell::Value(Value::Utf8(format!("row-{id}"))));
            }
            Row { id: EntityId::Integer(id), valid, cells }
        }).collect();
        GuardedWrite {
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"), if_absent: false, rows,
            }]),
            ..delete(&[key; 16])
        }
    }

    #[tokio::test]
    async fn judge_preresolved_matches_fresh_dispatch_for_multi_row_puts() -> Result<()> {
        compare_rebound(multi_row_put(3, 100, 8, false, false)).await?;
        let mut sql_8 = multi_row_put(4, 200, 8, true, false);
        sql_8.key = rtdb_domain::retry_identity::RetryIdentity::bounded(Timestamp(30_000_000), sql_8.key.as_bytes()).unwrap();
        compare_rebound(sql_8).await?;

        let mut sql_32 = multi_row_put(5, 300, 32, true, false);
        sql_32.key = rtdb_domain::retry_identity::RetryIdentity::bounded(Timestamp(30_000_000), sql_32.key.as_bytes()).unwrap();
        compare_rebound(sql_32).await?;

        let mut multi_delete = delete(&[6; 16]);
        multi_delete.then = Effects::rows(vec![RowEffect::Delete {
            table: TableRef::new("public", "docs"),
            ids: vec![EntityId::Integer(0), EntityId::Integer(50), EntityId::Integer(51)],
            valid: None,
        }]);
        compare_rebound(multi_delete).await
    }

    #[tokio::test]
    async fn judge_preresolved_declines_multi_row_put_when_any_row_is_touched() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut pipeline = speculative(&store);
        let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 60_000_000 })?;
        pipeline.fold_control(|meta| meta.fold_control(&section, 0))?;
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(pipeline.durable().memory())?;
        let request = multi_row_put(3, 10, 8, true, false);
        // Intervening write hits row 5 (id = 15) inside the 8-row batch.
        let (mut reads, resolved) = resolve_before_intervening_put(&mut pipeline, &store, &buffers, &mut admission, &request, 15).await?;
        let context = judge_context();
        assert!(pipeline.judge_preresolved(resolved, &mut reads, &request, false, context, EPOCH, u64::MAX)?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_excludes_multi_row_put_with_clock_cell() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut pipeline = speculative(&store);
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(pipeline.durable().memory())?;
        decide_at(&mut pipeline, &store, Frame::at(Version(1)), &literal_put(1, 0)).await?;
        pipeline.acknowledge(1)?;
        let snapshot = pipeline.decision_snapshot()?;
        let mut clock_batch = multi_row_put(3, 10, 8, true, false);
        let RowEffect::Put { rows, .. } = &mut clock_batch.then.rows[0] else { unreachable!() };
        rows[7].cells.insert("v".into(), rtdb_tx::transact::Cell::TxTime);
        let (_, resolved) = snapshot.prefetch(&Arc::new(clock_batch), &[], &NoClaims, None, None, Some(EPOCH),
            &buffers, &mut admission, None).await?;
        assert!(resolved.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_excludes_clock_dependent_rows_and_guards() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut pipeline = speculative(&store);
        let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 60_000_000 })?;
        pipeline.fold_control(|meta| meta.fold_control(&section, 0))?;
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(pipeline.durable().memory())?;
        decide_at(&mut pipeline, &store, Frame::at(Version(1)), &literal_put(1, 0)).await?;
        pipeline.acknowledge(1)?;
        let snapshot = pipeline.decision_snapshot()?;
        let mut clock = guarded_insert();
        let RowEffect::Put { rows, .. } = &mut clock.then.rows[0] else { unreachable!() };
        rows[0].cells.insert("v".into(), rtdb_tx::transact::Cell::TxTime);
        let mut current = guarded_insert();
        let rtdb_tx::transact::Guard::Version { valid_at, .. } = &mut current.guards[0] else { unreachable!() };
        *valid_at = None;
        for request in [clock, current] {
            let (_, resolved) = snapshot.prefetch(&Arc::new(request), &[], &NoClaims, None, None, Some(EPOCH),
                &buffers, &mut admission, None).await?;
            assert!(resolved.is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_declines_a_changed_guard_and_dispatch_sees_the_staged_put() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut pipeline = speculative(&store);
        let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 60_000_000 })?;
        pipeline.fold_control(|meta| meta.fold_control(&section, 0))?;
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(pipeline.durable().memory())?;
        let request = guarded_insert();
        let (mut reads, resolved) = resolve_before_intervening_put(&mut pipeline, &store, &buffers, &mut admission, &request, 1).await?;
        let mark = resolved.mark;
        let context = judge_context();
        assert!(pipeline.judge_preresolved(resolved, &mut reads, &request, false, context, EPOCH, u64::MAX)?.is_none());
        let kernel = Request::Write(Arc::new(request));
        let (head, _) = pipeline.read_keys_for(&kernel, None)?;
        let (written, staged) = pipeline.staged_since(mark).unwrap();
        let touched = reads.touched(mark.position, &written);
        assert!(touched.iter().any(|key| matches!(key, ReadKey::Believed { .. })));
        assert!(reads.bring_forward(touched, &staged, head.cut(), head.snapshot().lineage_erasures(), &mut admission)?.is_empty());
        let reads = reads.rebase(head.cut(), ReadSet::empty(head.cut()))?;
        let SpeculationDecision::Append(candidate) = pipeline.decide_kernel(&kernel, &reads, context, None, StagingRoom::UNBOUNDED)?
            else { panic!("failed guard must record the otherwise arm") };
        assert_eq!(candidate.pending.batch.transaction().receipt().outcome,
            rtdb_tx_contract::transaction_api::settlement::Outcome::Otherwise { failed: vec![0] });
        Ok(())
    }

    #[tokio::test]
    async fn a_decision_appends_at_the_position_its_caller_reserved() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let first = decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        assert!(matches!(first, Decision::Append { position: 5, .. }));
        let second = decide_at(&mut head, &store, Frame::at(Version(9)), &delete(&[2; 16])).await.unwrap();
        assert!(matches!(second, Decision::Append { position: 9, .. }));
        assert_eq!(head.decided_through(), 9);
        let suffix = head.end_generation_and_withdraw_from(9);
        assert_eq!(suffix.len(), 1);
        assert_eq!(head.decided_through(), 5);
        assert_eq!(head.predecessor().basis.position(), 5);
        assert_eq!(head.speculative().unwrap().cut(), head.predecessor());
        assert_eq!(head.acknowledge(5).unwrap().len(), 1);
        assert_eq!(head.in_flight(), 0);
        assert_eq!(head.predecessor(), head.durable().cut());
        assert_eq!(head.decided_through(), 5);
    }

    #[tokio::test]
    async fn applied_group_checks_every_receipt_before_retiring_the_prefix() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let before = head.decision_snapshot()?;
        for key in 1..=3 {
            decide_at(&mut head, &store, Frame::at(Version(key)), &delete(&[key as u8; 16])).await?;
        }
        let mut applied = head.durable().clone();
        let mut receipts = Vec::new();
        for entry in head.in_flight.entries().iter().take(2) {
            receipts.push(applied.adopt_staged(&entry.batch, Arc::clone(&entry.meta), entry.cut())?);
        }
        applied.fold_control(|meta| Ok(meta.witnessed(Timestamp(2000))))?;
        let folded = applied.head().clone();
        let mut wrong = receipts.clone();
        wrong[1].key = wrong[0].key.clone();
        assert_eq!(head.acknowledge_applied(Version(2), applied.clone(), wrong, &*rtdb_effects::system::monotonic()).unwrap_err().code,
            rtdb_tx::errors::INVALID_RESOLVED_TRANSACTION);
        let mut local = receipts.clone();
        local[1].reservation_guard = Some(rtdb_submit::submit::Guard::Global {
            record: rtdb_submit::submit::GlobalRef::Named(vec![1]), generation: Version(2),
        });
        assert_eq!(head.acknowledge_applied(Version(2), applied.clone(), local, &*rtdb_effects::system::monotonic()).unwrap_err().code,
            rtdb_tx::errors::INVALID_RESOLVED_TRANSACTION);
        let mut replayed = receipts.clone();
        replayed[1].replayed = true;
        let mut changed = receipts.clone();
        changed[1].erasure = Some(Timestamp(1));
        let mut reversed = receipts.clone();
        reversed.reverse();
        for invalid in [replayed, changed, reversed, receipts[..1].to_vec(), Vec::new()] {
            assert_eq!(head.acknowledge_applied(Version(2), applied.clone(), invalid,
                &*rtdb_effects::system::monotonic()).unwrap_err().code, rtdb_tx::errors::INVALID_RESOLVED_TRANSACTION);
        }
        assert_ne!(head.durable.head().snapshot().tx_basis(), folded.snapshot().tx_basis());
        let mut advanced = folded.clone();
        let stale = applied::commit(
            &mut head.in_flight, &receipts, Version(2), &mut advanced, folded.clone(),
            |state| (state.applied_version(), state.cut(), state.snapshot().tx_basis()),
            InFlight::opening, |_, _| false,
        );
        assert!(matches!(stale, Err(applied::Failure::Predecessor)));
        let mut later = applied.clone();
        later.rebase(folded.clone().with_applied_version(Version(3)))?;
        assert!(head.acknowledge_applied(Version(2), later, receipts.clone(), &*rtdb_effects::system::monotonic()).is_err());
        assert_eq!(head.in_flight(), 3);
        assert!(head.in_flight.entries().iter().all(|entry| head.is_deciding(&entry.key)));
        assert_eq!(head.durable().cut(), before.durable.cut());

        let bound = head.durable().legal_erasure_bound();
        let changed = if bound.is_zero() { std::time::Duration::from_secs(1) } else { std::time::Duration::ZERO };
        let applied = applied.with_legal_erasure_bound(changed);
        assert_eq!(head.acknowledge_applied(Version(2), applied, receipts.clone(), &*rtdb_effects::system::monotonic())?, receipts);
        assert_eq!(head.durable().legal_erasure_bound(), bound);
        assert!(Arc::ptr_eq(&head.durable().head().meta, &folded.meta));
        assert_eq!(head.in_flight(), 1);
        for receipt in &receipts {
            assert!(!head.is_deciding(&TxKey { namespace: None, key: receipt.key.clone() }));
        }
        assert!(head.is_deciding(&head.in_flight.entries()[0].key));
        assert_eq!(head.meta().witnessed_lo(), Some(Timestamp(2000)));
        assert_eq!(head.predecessor().basis.position(), 3);
        assert!(before.is_live());
        assert_eq!(head.staged_since(before.mark).unwrap().0.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn a_deciding_slot_outlives_generation_changes_until_adoption() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let request = delete(&[5; 16]);
        let key = TxKey { namespace: None, key: request.key.clone() };
        let named = TxKey { namespace: Some([0; 32]), key: request.key.clone() };
        assert!(!head.is_deciding(&key));
        decide_at(&mut head, &store, Frame::at(Version(1)), &request).await?;
        assert!(head.is_deciding(&key));
        assert!(!head.is_deciding(&named));
        head.next_generation();
        assert!(head.is_deciding(&key));
        assert!(!head.is_deciding(&named));
        assert_eq!(head.acknowledge(1)?.len(), 1);
        assert!(!head.is_deciding(&key));
        Ok(())
    }

    #[tokio::test]
    async fn failed_adoption_keeps_the_suffix_and_retry_identity_until_withdrawal() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        let original = head.durable().cut();
        let pending = order::pop(&mut head.in_flight, order::End::First).unwrap();
        let key = pending.key.clone();
        let stale = InFlight::new(original, pending.key, pending.batch, pending.meta);
        assert!(order::stage(&mut head.in_flight, stale).is_ok());
        assert!(head.acknowledge(5).is_err());
        assert_eq!(head.in_flight(), 1);
        assert!(head.is_deciding(&key));
        let dropped = head.withdraw();
        assert_eq!(dropped.len(), 1);
        assert!(dropped[0] == key);
        assert!(!head.is_deciding(&key));
        assert_eq!(head.predecessor(), original);
    }

    #[tokio::test]
    async fn a_late_adoption_error_keeps_the_entire_prefix_and_its_slots() -> Result<()> {
        for wrong_slot in [false, true] {
            let store = rtdb_unit_store::memory::writer();
            let mut head = speculative(&store);
            decide_at(&mut head, &store, Frame::at(Version(1)), &delete(&[1; 16])).await?;
            decide_at(&mut head, &store, Frame::at(Version(2)), &delete(&[2; 16])).await?;
            let first = head.in_flight.entries()[0].key.clone();
            let second = order::pop(&mut head.in_flight, order::End::Last).unwrap();
            let mut cut = second.cut();
            let mut key = second.key;
            if wrong_slot {
                key.namespace = if key.namespace.is_none() { Some([0; 32]) } else { None };
            } else {
                cut.basis.version = Version(3);
            }
            let bad = InFlight::new(cut, key.clone(), second.batch, second.meta);
            assert!(order::stage(&mut head.in_flight, bad).is_ok());
            let prior = head.durable().cut();
            assert!(head.acknowledge(3).is_err());
            assert_eq!(head.durable().cut(), prior);
            assert_eq!(head.in_flight(), 2);
            assert!(head.is_deciding(&first) && head.is_deciding(&key));
            let released = head.acknowledge(1)?;
            assert_eq!(released.len(), 1);
            assert!(released[0].key == first.key);
            assert!(!head.is_deciding(&first) && head.is_deciding(&key));
            assert_eq!(head.in_flight(), 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_reserved_position_at_or_below_a_decided_one_is_refused() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        assert_eq!(
            decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[2; 16])).await.unwrap_err().code.name,
            "rtdb/transaction-order"
        );
        assert_eq!(
            decide_at(&mut head, &store, Frame::at(Version(4)), &delete(&[3; 16])).await.unwrap_err().code.name,
            "rtdb/transaction-order"
        );
    }

    #[tokio::test]
    async fn receipt_row_is_readable_after_the_first_ordered_write() -> Result<()> {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let key = rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap();
        let decision = decide_at(&mut head, &store, Frame::at(Version(5)), &delete(key.as_bytes())).await?;
        assert!(matches!(decision, Decision::Append { position: 5, .. }));
        let committed = head.acknowledge(5)?.remove(0);
        let durable_head = head.durable().head();
        let keys = BTreeSet::from([TransactState::receipt_read_key(&key, None)]);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_catalog::Admission::read(&budget).unwrap();
        let prefetched = rtdb_fold_persisted::persisted::prefetch(durable_head, &storage, &keys, durable_head.cut(), &mut admission).await?;

        let Lookup::Found(found) = head.durable().tx_status(&prefetched, &key, None)? else {
            panic!("the receipt was already prefetched");
        };
        assert_eq!(found, Receipt { replayed: true, ..committed });
        Ok(())
    }

    #[tokio::test]
    async fn expired_timed_write_stages_single_refused_record_at_commit_ts() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head_state = speculative(&store);
        let mut timed = delete(&[1; 16]);
        timed.window.before = Some(Timestamp(1_500));

        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&store),
            1 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_catalog::Admission::read(&budget).unwrap();
        let kernel = Request::Write(Arc::new(timed));
        let (head, keys) = head_state.read_keys_for(&kernel, None).unwrap();
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let frame = Frame::at(Version(1)).granted(rtdb_tx::transact::GrantedTime { predecessor: None, request: rtdb_tx::system_time::TimeReq::Observed(2_000), lead: None }).with_census_moment(Timestamp(5_000));
        let context = DecisionContext::for_write(frame, Timestamp(1_000), WriteContext::new(&[TIMED_TRANSACT], &NoClaims, None));
        loop {
            match head_state.decide_kernel(&kernel, &reads, context, None, admission.room_to_stage()).unwrap() {
                SpeculationDecision::NeedReads(more) => {
                    reads.merge(rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await.unwrap()).unwrap();
                }
                SpeculationDecision::Append(candidate) => {
                    assert_eq!(candidate.cut().basis.position(), 1);
                    admission.hold_staged(candidate.write().retained_batch_bytes()).unwrap();
                    head_state.stage_decided(candidate).unwrap();
                    break;
                }
                _ => panic!("expected a single-record append at position 1"),
            }
        }
        assert_eq!(head_state.meta().census_fold().moment_time(), Timestamp(5_000));
        let receipts = head_state.acknowledge(1).unwrap();
        assert_eq!(receipts.len(), 1);
        match &receipts[0].outcome {
            rtdb_tx_contract::transaction_api::settlement::Outcome::Refused { error } => assert_eq!(error.code.name, "rtdb/window-expired"),
            other => panic!("expected Refused(rtdb/window-expired), got {other:?}"),
        }
        assert_eq!(head_state.durable().head().meta.census_fold().moment_time(), Timestamp(5_000));
    }

    #[tokio::test]
    async fn decide_kernel_stages_a_write_and_evaluates_publication() {
        use {rtdb_storage_encoding::object::ObjectName, rtdb_catalog::publish::Publication};
        use rtdb_fold_core::erasure::LedgerMark;
        use rtdb_catalog::PublishRecord;
        use rtdb_storage_encoding::coord::Lsn;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head_state = speculative(&store);
        let declare = GuardedWrite {
            then: vec![CatalogEffect::Declare { table: TableRef::new("public", "docs"), change: Declaration::Erasable }].into(),
            ..delete(&[2; 16])
        };
        assert!(matches!(
            decide_at(&mut head_state, &store, Frame::at(Version(1)), &declare).await.unwrap(),
            Decision::Append { position: 1, .. }
        ));
        head_state.acknowledge(1).unwrap();

        let batches = rtdb_fold_core::temporal::time_map::batches_table();
        let table_oid = head_state.durable().head().catalog().table_catalog().require_entry(&batches).unwrap().oid;
        let input = ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([3; 32]), seq: 0 };
        let record = PublishRecord::fixture(
            &Publication {
                table_oid,
                base: Lsn(1),
                inputs: vec![input],
                horizon: None,
                tail: None,
                outputs: Vec::new(),
                absorbs_erase: None,
            },
            Vec::new(),
        )
        .unwrap();
        let pub_req = Request::Publication(PublicationRequest::prepare(record, LedgerMark::empty()).unwrap());
        let pub_ctx = DecisionContext::for_kernel(Frame::at(Version(2)), Timestamp::MIN, Timestamp::MIN, &NoClaims);
        let pub_decision = head_state
            .decide_kernel(&pub_req, &ReadSet::empty(head_state.durable().cut()), pub_ctx, None, StagingRoom::UNBOUNDED)
            .unwrap();
        assert!(matches!(pub_decision, SpeculationDecision::Publication(PublicationDecision::InputNotLive(name)) if name == input));
    }

    #[tokio::test]
    async fn hot_row_prefixes_coalesce_without_losing_decisions() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        head.max_in_flight = 32;
        let base = head.durable.cut().basis.position();
        for n in 1..=32u64 {
            let frame = Frame::at(Version(base + n));
            let decision = decide_at(&mut head, &store, frame, &literal_put(n as u8, 1)).await?;
            assert!(matches!(decision, Decision::Append { .. }));
            let current = head.speculative()?;
            assert_eq!(current.cut().basis.position(), base + n);
            assert_eq!(current.snapshot().max_layers(), n.count_ones() as usize);
            assert_eq!(current.snapshot().tx_basis(), Some(head.in_flight.entries().back().unwrap().write().tx_key()));
        }
        assert_eq!(head.acknowledge(base + 17)?.len(), 17);
        assert_eq!(head.speculative()?.cut().basis.position(), base + 32);
        assert_eq!(head.end_generation_and_withdraw_from(base + 25).len(), 8);
        assert_eq!(head.speculative()?.cut().basis.position(), base + 24);
        assert_eq!(head.acknowledge(base + 24)?.len(), 7);
        Ok(())
    }

    #[tokio::test]
    async fn a_snapshot_is_brought_forward_by_the_decisions_staged_on_it_until_the_head_changes_otherwise() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let mark = head.decision_snapshot().unwrap().mark;
        assert_eq!(head.staged_since(mark).unwrap().0.len(), 0);

        let next = mark.position + 1;
        decide_at(&mut head, &store, Frame::at(Version(next)), &delete(&[1; 16])).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(next + 1)), &delete(&[2; 16])).await.unwrap();
        let (written, _) = head.staged_since(mark).unwrap();
        assert_eq!(written.iter().map(|write| write.position()).collect::<Vec<_>>(), vec![next, next + 1]);
        let later = head.decision_snapshot().unwrap().mark;
        assert_eq!(later.position, next + 1);
        assert_eq!(head.staged_since(later).unwrap().0.len(), 0);
        assert_eq!(head.positioned_writes_since(later).unwrap().len(), 0);

        head.acknowledge(next).unwrap();
        let (written, staged) = head.staged_since(mark).unwrap();
        assert_eq!(written.len(), 2, "an acknowledgement keeps the footprints");
        let history = head.positioned_writes_since(mark).unwrap();
        assert_eq!(history.len(), 2);
        for ((pos, write), (footprint, expected)) in history.zip(written.into_iter().zip(staged)) {
            assert_eq!(pos, footprint.position());
            assert!(std::ptr::eq(write, expected));
        }

        head.withdraw();
        assert!(head.staged_since(mark).is_none());
        assert!(head.staged_since(later).is_none());
        assert!(head.positioned_writes_since(mark).is_none());
        assert!(head.positioned_writes_since(later).is_none());
    }

    #[tokio::test]
    async fn advancing_receipts_excludes_the_unacknowledged_tail() {
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let storage = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = Admission::read(&budget).unwrap();
        let snapshot = head.decision_snapshot().unwrap();
        let first = delete(&[1; 16]);
        let second = delete(&[2; 16]);
        let a = snapshot.receipt_reads(&first, None, &storage, &mut admission).await.unwrap();
        let b = snapshot.receipt_reads(&second, None, &storage, &mut admission).await.unwrap();
        let next = snapshot.mark.position + 1;
        decide_at(&mut head, &store, Frame::at(Version(next)), &first).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(next + 1)), &second).await.unwrap();
        head.acknowledge(next).unwrap();
        let a = head.advance_receipts(snapshot.mark.generation, a, &mut admission).unwrap().unwrap();
        let b = head.advance_receipts(snapshot.mark.generation, b, &mut admission).unwrap().unwrap();
        assert_eq!(a.cut(), head.durable().cut());
        assert_eq!(b.cut(), head.durable().cut());
        use rtdb_tx::transact::Lookup;
        assert!(matches!(head.durable().retry_receipt(&a, &first, None).unwrap(), Lookup::Found(Some(_))));
        assert!(matches!(head.durable().retry_receipt(&b, &second, None).unwrap(), Lookup::Found(None)));
    }

    #[tokio::test]
    async fn a_gap_blocks_receipt_reuse_only_when_acknowledged() -> Result<()> {
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let storage = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(head.durable().memory())?;
        let snapshot = head.decision_snapshot()?;
        let request = delete(&[2; 16]);
        let reads = snapshot.receipt_reads(&request, None, &storage, &mut admission).await?;
        let next = snapshot.mark.position + 1;
        decide_at(&mut head, &store, Frame::at(Version(next)), &delete(&[1; 16])).await?;
        decide_at(&mut head, &store, Frame::at(Version(next + 2)), &request).await?;
        head.acknowledge(next)?;

        assert!(head.staged_since(snapshot.mark).is_none());
        assert!(head.positioned_writes_since(snapshot.mark).is_none());
        let generation = snapshot.mark.generation;
        let advanced = head.advance_receipts(generation, reads, &mut admission)?.unwrap();
        assert_eq!(advanced.cut(), head.durable().cut());
        assert!(matches!(head.durable().retry_receipt(&advanced, &request, None)?, Lookup::Found(None)));

        head.acknowledge(next + 2)?;
        assert!(head.advance_receipts(generation, advanced, &mut admission)?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn hot_point_history_matches_a_fresh_read_with_and_without_a_shared_range() -> Result<()> {
        use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        head.max_in_flight = 8;
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(head.durable().memory())?;
        let snapshot = head.decision_snapshot()?;
        let request = Request::Write(Arc::new(guarded_insert()));
        let (_, keys) = head.read_keys_for(&request, None)?;
        let mut points: BTreeSet<_> = keys.into_iter().flat_map(|key| match key {
            ReadKey::Believed { table, iid, from } => vec![ReadKey::Point { table: table.clone(), iid }, ReadKey::Believed { table, iid, from }],
            _ => Vec::new(),
        }).collect();
        assert!(!points.is_empty());
        for n in 1..=8 {
            let frame = Frame::at(Version(snapshot.mark.position + n));
            decide_at(&mut head, &store, frame, &literal_put(n as u8, 1)).await?;
        }
        let (written, staged) = head.staged_since(snapshot.mark).unwrap();
        let now = head.decision_snapshot()?.head;
        for shared in [false, true] {
            if shared {
                points.insert(ReadKey::Range { table: TableRef::new("public", "docs"), lo: vec![], hi: vec![] });
            }
            let mut reads = prefetch(&snapshot.head, &buffers, &points, snapshot.head.cut(), &mut admission).await?;
            let touched = reads.touched(snapshot.mark.position, &written);
            let residual = reads.bring_forward(touched, &staged, now.cut(), now.snapshot().lineage_erasures(), &mut admission)?;
            let fresh = prefetch(&now, &buffers, &points, now.cut(), &mut admission).await?;
            let mut versions = 0;
            for key in &points {
                if let ReadKey::Point { table, iid } = key {
                    assert!(!residual.contains(key));
                    let history = reads.point(table, *iid).unwrap();
                    assert_eq!(history, fresh.point(table, *iid).unwrap());
                    versions += history.len();
                }
                if let ReadKey::Believed { table, iid, from } = key {
                    assert!(!residual.contains(key));
                    assert_eq!(reads.believed(table, *iid, *from).unwrap(), fresh.believed(table, *iid, *from).unwrap());
                }
            }
            assert_eq!(versions, 8);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_touched_point_is_brought_forward_in_memory_from_the_staged_write_as_the_head_reads_it() {
        use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_catalog::Admission::read(&budget).unwrap();
        let mark = head.decision_snapshot().unwrap().mark;
        let request = Request::Write(Arc::new(delete(&[1; 16])));
        let (at_snapshot, keys) = head.read_keys_for(&request, None).unwrap();
        // A guard of the same batch asks what changed in the entity since its basis.
        let points: BTreeSet<ReadKey> = keys.into_iter().flat_map(|key| match key {
            ReadKey::Believed { table, iid, from } =>
                vec![ReadKey::Since { table: table.clone(), iid, since: mark.position }, ReadKey::Believed { table, iid, from }],
            _ => Vec::new(),
        }).collect();
        assert!(!points.is_empty(), "a delete by id reads its entity");
        let history = |reads: &ReadSet, key: &ReadKey| match key {
            ReadKey::Believed { table, iid, from } => reads.believed(table, *iid, *from).unwrap().to_vec(),
            ReadKey::Since { table, iid, since } => reads.since(table, *iid, *since).unwrap().to_vec(),
            _ => unreachable!("filtered to points"),
        };
        let mut reads = prefetch(&at_snapshot, &storage, &points, at_snapshot.cut(), &mut admission).await.unwrap();

        decide_at(&mut head, &store, Frame::at(Version(mark.position + 1)), &delete(&[1; 16])).await.unwrap();
        let (written, staged) = head.staged_since(mark).unwrap();
        let touched = reads.touched(mark.position, &written);
        assert_eq!(touched, points, "the staged delete touches its entity");
        let mut after_ack = reads.clone();
        let (now, _) = head.read_keys_for(&request, None).unwrap();
        let residual = reads.bring_forward(touched, &staged, now.cut(), now.snapshot().lineage_erasures(), &mut admission).unwrap();
        assert!(residual.is_empty(), "a touched point is read nowhere but in memory: {residual:?}");
        let fresh = prefetch(&now, &storage, &points, now.cut(), &mut admission).await.unwrap();
        for key in &points {
            assert_eq!(history(&reads, key), history(&fresh, key), "as the head reads it");
            assert_eq!(history(&reads, key).len(), 1, "the delete");
        }

        head.acknowledge(mark.position + 1).unwrap();
        let durable = head.durable().head().clone();
        head.fold_witness(now.cut().system_time).unwrap();
        head.rebase_acknowledged(durable).unwrap();
        let (written, staged) = head.staged_since(mark).unwrap();
        let touched = after_ack.touched(mark.position, &written);
        assert!(after_ack.bring_forward(touched, &staged, now.cut(), now.snapshot().lineage_erasures(), &mut admission).unwrap().is_empty());
        for key in &points {
            assert_eq!(history(&after_ack, key), history(&fresh, key));
        }
    }

    #[tokio::test]
    async fn staged_and_acknowledged_batch_times_replace_the_snapshot_predecessor() {
        let store = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(head.durable().memory()).unwrap();
        let snapshot = head.decision_snapshot().unwrap();
        let pos = snapshot.mark.position + 1;
        let keys = BTreeSet::from([ReadKey::BatchTime { pos }]);
        let base = prefetch(&snapshot.head, &buffers, &keys, snapshot.head.cut(), &mut admission).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(pos)), &delete(&[1; 16])).await.unwrap();
        let staged_head = head.decision_snapshot().unwrap().head;
        let at = staged_head.cut();
        let fresh = prefetch(&staged_head, &buffers, &keys, at, &mut admission).await.unwrap();
        assert_eq!(fresh.batch_time(pos).unwrap(), Some(at.system_time));

        head.acknowledge(pos).unwrap();
        let (written, staged) = head.staged_since(snapshot.mark).unwrap();
        let mut reads = base;
        let touched = reads.touched(snapshot.mark.position, &written);
        assert!(reads.bring_forward(touched, &staged, at, staged_head.snapshot().lineage_erasures(), &mut admission).unwrap().is_empty());
        assert_eq!(reads.batch_time(pos).unwrap(), fresh.batch_time(pos).unwrap());
    }

    #[tokio::test]
    async fn a_gap_above_the_snapshot_leaves_nothing_to_bring_forward() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let mark = head.decision_snapshot().unwrap().mark;
        decide_at(&mut head, &store, Frame::at(Version(mark.position + 3)), &delete(&[1; 16])).await.unwrap();
        assert!(head.staged_since(mark).is_none());
    }

    fn adapter_items_table() -> rtdb_schema::model::TableName {
        rtdb_schema::model::TableName::new("app", "items").unwrap()
    }

    fn adapter_other_table() -> rtdb_schema::model::TableName {
        rtdb_schema::model::TableName::new("app", "other").unwrap()
    }

    fn adapter_items_def(valid_time: bool, expires: bool) -> rtdb_schema::model::TableDef {
        use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef};
        let col = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
        let indexes = if valid_time || expires {
            Vec::new()
        } else {
            vec![
                IndexDef { name: "by_val".into(), kind: IndexKind::Ordered { columns: vec!["val".into()] } },
                IndexDef {
                    name: "totals".into(),
                    kind: IndexKind::Total {
                        group_by: vec!["grp".into()],
                        sums: vec!["count".into()],
                        keeps_erased: false,
                        overflow: Default::default(),
                        on_expire: Default::default(),
                        bound: None,
                    },
                },
            ]
        };
        TableDef {
            table: adapter_items_table(),
            columns: vec![
                col("val", ColumnType::Binary),
                col("grp", ColumnType::Utf8),
                col("count", ColumnType::Int64),
            ],
            indexes,
            valid_mode: valid_time.into(),
            expires,
            primary_key: vec!["_id".into()], partition_by: None,
        }
    }

    fn adapter_other_def() -> rtdb_schema::model::TableDef {
        use rtdb_schema::model::{ColumnDef, ColumnType, TableDef};
        TableDef {
            table: adapter_other_table(),
            columns: vec![ColumnDef { name: "note".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: Vec::new(),
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        }
    }

    fn adapter_put_item(place: &[u8], id: &[u8], val: &[u8], grp: &str, count: i64) -> rtdb_submit::submit::Mutation {
        use rtdb_schema::model::Value as TypedValue;
        use rtdb_submit::submit::{Mutation, PutRow, Term};
        Mutation::Put {
            table: adapter_items_table(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() },
                units: Default::default(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [
                    ("val".to_owned(), Term::Value(TypedValue::Binary(val.to_vec()))),
                    ("grp".to_owned(), Term::Value(TypedValue::Utf8(grp.to_owned()))),
                    ("count".to_owned(), Term::Value(TypedValue::Int64(count))),
                ].into(),
            },
        }
    }

    fn adapter_put_other(place: &[u8], id: &[u8], note: &str) -> rtdb_submit::submit::Mutation {
        use rtdb_schema::model::Value as TypedValue;
        use rtdb_submit::submit::{Mutation, PutRow, Term};
        Mutation::Put {
            table: adapter_other_table(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() },
                units: Default::default(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [("note".to_owned(), Term::Value(TypedValue::Utf8(note.to_owned())))].into(),
            },
        }
    }

    fn adapter_write(
        retry: u8,
        guards: Vec<rtdb_submit::submit::Guard>,
        ops: Vec<rtdb_submit::submit::Mutation>,
        within: Option<rtdb_submit::submit::HistoryWindow>,
    ) -> GuardedWrite {
        let submit = rtdb_submit::submit::Submit {
            blinding: None,
            database_id: rtdb_storage_encoding::coord::LogId::of(rtdb_storage_encoding::coord::DatabaseId([1; 16])).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
            guards,
            ops,
            within,
        };
        GuardedWrite::adapter_admitted([7; 32], submit, rtdb_domain::scope::DecisionScope::unrestricted())
    }

    async fn setup_adapter_pipeline(
        store: &Arc<UnitStore>, valid_time: bool, expires: bool,
    ) -> Result<(SpeculativeHead, Arc<BufferPool>, Admission)> {
        let mut pipeline = speculative(store);
        let section = rtdb_storage_encoding::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 60_000_000 })?;
        pipeline.fold_control(|meta| meta.fold_control(&section, 0))?;
        let buffers = Arc::new(BufferPool::new(Arc::clone(store), 1 << 20, rtdb_effects::system::monotonic()));
        let admission = Admission::read(pipeline.durable().memory())?;
        // Position 1: define app.items and app.other.
        let define = adapter_write(
            1,
            vec![],
            vec![
                rtdb_submit::submit::Mutation::Define(adapter_items_def(valid_time, expires)),
                rtdb_submit::submit::Mutation::Define(adapter_other_def()),
            ],
            None,
        );
        decide_at(&mut pipeline, store, Frame::at(Version(1)), &define).await?;
        pipeline.acknowledge(1)?;
        // Position 2: seed rows on both tables so steady-state column types are established.
        let seed = adapter_write(
            2,
            vec![],
            vec![
                adapter_put_item(b"p1", b"seed", b"s0", "g1", 10),
                adapter_put_item(b"p1", b"to_del", b"d0", "g1", 5),
                adapter_put_item(b"p1", b"counter", b"c0", "g1", 100),
                adapter_put_other(b"p1", b"o0", "seed-other"),
            ],
            None,
        );
        decide_at(&mut pipeline, store, Frame::at(Version(2)), &seed).await?;
        pipeline.acknowledge(2)?;
        Ok((pipeline, buffers, admission))
    }

    fn adapter_judge_context<'a>(
        position: u64, predecessor_time: i64, observed: i64, witnessed_lower: i64, census: i64,
        visibility: Option<&'a rtdb_domain::scope::DecisionScope>,
    ) -> DecisionContext<'a> {
        let frame = Frame::at(Version(position)).granted(rtdb_tx::transact::GrantedTime {
            predecessor: Some(Timestamp(predecessor_time)),
            request: rtdb_tx::system_time::TimeReq::Observed(observed),
            lead: None,
        }).with_witnessed_lower(Timestamp(witnessed_lower)).with_census_moment(Timestamp(census));
        DecisionContext::for_write(
            frame,
            Timestamp(witnessed_lower),
            WriteContext::new(&[], &NoClaims, None)
                .with_visibility(visibility)
                .with_counter_epoch(EPOCH),
        )
    }

    async fn compare_adapter_rebound(request: GuardedWrite) -> Result<()> {
        use rtdb_fold_persisted::sections::TxBatch;
        use rtdb_storage_encoding::schema::Schema;

        let request = Arc::new(request);
        let store = rtdb_unit_store::memory::writer();
        let (mut pipeline, buffers, mut admission) = setup_adapter_pipeline(&store, false, false).await?;
        let snapshot = pipeline.decision_snapshot()?;
        let (mut reads, resolved) = snapshot.prefetch(
            &request,
            &[],
            &NoClaims,
            None,
            None,
            Some(EPOCH),
            &buffers,
            &mut admission,
            None,
        ).await?;
        let resolved = resolved.expect("standard typed adapter submit must pre-resolve");
        let expected = pipeline.durable().anchored_receipt_iid(&request.key, None, request.anchor);
        assert_eq!(SpeculativeHead::parallel_receipt_iid(&resolved), Some(expected));
        assert!(resolved.keys.iter().all(|key| reads.contains(key)));
        let original = Arc::downgrade(&request);
        drop(request);
        let request = original.upgrade().expect("the prepared append retains the same immutable submission");

        // Stage a disjoint intervening typed put on the SAME table & place at position 3.
        let intervening = adapter_write(
            3,
            vec![],
            vec![adapter_put_item(b"p1", b"intervening", b"iv", "g1", 1)],
            None,
        );
        decide_at(&mut pipeline, &store, Frame::at(Version(3)), &intervening).await?;

        let context = adapter_judge_context(4, 1_002, 20_000, 19_000, 21_000, None);
        let fast = pipeline.judge_preresolved(resolved, &mut reads, &request, false, context, EPOCH, u64::MAX)?
            .expect("disjoint typed adapter submit must hit judge_preresolved");
        let kernel = Request::Write(request);
        let (head, keys) = pipeline.read_keys_for(&kernel, None)?;
        let mut fresh = prefetch(&head, &buffers, &keys, head.cut(), &mut admission).await?;
        let slow = loop {
            match pipeline.decide_kernel(&kernel, &fresh, context, None, StagingRoom::UNBOUNDED)? {
                SpeculationDecision::NeedReads(more) => {
                    fresh.merge(prefetch(&head, &buffers, &more, head.cut(), &mut admission).await?)?;
                }
                SpeculationDecision::Append(slow) => break slow,
                other => panic!("fresh typed adapter dispatch must append, got variant {:?}", std::mem::discriminant(&other)),
            }
        };

        let (fast, slow) = (materialized(fast)?, materialized(slow)?);
        assert_eq!(fast.cut(), slow.cut());
        assert_eq!(fast.cut().basis.position(), 4);
        assert_eq!(fast.write().tx_key(), slow.write().tx_key());
        assert_eq!(fast.write().predecessor(), slow.write().predecessor());
        let fast_bytes = fast.write().retained_batch_bytes();
        let slow_bytes = slow.write().retained_batch_bytes();
        let max_slab = fast.write().row_count()?.saturating_mul(128).saturating_add(1024);
        assert!(
            fast_bytes >= slow_bytes && fast_bytes - slow_bytes <= max_slab,
            "rebound retained bytes should track fresh dispatch within slab overhead: fast={fast_bytes}, slow={slow_bytes}, max_slab={max_slab}",
        );
        assert_eq!(fast.footprint, slow.footprint);
        assert_eq!(fast.pending.batch.transaction().receipt(), slow.pending.batch.transaction().receipt());
        assert_eq!(fast.pending.meta.snapshots()?, slow.pending.meta.snapshots()?);
        assert_eq!(fast.pending.meta.census_fold().moment_time(), slow.pending.meta.census_fold().moment_time());
        assert_eq!(fast.decision.body().unwrap().section(TxBatch::NAME).unwrap().bytes(), slow.decision.body().unwrap().section(TxBatch::NAME).unwrap().bytes());
        assert_eq!(fast.decision.body(), slow.decision.body());
        assert_eq!(fast.write().index(), slow.write().index());
        assert_eq!(fast.write().tables().len(), slow.write().tables().len());
        for (table, actual) in fast.write().tables() {
            let expected = &slow.write().tables()[table];
            assert_eq!(actual.column_types(), expected.column_types(), "column types for {table}");
            let actual = actual.batch().unwrap();
            let expected = expected.batch().unwrap();
            assert_eq!(actual.headers(), expected.headers(), "headers for {table}");
            assert_eq!(actual.arrow(), expected.arrow(), "arrow for {table}");
            for (left, right) in actual.arrow().columns().iter().zip(expected.arrow().columns()) {
                let mut arrays = vec![(left.to_data(), right.to_data())];
                while let Some((a, b)) = arrays.pop() {
                    assert_eq!(a.buffers(), b.buffers(), "buffers for {table}");
                    assert_eq!(a.nulls().map(|n| n.validity()), b.nulls().map(|n| n.validity()), "nulls for {table}");
                    assert_eq!(a.child_data().len(), b.child_data().len());
                    arrays.extend(a.child_data().iter().cloned().zip(b.child_data().iter().cloned()));
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_matches_fresh_dispatch_for_typed_adapter_submits() -> Result<()> {
        use rtdb_read::filter::{Column, Compare, Filter, Predicate, ValidSelect};
        use rtdb_submit::submit::{AtomicAdd, Guard, HistoryWindow, Mutation};
        use rtdb_schema::model::Value as TypedValue;

        // 1. Single-row put on an indexed typed table (Ordered + Total), same place as intervening write.
        compare_adapter_rebound(adapter_write(10, vec![], vec![adapter_put_item(b"p1", b"r1", b"v1", "g1", 7)], None)).await?;

        // 2. Multi-row put + mixed put & delete in one submit.
        compare_adapter_rebound(adapter_write(
            11,
            vec![],
            vec![
                adapter_put_item(b"p1", b"m1", b"a", "g1", 1),
                adapter_put_item(b"p1", b"m2", b"b", "g2", 2),
                adapter_put_item(b"p1", b"m3", b"c", "g1", 3),
                Mutation::Delete { table: adapter_items_table(), key: rtdb_schema::model::PrimaryKey { prefix: b"p1".to_vec(), suffix: b"to_del".to_vec() }, units: Default::default() },
            ],
            None,
        )).await?;

        // 3. Delete-only submit.
        compare_adapter_rebound(adapter_write(
            12,
            vec![],
            vec![Mutation::Delete { table: adapter_items_table(), key: rtdb_schema::model::PrimaryKey { prefix: b"p1".to_vec(), suffix: b"to_del".to_vec() }, units: Default::default() }],
            None,
        )).await?;

        // 4. AtomicAdd submit.
        compare_adapter_rebound(adapter_write(
            13,
            vec![],
            vec![Mutation::AtomicAdd(AtomicAdd {
                table: adapter_items_table(),
                key: rtdb_schema::model::PrimaryKey { prefix: b"p1".to_vec(), suffix: b"counter".to_vec() },
                column: "count".into(),
                delta: 15,
                min: Some(0),
                max: Some(500),
            })],
            None,
        )).await?;

        // 5. Guarded submit: pinned Guard::Absent + Guard::Unchanged on disjoint place p2.
        let absent_pred = Predicate {
            table: adapter_items_table(),
            partition_in: [b"p1".to_vec()].into(),
            partition_prefixes: Default::default(),
            filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: TypedValue::Id(b"fresh_row".to_vec()) }),
            valid: ValidSelect::All,
        };
        let unchanged_pred = Predicate {
            table: adapter_items_table(),
            partition_in: [b"p2".to_vec()].into(),
            partition_prefixes: Default::default(),
            filter: None,
            valid: ValidSelect::All,
        };
        compare_adapter_rebound(adapter_write(
            14,
            vec![
                Guard::Absent { predicate: absent_pred.clone() },
                Guard::Unchanged { predicate: unchanged_pred, since: 2 },
            ],
            vec![adapter_put_item(b"p1", b"fresh_row", b"guarded", "g2", 4)],
            None,
        )).await?;

        // 7. Multi-table typed put (app.items + app.other in one submit).
        compare_adapter_rebound(adapter_write(
            17,
            vec![],
            vec![
                adapter_put_item(b"p1", b"mt1", b"v", "g1", 11),
                adapter_put_other(b"p1", b"mt2", "multi-table"),
            ],
            None,
        )).await?;

        // 8. Upper-bounded HistoryWindow::Before(future) within horizon.
        compare_adapter_rebound(adapter_write(
            18,
            vec![],
            vec![adapter_put_item(b"p1", b"bounded_ok", b"b", "g1", 6)],
            Some(HistoryWindow::Before(Timestamp(1_000_000))),
        )).await?;

        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_declines_typed_adapter_conflicts_and_expired_windows() -> Result<()> {
        use rtdb_read::filter::{Column, Compare, Filter, Predicate, ValidSelect};
        use rtdb_submit::submit::{Guard, HistoryWindow};
        use rtdb_schema::model::Value as TypedValue;

        let store = rtdb_unit_store::memory::writer();
        let (mut pipeline, buffers, mut admission) = setup_adapter_pipeline(&store, false, false).await?;
        let snapshot = pipeline.decision_snapshot()?;

        // Prepare: (a) row put colliding on "hit", (b) Guard::Absent on "hit", (c) Guard::Unchanged on place "p1",
        // (d) HistoryWindow::Before(20_000) which expires when assigned time reaches 20_000.
        let put_hit = adapter_write(20, vec![], vec![adapter_put_item(b"p1", b"hit", b"v", "g1", 1)], None);
        let absent_hit = adapter_write(
            21,
            vec![Guard::Absent {
                predicate: Predicate {
                    table: adapter_items_table(),
                    partition_in: [b"p1".to_vec()].into(),
                    partition_prefixes: Default::default(),
                    filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: TypedValue::Id(b"hit".to_vec()) }),
                    valid: ValidSelect::All,
                },
            }],
            vec![adapter_put_item(b"p1", b"other", b"v", "g1", 1)],
            None,
        );
        let unchanged_p1 = adapter_write(
            22,
            vec![Guard::Unchanged {
                predicate: Predicate {
                    table: adapter_items_table(),
                    partition_in: [b"p1".to_vec()].into(),
                    partition_prefixes: Default::default(),
                    filter: None,
                    valid: ValidSelect::All,
                },
                since: 2,
            }],
            vec![adapter_put_item(b"p2", b"other2", b"v", "g1", 1)],
            None,
        );
        let expiring_before = adapter_write(
            23,
            vec![],
            vec![adapter_put_item(b"p1", b"disjoint", b"v", "g1", 1)],
            Some(HistoryWindow::Before(Timestamp(20_000))),
        );
        let unchanged_p2_retiring = adapter_write(
            24,
            vec![Guard::Unchanged {
                predicate: Predicate {
                    table: adapter_items_table(),
                    partition_in: [b"p2".to_vec()].into(),
                    partition_prefixes: Default::default(),
                    filter: None,
                    valid: ValidSelect::All,
                },
                since: 2,
            }],
            vec![adapter_put_item(b"p2", b"other3", b"v", "g1", 1)],
            None,
        );

        let mut prepared = Vec::new();
        for req in [&put_hit, &absent_hit, &unchanged_p1, &expiring_before, &unchanged_p2_retiring] {
            let (reads, resolved) = snapshot.prefetch(&Arc::new(req.clone()), &[], &NoClaims, None, None, Some(EPOCH), &buffers, &mut admission, None).await?;
            prepared.push((reads, resolved.expect("must pre-resolve before conflict")));
        }

        // Intervening put touches row "hit" in place "p1" at position 3.
        let intervening = adapter_write(3, vec![], vec![adapter_put_item(b"p1", b"hit", b"iv", "g1", 9)], None);
        decide_at(&mut pipeline, &store, Frame::at(Version(3)), &intervening).await?;

        let ctx = adapter_judge_context(4, 1_002, 20_000, 19_000, 21_000, None);
        for ((mut reads, resolved), req) in prepared.drain(..4).zip([&put_hit, &absent_hit, &unchanged_p1, &expiring_before]) {
            assert!(
                pipeline.judge_preresolved(resolved, &mut reads, req, false, ctx, EPOCH, u64::MAX)?.is_none(),
                "must conservatively decline conflicted or expired-window adapter submit"
            );
        }

        // Advance predecessor beyond readable_window (60_000_000 us) so Guard::Unchanged { since: 2 } retires.
        let late = adapter_write(4, vec![], vec![adapter_put_item(b"p1", b"late", b"v", "g1", 1)], None);
        let late_frame = Frame::at(Version(4)).granted(rtdb_tx::transact::GrantedTime {
            predecessor: Some(Timestamp(1_002)),
            request: rtdb_tx::system_time::TimeReq::Observed(100_000_000),
            lead: None,
        }).with_witnessed_lower(Timestamp(99_000_000)).with_census_moment(Timestamp(100_000_000));
        decide_at(&mut pipeline, &store, late_frame, &late).await?;
        let (mut reads, resolved) = prepared.pop().unwrap();
        let late_ctx = adapter_judge_context(5, 100_000_000, 100_001_000, 100_000_500, 100_001_000, None);
        assert!(
            pipeline.judge_preresolved(resolved, &mut reads, &unchanged_p2_retiring, false, late_ctx, EPOCH, u64::MAX)?.is_none(),
            "must decline when Guard::Unchanged basis retires beyond readable_window"
        );
        Ok(())
    }

    #[tokio::test]
    async fn judge_preresolved_excludes_unsafe_typed_adapter_submits() -> Result<()> {
        use rtdb_submit::submit::{HistoryWindow, Mutation, PutRow, Term};

        let store = rtdb_unit_store::memory::writer();
        let (pipeline, buffers, mut admission) = setup_adapter_pipeline(&store, false, false).await?;
        let snapshot = pipeline.decision_snapshot()?;

        let commit_time_put = Mutation::Put {
            table: adapter_items_table(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: b"p1".to_vec(), suffix: b"ct".to_vec() },
                units: Default::default(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [("count".to_owned(), Term::CommitTime { plus_micros: 0 })].into(),
            },
        };
        let commit_pos_put = Mutation::Put {
            table: adapter_items_table(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: b"p1".to_vec(), suffix: b"cp".to_vec() },
                units: Default::default(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [("count".to_owned(), Term::CommitPosition)].into(),
            },
        };
        let erase = Mutation::Erase(rtdb_submit::submit::EraseScope { scope_keys: [b"unit-0001".to_vec()].into() });
        let cases = [
            adapter_write(30, vec![], vec![commit_time_put], None),
            adapter_write(31, vec![], vec![commit_pos_put], None),
            adapter_write(32, vec![], vec![adapter_put_item(b"p1", b"nb", b"v", "g1", 1)], Some(HistoryWindow::NotBefore(Timestamp(500)))),
            adapter_write(33, vec![], vec![adapter_put_item(b"p1", b"bt", b"v", "g1", 1)], Some(HistoryWindow::Between { not_before: Timestamp(500), before: Timestamp(1_000_000) })),
            adapter_write(36, vec![], vec![erase], None),
        ];
        for req in cases {
            let (_, resolved) = snapshot.prefetch(&Arc::new(req), &[], &NoClaims, None, None, Some(EPOCH), &buffers, &mut admission, None).await?;
            assert!(resolved.is_none(), "unsafe adapter submit must not pre-resolve");
        }

        // Temporal (valid_time = true) and expiring (expires = true) tables must never pre-resolve.
        for (valid_time, expires) in [(true, false), (false, true)] {
            let s = rtdb_unit_store::memory::writer();
            let (p, b, mut adm) = setup_adapter_pipeline(&s, valid_time, expires).await?;
            let snap = p.decision_snapshot()?;
            let req = adapter_write(35, vec![], vec![adapter_put_item(b"p1", b"t1", b"v", "g1", 1)], None);
            let (_, resolved) = snap.prefetch(&Arc::new(req), &[], &NoClaims, None, None, Some(EPOCH), &b, &mut adm, None).await?;
            assert!(resolved.is_none(), "temporal/expiring typed table must not pre-resolve");
        }
        Ok(())
    }
}
