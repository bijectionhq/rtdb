//! The writer actor's speculative head (`RECONCILED.md` §3.4).
//!
//! Execution never waits for durability; only replies do. The writer decides each request against
//! a speculative head: the durable head with every staged write decided but not yet acknowledged
//! on top. When the log acknowledges a position, every decision through it becomes durable and
//! its receipt is released.
//! If the writer discards the suffix, it reports withdrawal for decisions definitely absent from the log and an unknown outcome for appends that may have landed.

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Weak};

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{
    live::StagedWrite,
    history::DbHead,
    persisted::{ReadFootprint, ReadKey, ReadSet, prefetch},
    catalog::Admission,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_budget::memory::MemoryBudget;
use rtdb_keys::claims::ClaimVerifier;
use rtdb_tx::{
    decide::{DecisionContext, Dispatched, WriteContext, dispatch_request, read_keys as dispatch_read_keys},
    request::{PublicationDecision, Request},
    transact::{
        Decision, Frame, GrantedTime, HeadState, Lookup, Metadata, PreparedAppend,
        Receipt, ResolvedTransact, ScopedTransact, GuardedWrite, TransactState,
        TransactionRecord, TxKey, read_keys_for_write,
    },
};
use rtdb_value::{
    coord::{Cut as Basis, SpeculativeGeneration, TimedCut as Cut, Version},
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

/// The outcome of dispatching any closed [`Request`] through [`SpeculativeHead::decide_kernel`].
#[derive(Debug)]
pub enum SpeculationDecision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the durable head.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and receipts nothing.
    NotYet { retry_after: std::time::Duration },
    /// Append `entry` at `position`, in position order.
    Append { position: u64, entry: rtdb_history::Entry },
    /// The trie-catalog decision for a [`Request::Publication`].
    Publication(PublicationDecision),
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

impl From<Decision> for SpeculationDecision {
    fn from(decision: Decision) -> Self {
        match decision {
            Decision::Answer(receipt) => Self::Answer(receipt),
            Decision::NotYet { retry_after } => Self::NotYet { retry_after },
            Decision::Append { position, entry } => Self::Append { position, entry },
            Decision::NeedReads(keys) => Self::NeedReads(keys),
        }
    }
}

/// Bounds the suffix a caller can bring forward while keeping decisions available across their acknowledgements.
const KEPT_DECISIONS: usize = 256;
const KEPT_DECISION_BYTES: u64 = 8 * 1024 * 1024;

struct WrittenDecision {
    footprint: ReadFootprint,
    write: Arc<StagedWrite>,
    bytes: u64,
}

/// Which speculative head a [`DecisionSnapshot`] was taken of: the head's generation, which every change other than a
/// staged decision or its acknowledgement ends, and the position its cut ends at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotMark {
    pub(crate) generation: SpeculativeGeneration,
    pub(crate) position: u64,
}

/// Passive: the speculative head as the writer last published it, shared by typed reads and callers prefetching writes.
/// Both read on the caller's task.
pub(crate) struct DecisionSnapshot {
    pub(crate) mark: SnapshotMark,
    head: HeadState,
    /// Only the live head owns this generation's strong reference.
    live: Weak<()>,
    memory: Arc<MemoryBudget>,
    adapter_receipt_retention: std::time::Duration,
    legal_erasure_bound: std::time::Duration,
}

impl DecisionSnapshot {
    pub(crate) fn head(&self) -> &HeadState { &self.head }

    pub(crate) fn is_live(&self) -> bool { self.live.strong_count() != 0 }

    /// Every read a decision of `request` makes at this snapshot, round by round as the pure decision asks for them,
    /// charged to `admission`. The decision itself is discarded: the writer decides again at its own head with these
    /// reads brought forward ([`ReadSet::touched`], [`ReadSet::rebase`]).
    pub(crate) async fn prefetch(
        &self, request: &GuardedWrite, features: &[&str], claims: &(dyn ClaimVerifier + Sync),
        visibility: Option<&rtdb_value::labels::DecisionVisibility>, buffers: &Arc<BufferPool>,
        admission: &mut Admission,
    ) -> Result<ReadSet> {
        let kernel = Request::Write(Box::new(request.clone()));
        let cut = self.head.cut();
        let keys = dispatch_read_keys(&self.head, &kernel, None)?;
        let mut reads = prefetch(&self.head, buffers, &keys, cut, admission).await?;
        loop {
            let mut write = WriteContext::new(features, claims, None).with_visibility(visibility);
            write.adapter_receipt_retention = self.adapter_receipt_retention;
            write.legal_erasure_bound = self.legal_erasure_bound;
            let frame = Frame::at(Version(self.mark.position + 1)).with_commit_ts(cut.system_time);
            let context = DecisionContext::for_write(frame, cut.system_time, write);
            let more = match dispatch_request(&self.head, &self.memory, &reads, &kernel, context)? {
                Dispatched::NeedReads(more) => more,
                Dispatched::Answered(_) | Dispatched::NotYet { .. } | Dispatched::Decided(..) | Dispatched::Publication(_) => {
                    return Ok(reads);
                }
            };
            reads.merge(prefetch(&self.head, buffers, &more, cut, admission).await?)?;
        }
    }
}

struct InFlight {
    position: u64,
    key: TxKey,
    tx: ResolvedTransact,
    write: Arc<StagedWrite>,
    meta: Arc<DbHead>,
    cut: Cut,
}

/// The writer actor's transient speculative head over the durable [`TransactState`].
pub struct SpeculativeHead {
    durable: TransactState,
    /// The staged writes of every unacknowledged decision, by the position each publishes at.
    staged: VecDeque<(u64, Arc<StagedWrite>)>,
    /// The metadata once every staged write publishes.
    meta: Arc<DbHead>,
    /// The cut of the last decision.
    cut: Cut,
    in_flight: VecDeque<InFlight>,
    /// Keys decided but not yet durable.
    deciding: BTreeMap<TxKey, u64>,
    max_in_flight: usize,
    /// The bytes a decision's staged write may hold, set by [`Self::within_room`] for one decision
    /// and unbounded otherwise.
    staging_room: u64,
    /// The erases of the database's lineage chain, which every head a decision reads applies.
    erasures: Arc<LineageErasures>,
    deadline_index: Option<(rtdb_log::DatabaseLog, rtdb_store::register::RegisterStore)>,
    /// Ends with every change to the head other than a staged decision or its acknowledgement.
    generation: SpeculativeGeneration,
    live: Arc<()>,
    /// What the latest decisions wrote, in position order, across both sides of the acknowledgement boundary.
    written: VecDeque<WrittenDecision>,
    written_bytes: u64,
}

impl SpeculativeHead {
    /// `durable` is the folded state through the log's committed end. `max_in_flight` bounds
    /// the speculative suffix.
    pub fn new(durable: TransactState, max_in_flight: usize) -> Result<Self> {
        Ok(Self {
            meta: Arc::clone(&durable.head().meta),
            cut: durable.cut(),
            durable,
            staged: VecDeque::new(),
            in_flight: VecDeque::new(),
            deciding: BTreeMap::new(),
            max_in_flight: max_in_flight.max(1),
            staging_room: u64::MAX,
            erasures: LineageErasures::none(),
            deadline_index: None,
            generation: SpeculativeGeneration { incarnation: uuid::Uuid::new_v4().into_bytes(), generation: 0 },
            live: Arc::new(()),
            written: VecDeque::new(),
            written_bytes: 0,
        })
    }

    pub(crate) fn with_deadline_index(
        mut self, log: rtdb_log::DatabaseLog, objects: rtdb_store::register::RegisterStore,
    ) -> Self {
        self.deadline_index = Some((log, objects));
        self
    }

    pub(crate) async fn settle_deadline_reads(
        &self, head: &HeadState, reads: &mut ReadSet, admission: &mut Admission,
    ) -> Result<()> {
        if (head.meta.last_restore_marker().is_some() || !head.meta.ancestors().is_empty())
            && let Some((log, objects)) = &self.deadline_index
        {
            reads.settle_deadline_reads(log, objects, self.durable.cut(), admission).await?;
        }
        Ok(())
    }

    /// Reads every later decision under `erasures`, the lineage chain's erases as its database last read them.
    pub fn set_lineage_erasures(&mut self, erasures: Arc<LineageErasures>) {
        if !Arc::ptr_eq(&self.erasures, &erasures) {
            self.erasures = erasures;
            self.next_generation();
        }
    }

    /// Ends every [`DecisionSnapshot`] taken so far: a read set prefetched at one is read again at the writer's head.
    pub(crate) fn next_generation(&mut self) {
        self.generation.generation = self.generation.generation.checked_add(1).expect("speculative generation exhausted");
        self.live = Arc::new(());
        self.written.clear();
        self.written_bytes = 0;
    }

    pub(crate) fn generation(&self) -> SpeculativeGeneration { self.generation }

    /// The head as a caller may prefetch at it: the speculative head, its position and generation.
    pub(crate) fn decision_snapshot(&self) -> Result<DecisionSnapshot> {
        Ok(DecisionSnapshot {
            mark: SnapshotMark { generation: self.generation, position: self.predecessor().basis.position() },
            head: self.speculative()?,
            live: Arc::downgrade(&self.live),
            memory: Arc::clone(self.durable.memory()),
            adapter_receipt_retention: self.durable.adapter_receipt_retention(),
            legal_erasure_bound: self.durable.legal_erasure_bound(),
        })
    }

    /// The exact ordered suffix above this snapshot, while it remains in the same generation and within the
    /// retained window. An acknowledgement does not change the suffix's decisions.
    fn written_since(&self, mark: SnapshotMark) -> Option<impl Iterator<Item = &WrittenDecision> + Clone> {
        let head = self.predecessor().basis.position();
        if mark.generation != self.generation || mark.position > head {
            return None;
        }
        let written = self.written.iter().filter(move |write| write.footprint.position() > mark.position);
        let contiguous = written.clone().zip(mark.position + 1..)
            .all(|(write, expected)| write.footprint.position() == expected);
        let through = mark.position + written.clone().count() as u64;
        (contiguous && through == head).then_some(written)
    }

    /// The footprints and events of the same contiguous decisions, including recently acknowledged ones.
    pub(crate) fn staged_since(&self, mark: SnapshotMark) -> Option<(Vec<&ReadFootprint>, Vec<&StagedWrite>)> {
        Some(self.written_since(mark)?
            .map(|decision| (&decision.footprint, decision.write.as_ref()))
            .unzip())
    }

    /// The acknowledged state. Reads and `TxStatus` use only this.
    pub fn durable(&self) -> &TransactState { &self.durable }
    pub fn durable_mut(&mut self) -> &mut TransactState {
        self.next_generation();
        &mut self.durable
    }
    /// Replaces the physical representation of the acknowledged prefix at exactly the cut already folded.
    pub(crate) fn rebase_acknowledged(&mut self, head: HeadState) -> Result<()> {
        self.durable.rebase(head)
    }

    /// A witness advances the clock lower bound without changing the rows read at a snapshot.
    pub(crate) fn fold_witness(&mut self, lo: Timestamp) -> Result<()> {
        self.durable.fold_control(|meta| Ok(meta.witnessed(lo)))?;
        self.update_staged_meta(|meta| Ok(Arc::new(meta.witnessed(lo))))
    }

    /// The durable state, as a shard writer that ended hands it back for disposal (SHARD-v1 §8 step 4).
    pub fn into_durable(self) -> TransactState { self.durable }

    /// The metadata the next decision resolves over: the last staged decision's while writes are in flight,
    /// or the durable head's while nothing is staged.
    pub fn meta(&self) -> &DbHead {
        if self.staged.is_empty() { &self.durable.head().meta } else { &self.meta }
    }

    /// Folds what a control frame carries ([`rtdb_tx::transact::TransactState::fold_control`]) into the durable head
    /// and into the metadata every staged decision publishes.
    pub fn fold_control(&mut self, fold: impl Fn(&DbHead) -> Result<DbHead>) -> Result<()> {
        self.next_generation();
        self.durable.fold_control(&fold)?;
        self.update_staged_meta(|meta| fold(meta.as_ref()).map(Arc::new))
    }

    /// Folds the metadata of home's global record at `version` that names no row on a shard other than home, stamped at
    /// home's cut, `version` and `time` (SHARD-v1 V6, [`rtdb_tx::transact::TransactState::fold_global`]), into the
    /// durable head and into the metadata every staged decision publishes.
    pub fn fold_global(&mut self, metadata: &Metadata, version: u64, time: Timestamp) -> Result<()> {
        if !metadata.folds_globally() {
            return Ok(());
        }
        self.next_generation();
        self.durable.fold_global(metadata, version, time)?;
        self.update_staged_meta(|meta| metadata.fold_global(meta, version, time).map(Arc::new))
    }

    fn update_staged_meta(&mut self, update: impl Fn(&Arc<DbHead>) -> Result<Arc<DbHead>>) -> Result<()> {
        self.meta = update(&self.meta)?;
        for in_flight in &mut self.in_flight {
            in_flight.meta = update(&in_flight.meta)?;
        }
        Ok(())
    }

    /// The highest position decided.
    pub(crate) fn decided_through(&self) -> u64 {
        self.in_flight
            .iter()
            .map(|entry| entry.position)
            .chain([self.durable.cut().basis.position()])
            .max()
            .unwrap_or(0)
    }

    /// The cut the next decision reads its predecessor from.
    pub(crate) fn predecessor(&self) -> Cut {
        if self.staged.is_empty() { self.durable.head().cut() } else { self.meta.head() }
    }

    pub(crate) fn assign_witnessed_time(&self, witnessed: &rtdb_log::Witnessed) -> GrantedTime {
        use rtdb_tx::{system_time::TimeRefusal, time::{SystemTime, assign}};

        let predecessor = self.predecessor();
        let previous = (predecessor.basis.position() > 0)
            .then(|| SystemTime::from_persisted(predecessor.system_time))
            .transpose()
            .map_err(|_| TimeRefusal::Exhausted)?;
        assign(previous, witnessed).map(SystemTime::into_persisted).map_err(|_| TimeRefusal::Exhausted)
    }

    fn require_after_decided(&self, position: u64) -> Result<()> {
        if position <= self.decided_through() {
            return Err(order_error("A reserved position must follow every position the writer decided"));
        }
        Ok(())
    }

    pub(crate) fn in_flight(&self) -> usize { self.in_flight.len() }

    /// Runs `decide` with each staged write it would take bounded to `room` bytes.
    pub fn within_room<T>(&mut self, room: u64, decide: impl FnOnce(&mut Self) -> T) -> T {
        self.staging_room = room;
        let decided = decide(self);
        self.staging_room = u64::MAX;
        decided
    }

    /// The bytes the newest decision's staged write holds.
    pub fn newest_staged_bytes(&self) -> u64 {
        self.staged.back().map_or(0, |(_, write)| write.retained_batch_bytes())
    }

    /// The newest decision's staged write and its position: the candidate a reservation's turn is judged against (SHARD-v2 R40).
    pub fn newest_staged(&self) -> Option<(u64, &StagedWrite)> {
        self.staged.back().map(|(position, write)| (*position, write.as_ref()))
    }

    /// The head a decision of `request` reads at.
    pub fn read_head(&self, request: &GuardedWrite) -> Result<HeadState> {
        if request.validates_only() { self.durable_read() } else { self.speculative() }
    }

    /// The first-round keys of `request`.
    pub fn read_keys(&self, request: &GuardedWrite, authority: Option<ScopedTransact<'_>>) -> BTreeSet<ReadKey> {
        read_keys_for_write(&self.meta, self.durable.head().snapshot(), request, authority)
    }

    fn root(&self) -> HeadState {
        self.durable.head().with_lineage_erasures(Arc::clone(&self.erasures))
    }

    fn durable_read(&self) -> Result<HeadState> {
        let root = self.root();
        Ok(rtdb_fold_persisted::read::read(&root, None, root.cut())?.into_head())
    }

    fn speculative(&self) -> Result<HeadState> {
        if self.staged.is_empty() { return self.durable_read(); }
        let root = self.root();
        let staged = self.staged.iter().map(|(_, write)| Arc::clone(write)).collect::<Vec<_>>();
        let suffix = rtdb_fold_persisted::read::Suffix { writes: &staged, meta: &self.meta };
        Ok(rtdb_fold_persisted::read::read(&root, Some(suffix), root.cut())?.into_head())
    }

    fn push_staged(&mut self, position: u64, write: Arc<StagedWrite>, meta: Arc<DbHead>, cut: Cut) {
        self.staged.push_back((position, write));
        self.meta = meta;
        self.cut = cut;
    }

    pub(crate) fn is_deciding(&self, key: &[u8], namespace: Option<[u8; 32]>) -> bool {
        self.deciding.contains_key(&TxKey { namespace, key: key.to_vec() })
    }

    /// `TxStatus`: a key still in flight reports `rtdb/transaction-pending`.
    pub(crate) fn tx_status(&self, reads: &ReadSet, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Lookup<Receipt>> {
        if self.deciding.contains_key(&TxKey { namespace, key: key.to_vec() }) {
            return Err(pending_error());
        }
        self.durable.tx_status(reads, key, namespace)
    }

    /// The head and first-round read keys for any closed [`Request`].
    pub fn read_keys_for(
        &self,
        request: &Request,
        authority: Option<ScopedTransact<'_>>,
    ) -> Result<(HeadState, BTreeSet<ReadKey>)> {
        let head = match request {
            Request::Write(write) => self.read_head(write)?,
            Request::Source(_) | Request::Resolve(_) | Request::Router(_) | Request::RouterCalibration(_) | Request::Anchors(_) => self.speculative()?,
            Request::Publication(_) => self.durable_read()?,
        };
        let keys = dispatch_read_keys(&head, request, authority)?;
        Ok((head, keys))
    }

    /// Dispatches any closed [`Request`] through the single exhaustive `rtdb_tx::decide::dispatch_request`
    /// and stages transaction decisions on the speculative head.
    pub fn decide_kernel(
        &mut self,
        request: &Request,
        reads: &ReadSet,
        context: DecisionContext<'_>,
    ) -> Result<SpeculationDecision> {
        self.decide_kernel_with_head(request, reads, context, None)
    }

    /// Applies a router decision against the same speculative cut with its projection catalog leaf held.
    pub(crate) fn decide_router_kernel(
        &mut self,
        request: &Request,
        reads: &ReadSet,
        context: DecisionContext<'_>,
        resident: &HeadState,
    ) -> Result<SpeculationDecision> {
        if !matches!(request, Request::Router(_) | Request::RouterCalibration(_)) || self.cut != resident.cut() {
            return Err(order_error("A router decision requires its resident speculative head"));
        }
        self.decide_kernel_with_head(request, reads, context, Some(resident))
    }

    fn decide_kernel_with_head(
        &mut self,
        request: &Request,
        reads: &ReadSet,
        mut context: DecisionContext<'_>,
        resident: Option<&HeadState>,
    ) -> Result<SpeculationDecision> {
        context.write.adapter_receipt_retention = self.durable.adapter_receipt_retention();
        context.write.legal_erasure_bound = self.durable.legal_erasure_bound();

        if let Request::Publication(_) = request {
            let head = self.durable_read()?;
            return match dispatch_request(&head, self.durable.memory(), reads, request, context)? {
                Dispatched::Publication(decision) => Ok(SpeculationDecision::Publication(decision)),
                _ => Err(order_error("Publication dispatch produced a transaction")),
            };
        }

        let identity = match request {
            Request::Write(write) => {
                let namespace = context.write.authority.map(|authority| authority.receipt_namespace);
                TxKey { namespace: write.receipt_namespace(namespace), key: write.key.clone() }
            }
            Request::Source(step) => step.retry()?.key().clone(),
            Request::Resolve(resolution) => resolution.retry().0,
            Request::Router(router) => router.retry()?,
            Request::RouterCalibration(router) => router.retry()?,
            Request::Anchors(commit) => commit.retry(),
            Request::Publication(_) => unreachable!("handled above"),
        };
        if self.deciding.contains_key(&identity) {
            return Err(pending_error());
        }
        if let Request::Write(write) = request
            && write.validates_only()
        {
            let position = self.durable.cut().basis.position();
            context.frame = Frame::at(Version(position));
            let head = self.durable_read()?;
            return match dispatch_request(&head, self.durable.memory(), reads, request, context)? {
                Dispatched::Answered(receipt) => Ok(SpeculationDecision::Answer(receipt)),
                Dispatched::NotYet { retry_after } => Ok(SpeculationDecision::NotYet { retry_after }),
                Dispatched::NeedReads(keys) => Ok(SpeculationDecision::NeedReads(keys)),
                Dispatched::Decided(..) | Dispatched::Publication(_) => {
                    Err(order_error("A validation cannot append"))
                }
            };
        }

        self.require_append_room()?;
        self.require_after_decided(context.frame.position.0)?;
        let frame = context.frame;
        let head = match resident {
            Some(resident) => resident.clone(),
            None => self.speculative()?,
        };
        let context = context.with_committed_fence_head(&self.durable.head().meta);
        let (prepared, write) = match dispatch_request(&head, self.durable.memory(), reads, request, context)? {
            Dispatched::Answered(receipt) => return Ok(SpeculationDecision::Answer(receipt)),
            Dispatched::NotYet { retry_after } => return Ok(SpeculationDecision::NotYet { retry_after }),
            Dispatched::NeedReads(keys) => return Ok(SpeculationDecision::NeedReads(keys)),
            Dispatched::Decided(prepared, write) => (prepared, write),
            Dispatched::Publication(_) => return Err(order_error("Transaction dispatch produced a publication")),
        };
        self.stage_decided(frame, identity, prepared, write).map(SpeculationDecision::from)
    }

    fn require_append_room(&self) -> Result<()> {
        if self.in_flight.len() >= self.max_in_flight {
            return Err(Anomaly::from_code(
                crate::errors::PIPELINE_FULL,
                "The writer has the maximum number of unacknowledged transactions",
            ));
        }
        Ok(())
    }

    /// Stages a decided append (`PreparedAppend` + `StagedWrite`) onto the speculative head.
    /// Non-terminal outcomes such as `NotYet` cannot reach this function by type.
    fn stage_decided(
        &mut self,
        frame: Frame,
        identity: TxKey,
        prepared: PreparedAppend,
        write: Arc<StagedWrite>,
    ) -> Result<Decision> {
        let position = frame.position.0;
        if write.retained_batch_bytes() > self.staging_room {
            return Err(rtdb_fold_persisted::catalog::WritePressure::UnpublishedBytes.into_anomaly());
        }
        let entry = prepared.entry()?;
        let cut = prepared.cut();
        let meta = Arc::clone(prepared.meta());
        let footprint = ReadFootprint::of(cut.basis.position(), &write)?;
        let TransactionRecord::Tx(tx) = prepared.into_record();
        self.push_staged(cut.basis.position(), Arc::clone(&write), Arc::clone(&meta), cut);
        let bytes = write.retained_batch_bytes();
        self.written_bytes = self.written_bytes.saturating_add(bytes);
        self.written.push_back(WrittenDecision { footprint, write: Arc::clone(&write), bytes });
        while self.written.len() > KEPT_DECISIONS || self.written_bytes > KEPT_DECISION_BYTES {
            let removed = self.written.pop_front().expect("a retained decision exceeds the bound");
            self.written_bytes -= removed.bytes;
        }
        self.deciding.insert(identity.clone(), position);
        self.in_flight.push_back(InFlight { position, key: identity, tx, write, meta, cut });
        Ok(Decision::Append { position, entry })
    }

    /// Folds every acknowledged decision through `through` into the durable state and returns
    /// their receipts in position order.
    pub fn acknowledge(&mut self, through: u64) -> Result<Vec<Receipt>> {
        let mut released = Vec::new();
        while self.in_flight.front().is_some_and(|entry| entry.position <= through) {
            let InFlight { key, tx, write, meta, cut, .. } = self.in_flight.pop_front().expect("checked front");
            released.push(self.durable.adopt_staged(&tx, write, meta, cut)?);
            self.deciding.remove(&key);
        }
        let durable = self.durable.cut().basis.position();
        while self.staged.front().is_some_and(|(position, _)| *position <= durable) {
            self.staged.pop_front();
        }
        if self.staged.is_empty() {
            self.meta = Arc::clone(&self.durable.head().meta);
            self.cut = self.durable.cut();
        }
        Ok(released)
    }

    /// Drops every unacknowledged decision and returns their keys.
    pub fn withdraw(&mut self) -> Vec<TxKey> {
        self.next_generation();
        self.deciding.clear();
        self.staged.clear();
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        self.in_flight.drain(..).map(|entry| entry.key).collect()
    }

    /// Drops the unacknowledged decisions at `position` and above, and keeps those below it: a cross-shard coordinator
    /// withdraws its own decision, which its `Xact` replaces, and keeps the decisions of the writes that share its append
    /// (SHARD-v2 §4 X4, R56). Returns the dropped keys.
    pub fn withdraw_from(&mut self, position: u64) -> Vec<TxKey> {
        self.next_generation();
        self.discard_unpublished_from(position)
    }

    /// The caller has neither exposed nor granted effects at this position.
    pub(crate) fn discard_unpublished_from(&mut self, position: u64) -> Vec<TxKey> {
        let mut dropped = Vec::new();
        while self.in_flight.back().is_some_and(|entry| entry.position >= position) {
            let entry = self.in_flight.pop_back().expect("checked back");
            self.deciding.remove(&entry.key);
            dropped.push(entry.key);
        }
        while self.staged.back().is_some_and(|(staged, _)| *staged >= position) {
            self.staged.pop_back();
        }
        match self.in_flight.back() {
            Some(kept) => {
                self.meta = Arc::clone(&kept.meta);
                self.cut = kept.cut;
            }
            None => {
                self.meta = Arc::clone(&self.durable.head().meta);
                self.cut = self.durable.cut();
            }
        }
        dropped
    }

    /// After [`Self::withdraw`]: folds one record committed beyond the acknowledged prefix.
    pub fn recover_decoded(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        self.recover_staged(position, record).map(|applied| applied.receipt)
    }

    /// [`Self::recover_decoded`], answering the write it staged with the receipt (SHARD-v2 R69: a share an owner folds
    /// publishes the write's automatic-expiry delta).
    pub fn recover_staged(&mut self, position: u64, record: TransactionRecord) -> Result<rtdb_tx::transact::Applied> {
        if !self.in_flight.is_empty() {
            return Err(order_error("Withdraw before recovering committed records"));
        }
        self.next_generation();
        let applied = self.durable.apply_staged(position, record)?;
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        Ok(applied)
    }

    /// After [`Self::withdraw`] and any [`Self::recover_decoded`]: resumes deciding from the durable prefix.
    pub(crate) fn resume(&mut self) -> Result<()> {
        if !self.in_flight.is_empty() {
            return Err(order_error("Withdraw before resuming"));
        }
        self.next_generation();
        self.staged.clear();
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        Ok(())
    }
}

fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

fn invalid_record() -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::INVALID_RESOLVED_TRANSACTION, "The record cannot be applied at the committed position")
}

fn pending_error() -> Anomaly {
    Anomaly::from_code(
        crate::errors::TRANSACTION_PENDING,
        "The timed transaction is waiting for a terminal record",
    )
}

#[cfg(test)]
mod tests {
    use {rtdb_value::coord::SpaceId, rtdb_budget::memory::MemoryBudget};
    use rtdb_fold_persisted::catalog::PageCache;
    use rtdb_tx::{
        decide::WriteContext,
        request::{PublicationRequest, SourceStep},
        transact::{CatalogEffect, Declaration, Effects, RowEffect, Window},
        transaction_api::TIMED_TRANSACT,
    };
    use rtdb_value::id::{EntityId, TableRef};

    use super::*;

    fn speculative(store: &Arc<UnitStore>) -> SpeculativeHead {
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([1; 16]),
            store,
            PageCache::new(MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        SpeculativeHead::new(TransactState::new(head, MemoryBudget::new(1 << 24)), 8).unwrap()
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

    /// SHARD-v2 §5.1 K10 (R56), §7(d): a read that observed a decided frame the fold-set check at the append then refused
    /// (`ShardWriter::cascade` withdraws from its version) sees its generation ended and the head's advanced, and cannot be
    /// brought forward over the withdrawn suffix; the decision below the refused one stays decided.
    #[tokio::test]
    async fn a_k9_withdrawal_of_an_observed_decided_frame_ends_the_generation_the_read_captured() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let before = head.decision_snapshot().unwrap();
        decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(6)), &delete(&[2; 16])).await.unwrap();
        let observed = head.decision_snapshot().unwrap();
        assert_eq!(observed.mark.position, 6, "the read observed the frame decided at 6");
        assert!(observed.is_live());
        assert!(head.staged_since(observed.mark).is_some(), "the head the read observed is still the head's");

        let dropped = head.withdraw_from(6);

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
        GuardedWrite {
            key: key.to_vec(),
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
        fn verify(&self, _: &rtdb_keys::claims::Claim) -> Result<rtdb_keys::claims::ClaimEvidence> {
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
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let kernel = Request::Write(Box::new(request.clone()));
        let (head, keys) = head_state.read_keys_for(&kernel, None)?;
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await?;
        let context = DecisionContext::for_write(frame, Timestamp(1_000), WriteContext::new(&[], &NoClaims, None));
        loop {
            match head_state.decide_kernel(&kernel, &reads, context)? {
                SpeculationDecision::NeedReads(more) => {
                    reads.merge(
                        rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await?,
                    )?;
                }
                SpeculationDecision::Answer(receipt) => return Ok(Decision::Answer(receipt)),
                SpeculationDecision::NotYet { retry_after } => return Ok(Decision::NotYet { retry_after }),
                SpeculationDecision::Append { position, entry } => return Ok(Decision::Append { position, entry }),
                SpeculationDecision::Publication(_) => unreachable!("write never produces publication"),
            }
        }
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
        let key = [1; 16];
        let decision = decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&key)).await?;
        assert!(matches!(decision, Decision::Append { position: 5, .. }));
        let committed = head.acknowledge(5)?.remove(0);
        let durable_head = head.durable().head();
        let keys = BTreeSet::from([TransactState::receipt_read_key(&key, None)]);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let prefetched = rtdb_fold_persisted::persisted::prefetch(durable_head, &storage, &keys, durable_head.cut(), &mut admission).await?;

        let Lookup::Found(found) = head.tx_status(&prefetched, &key, None)? else {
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
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let kernel = Request::Write(Box::new(timed));
        let (head, keys) = head_state.read_keys_for(&kernel, None).unwrap();
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let frame = Frame::at(Version(1)).granted(Ok(Timestamp(2_000))).with_commit_ts(Timestamp(5_000));
        let context = DecisionContext::for_write(frame, Timestamp(1_000), WriteContext::new(&[TIMED_TRANSACT], &NoClaims, None));
        loop {
            match head_state.decide_kernel(&kernel, &reads, context).unwrap() {
                SpeculationDecision::NeedReads(more) => {
                    reads.merge(rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await.unwrap()).unwrap();
                }
                SpeculationDecision::Append { position: 1, .. } => break,
                other => panic!("expected single-record append at position 1, got {other:?}"),
            }
        }
        assert_eq!(head_state.meta().census_fold().moment_time(), Timestamp(5_000));
        let receipts = head_state.acknowledge(1).unwrap();
        assert_eq!(receipts.len(), 1);
        match &receipts[0].outcome {
            rtdb_tx::transaction_api::settlement::Outcome::Refused { error } => assert_eq!(error.code.name, "rtdb/window-expired"),
            other => panic!("expected Refused(rtdb/window-expired), got {other:?}"),
        }
        assert_eq!(head_state.durable().head().meta.census_fold().moment_time(), Timestamp(5_000));
    }

    #[tokio::test]
    async fn decide_kernel_stages_source_and_a_write_and_evaluates_publication() {
        use {rtdb_value::object::ObjectName, rtdb_fold_persisted::catalog::publish::Publication};
        use rtdb_fold_core::erasure::LedgerMark;
        use rtdb_fold_persisted::catalog::PublishRecord;
        use rtdb_source_state::{
            CredentialRef, DecodeEnvironment, MapperSpec, RefusalPolicy, kind::SourceKindId,
        };
        use rtdb_value::coord::Lsn;

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head_state = speculative(&store);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&store),
            1 << 20,
            rtdb_effects::system::monotonic(),
        ));
        let budget = MemoryBudget::new(1 << 20);

        let source_req = Request::Source(SourceStep::Bind {
            retry_key: vec![1; 16],
            owner: [1; 16],
            kind: SourceKindId::Kafka,
            settings: vec![1, 2],
            credential: CredentialRef::new("source-cred").unwrap(),
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(Vec::new()),
            refusal_policy: RefusalPolicy::Halt,
            cursor: None,
            frontier: None,
            upstream: None,
            from_start: false,
        });
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let (head, keys) = head_state.read_keys_for(&source_req, None).unwrap();
        let reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let source_ctx = DecisionContext::for_kernel(Frame::at(Version(1)), Timestamp(1_000), Timestamp::MIN, &NoClaims);
        assert!(matches!(
            head_state.decide_kernel(&source_req, &reads, source_ctx).unwrap(),
            SpeculationDecision::Append { position: 1, .. }
        ));
        head_state.acknowledge(1).unwrap();

        let declare = GuardedWrite {
            then: vec![CatalogEffect::Declare { table: TableRef::new("public", "docs"), change: Declaration::Erasable }].into(),
            ..delete(&[2; 16])
        };
        assert!(matches!(
            decide_at(&mut head_state, &store, Frame::at(Version(2)), &declare).await.unwrap(),
            Decision::Append { position: 2, .. }
        ));
        head_state.acknowledge(2).unwrap();

        let input = ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([3; 32]), seq: 0 };
        let record = PublishRecord::new(
            &Publication {
                table_oid: 1,
                base: Lsn(2),
                inputs: vec![input],
                horizon: None,
                tail: None,
                outputs: Vec::new(),
                drop_markers_below: None,
                absorbs_erase: None,
            },
            Vec::new(),
        )
        .unwrap();
        let pub_req = Request::Publication(PublicationRequest::new(record, LedgerMark::empty()));
        let pub_ctx = DecisionContext::for_kernel(Frame::at(Version(3)), Timestamp::MIN, Timestamp::MIN, &NoClaims);
        let pub_decision = head_state
            .decide_kernel(&pub_req, &ReadSet::empty(head_state.durable().cut()), pub_ctx)
            .unwrap();
        assert!(matches!(
            pub_decision,
            SpeculationDecision::Publication(decision) if decision != PublicationDecision::Applied
        ));
    }

    #[tokio::test]
    async fn a_snapshot_is_brought_forward_by_the_decisions_staged_on_it_until_the_head_changes_otherwise() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let mark = head.decision_snapshot().unwrap().mark;
        assert_eq!(head.written_since(mark).unwrap().count(), 0);

        let next = mark.position + 1;
        decide_at(&mut head, &store, Frame::at(Version(next)), &delete(&[1; 16])).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(next + 1)), &delete(&[2; 16])).await.unwrap();
        let written = head.written_since(mark).unwrap();
        assert_eq!(written.map(|write| write.footprint.position()).collect::<Vec<_>>(), vec![next, next + 1]);
        let later = head.decision_snapshot().unwrap().mark;
        assert_eq!(later.position, next + 1);
        assert_eq!(head.written_since(later).unwrap().count(), 0);

        head.acknowledge(next).unwrap();
        assert_eq!(head.written_since(mark).unwrap().count(), 2, "an acknowledgement keeps the footprints");

        head.withdraw();
        assert!(head.written_since(mark).is_none());
        assert!(head.written_since(later).is_none());
    }

    #[tokio::test]
    async fn a_touched_point_is_brought_forward_in_memory_from_the_staged_write_as_the_head_reads_it() {
        use rtdb_fold_persisted::persisted::{ReadKey, prefetch};
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, rtdb_effects::system::monotonic()));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let mark = head.decision_snapshot().unwrap().mark;
        let request = Request::Write(Box::new(delete(&[1; 16])));
        let (at_snapshot, keys) = head.read_keys_for(&request, None).unwrap();
        let points: BTreeSet<ReadKey> = keys.into_iter().filter(|key| matches!(key, ReadKey::Point { .. })).collect();
        assert!(!points.is_empty(), "a delete by id reads its entity");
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
            let ReadKey::Point { table, iid } = key else { unreachable!("filtered to points") };
            assert_eq!(reads.point(table, *iid).unwrap(), fresh.point(table, *iid).unwrap(), "as the head reads it");
        }

        head.acknowledge(mark.position + 1).unwrap();
        let durable = head.durable().head().clone();
        head.fold_witness(now.cut().system_time).unwrap();
        head.rebase_acknowledged(durable).unwrap();
        let (written, staged) = head.staged_since(mark).unwrap();
        let touched = after_ack.touched(mark.position, &written);
        assert!(after_ack.bring_forward(touched, &staged, now.cut(), now.snapshot().lineage_erasures(), &mut admission).unwrap().is_empty());
        for key in &points {
            let ReadKey::Point { table, iid } = key else { unreachable!("filtered to points") };
            assert_eq!(after_ack.point(table, *iid).unwrap(), fresh.point(table, *iid).unwrap());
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
        let keys = BTreeSet::from([ReadKey::BatchTime { pos }, ReadKey::CutTime { pos }]);
        let base = prefetch(&snapshot.head, &buffers, &keys, snapshot.head.cut(), &mut admission).await.unwrap();
        decide_at(&mut head, &store, Frame::at(Version(pos)), &delete(&[1; 16])).await.unwrap();
        let staged_head = head.decision_snapshot().unwrap().head;
        let at = staged_head.cut();
        let fresh = prefetch(&staged_head, &buffers, &keys, at, &mut admission).await.unwrap();
        assert_eq!(fresh.batch_time(pos).unwrap(), Some(at.system_time));
        assert_eq!(fresh.cut_time(pos).unwrap(), Some(at.system_time));

        head.acknowledge(pos).unwrap();
        let (written, staged) = head.staged_since(snapshot.mark).unwrap();
        let mut reads = base;
        let touched = reads.touched(snapshot.mark.position, &written);
        assert!(reads.bring_forward(touched, &staged, at, staged_head.snapshot().lineage_erasures(), &mut admission).unwrap().is_empty());
        assert_eq!(reads.batch_time(pos).unwrap(), fresh.batch_time(pos).unwrap());
        assert_eq!(reads.cut_time(pos).unwrap(), fresh.cut_time(pos).unwrap());
    }

    #[tokio::test]
    async fn a_gap_above_the_snapshot_leaves_nothing_to_bring_forward() {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let mut head = speculative(&store);
        let mark = head.decision_snapshot().unwrap().mark;
        decide_at(&mut head, &store, Frame::at(Version(mark.position + 3)), &delete(&[1; 16])).await.unwrap();
        assert!(head.written_since(mark).is_none());
    }
}
