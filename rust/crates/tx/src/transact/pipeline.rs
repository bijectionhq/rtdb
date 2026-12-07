//! The writer's commit pipeline (DESIGN.md, "Write-path performance rules").
//!
//! Execution never waits for durability; only replies do. The writer decides each `Transact`
//! against a speculative head: the durable head with every staged write decided but not yet
//! acknowledged on top (`Snapshot::with_staged`). It hands the driver one record per
//! transaction at increasing positions, which the driver appends in position order and may group
//! into one log request. When the log acknowledges a position, every decision through it
//! becomes durable and its receipt is released. If an append fails or the writer's epoch is in
//! doubt, the unacknowledged suffix is withdrawn: its callers learn that the outcome is unknown and
//! recover with `TxStatus` by key. Nothing acknowledged depends on a withdrawn decision, because
//! decisions are made, acknowledged and withdrawn in position order.
//!
//! A decision reads only what the writer prefetched for it. When it needs more, the pipeline
//! answers [`Decision::NeedReads`] and stages nothing; the writer prefetches those keys at
//! [`TransactPipeline::read_head`] into the same admission and decides again with the same clock
//! sample.
//!
//! # Timed writes
//!
//! Every position is a reservation the caller took from its database's sequencer before deciding
//! (bounded-writer-cutover §7.1): the pipeline keeps no counter, and only checks that each
//! decision's position follows every position it has already decided.
//!
//! A timed write (`window.before`) at position `p` publishes at its terminal record at `p + 1`:
//! `Settle` when the original record was durable before the cutoff, else `Refuse`. The terminal
//! record can only be produced after `p` is acknowledged, so the caller reserves `p + 1` with `p`
//! ([`Frame::terminal`], [`Transact::takes_terminal`]) and the pipeline keeps deciding: later
//! decisions assume the write will settle, and their positions follow `p + 1`. The driver appends in position order, so nothing after the reserved position is
//! appended before [`TransactPipeline::terminal`] fills it; the terminal record and the waiting
//! decisions then go out in one group. On the rare `Refuse`, every decision after `p + 1` assumed
//! effects that will not publish. None of them can have been appended (the hole blocked them), so
//! the pipeline drops them and returns their requests' keys to be decided again: their outcome is
//! not unknown, and the caller completes or reuses their reservations.
use rtdb_fold_persisted::meta::FoldMetaView;
use std::collections::{BTreeMap, VecDeque};

use rtdb_fold_persisted::live::StagedWrite;

use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{FoldMeta, FoldMetaEffect, HeadState, Staged, stage};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
use super::state::{Input, Resolved, Settlement, refused_terminal};
use super::*;
use rtdb_value::coord::Version;

/// What the pipeline asks the driver to do with one request.
#[derive(Debug)]
pub enum Decision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the
    /// durable head. Nothing is appended.
    Answer(Receipt),
    /// Append `record` at `position`, in position order. Reply with the receipt that
    /// [`TransactPipeline::acknowledge`] releases once `position` is durable.
    Append { position: u64, record: Bytes },
    /// Prefetch these keys at [`TransactPipeline::read_head`] and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

/// The outcome of dispatching any closed [`crate::request::Request`] through [`TransactPipeline::decide_kernel`].
#[derive(Debug)]
pub enum PipelineDecision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the durable head.
    Answer(Receipt),
    /// Append `record` at `position`, in position order.
    Append { position: u64, record: Bytes },
    /// The trie-catalog decision for a [`crate::request::Request::Publication`].
    Publication(crate::request::PublicationDecision),
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

impl From<Decision> for PipelineDecision {
    fn from(decision: Decision) -> Self {
        match decision {
            Decision::Answer(receipt) => Self::Answer(receipt),
            Decision::Append { position, record } => Self::Append { position, record },
            Decision::NeedReads(keys) => Self::NeedReads(keys),
        }
    }
}

/// The system time a grant assigned a decision (SHARD-v1 §5): the sequencer's `assign` against the database-wide
/// predecessor and the grant's floor, or the refusal `assign` answered, which the decision reports where it would have
/// assigned its time.
pub type GrantedTime = std::result::Result<Timestamp, crate::system_time::TimeRefusal>;

/// The versions one decision takes, granted to the caller (SHARD-v1 §3 step 2): its record's, and for a timed write
/// its terminal record's, granted together with it and directly after it. A frame from a grant also carries the time
/// the grant assigned; a frame without one decides its time against the speculative head, as every frame did before
/// the sequencer granted times.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub position: Version,
    pub terminal: Option<Version>,
    pub time: Option<GrantedTime>,
    /// The batch's recorded keeper-witnessed commit time for census moments.
    pub commit_ts: Option<Timestamp>,
}

impl Frame {
    /// The frame of a decision that publishes at its own version.
    pub fn at(position: Version) -> Self { Self { position, terminal: None, time: None, commit_ts: None } }

    /// The frame of a timed write at `position`, whose terminal record takes the next version.
    pub fn timed(position: Version) -> Result<Self> {
        Ok(Self { position, terminal: Some(Version(position.0.checked_add(1).ok_or_else(exhausted)?)), time: None, commit_ts: None })
    }

    /// This frame with the time its grant assigned.
    pub fn granted(self, time: GrantedTime) -> Self { Self { time: Some(time), ..self } }

    /// This frame with the keeper-witnessed commit time recorded for its batch.
    pub fn with_commit_ts(self, commit_ts: Timestamp) -> Self { Self { commit_ts: Some(commit_ts), ..self } }
}

/// A transaction's identity: its receipt namespace (scoped transacts) and idempotency key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TxKey {
    pub namespace: Option<[u8; 32]>,
    pub key: Vec<u8>,
}

/// The terminal record of a timed write, from [`TransactPipeline::terminal`].
pub struct Terminal {
    /// Append `record` at `position`; it fills the reserved slot and unblocks later appends.
    pub position: u64,
    pub record: Bytes,
    /// On `Refuse`: later decisions that assumed the write would settle. They were never
    /// appended; decide their requests again. Empty on `Settle`.
    pub redecide: Vec<TxKey>,
    /// The timed write's effects, which publish on `Settle` though its record doesn't name them. Empty on `Refuse`.
    pub settled: Vec<Effect>,
}

enum Entry {
    /// An ordinary decision, adopted as decided on acknowledgement.
    Untimed { tx: ResolvedTransact, write: Arc<StagedWrite>, meta: Arc<FoldMeta>, cut: Cut },
    Funded { record: TransactionRecord },
    /// A timed write's original record. It publishes at its terminal record.
    TimedTx { record: TransactionRecord },
    /// A timed write's `Settle` or `Refuse`.
    Terminal { record: TransactionRecord },
}

struct InFlight {
    position: u64,
    key: TxKey,
    entry: Entry,
}

/// A timed write waiting for its terminal record, with the staged write it publishes on `Settle`.
struct Timed {
    prepared: PreparedAppend,
    write: Arc<StagedWrite>,
}

struct TimedStoreDecisionInput<'a> {
    frame: Frame,
    request: &'a Transact,
    now: Timestamp,
    features: &'a [&'a str],
    cutoff: TimedLogCutoff,
    derive_work_capacity: u64,
}

pub struct TransactPipeline {
    durable: TransactState,
    /// The staged writes of every unacknowledged decision, by the position each publishes at.
    staged: VecDeque<(u64, Arc<StagedWrite>)>,
    /// The metadata once every staged write publishes.
    meta: Arc<FoldMeta>,
    /// The cut of the last decision.
    cut: Cut,
    in_flight: VecDeque<InFlight>,
    /// Keys decided but not yet durable.
    deciding: BTreeMap<TxKey, u64>,
    timed: BTreeMap<u64, Timed>,
    max_in_flight: usize,
    /// The bytes a decision's staged write may hold, set by [`Self::within_room`] for one decision and unbounded otherwise.
    staging_room: u64,
    /// The erases of the database's lineage chain, which every head a decision reads applies, so that a constraint
    /// or a predecessor never counts a version an erase hides.
    erasures: Arc<rtdb_fold_core::erase_mask::LineageErasures>,
}

impl TransactPipeline {
    /// `durable` is the folded state through the log's committed end. `max_in_flight` bounds
    /// the speculative suffix.
    pub fn new(durable: TransactState, max_in_flight: usize) -> Result<Self> {
        if durable.pending.is_some() {
            return Err(Anomaly::fault("rtdb/transaction-pending",
                "Order the recovered timed write's refusal before opening the pipeline"));
        }
        Ok(Self {
            meta: Arc::clone(&durable.head().meta),
            cut: durable.cut(),
            durable,
            staged: VecDeque::new(),
            in_flight: VecDeque::new(),
            deciding: BTreeMap::new(),
            timed: BTreeMap::new(),
            max_in_flight: max_in_flight.max(1),
            staging_room: u64::MAX,
            erasures: rtdb_fold_core::erase_mask::LineageErasures::none(),
        })
    }

    /// Reads every later decision under `erasures`, the lineage chain's erases as its database last read them.
    pub fn set_lineage_erasures(&mut self, erasures: Arc<rtdb_fold_core::erase_mask::LineageErasures>) {
        self.erasures = erasures;
    }

    /// The acknowledged state. Reads and `TxStatus` use only this.
    pub fn durable(&self) -> &TransactState { &self.durable }
    pub fn durable_mut(&mut self) -> &mut TransactState { &mut self.durable }

    /// The metadata the next decision resolves over: the last staged decision's while writes are in flight,
    /// or the durable head's while nothing is staged.
    pub fn meta(&self) -> &FoldMeta {
        if self.staged.is_empty() { &self.durable.head().meta } else { &self.meta }
    }

    pub fn into_durable(self) -> TransactState { self.durable }

    /// Raises the store history floor in the durable head and in the metadata every staged decision publishes, so neither
    /// the next decision nor the adoption of an acknowledged one reverts it.
    pub fn reclaim_store_history(&mut self, keep_from: u64) -> Result<()> {
        self.fold_control(FoldMetaEffect::ReclaimStoreHistory { keep_from })
    }

    /// Folds a control record's effect into the durable head and into the metadata every staged decision publishes, so
    /// neither the next decision nor the adoption of an acknowledged one drops it.
    pub fn fold_control(&mut self, effect: FoldMetaEffect) -> Result<()> {
        self.durable.fold_control(effect.clone())?;
        self.update_staged_meta(|meta| meta.apply(effect.clone()).map(Arc::new))
    }

    /// Folds the metadata effect of home's global record on a shard other than home (SHARD-v1 V6), stamped at `time`,
    /// the system time home's record took ([`TransactState::fold_global`]).
    pub fn fold_global(&mut self, effect: FoldMetaEffect, time: Timestamp, commit_ts: Timestamp) -> Result<()> {
        self.durable.fold_global(effect.clone(), time, commit_ts)?;
        self.update_staged_meta(|meta| {
            let mut next = meta.apply_global(effect.clone(), time)?;
            if let FoldMetaEffect::RevokeCustodyGroup { group } = &effect {
                next.census_fold_mut().advance_moment_time(commit_ts);
                next.census_fold_mut().revoke_custody_group(*group)?;
            }
            Ok(Arc::new(next))
        })
    }

    pub fn compact_writer_history(&mut self, oldest: u64) -> Result<()> {
        if oldest == 0 { return Ok(()); }
        let compact = |meta: &Arc<FoldMeta>| meta.compact_writer_history(oldest).map(Arc::new);
        let head = self.durable.head().clone();
        self.durable.rebase(HeadState { meta: compact(&head.meta)?, ..head })?;
        self.update_staged_meta(compact)
    }

    fn update_staged_meta(&mut self, update: impl Fn(&Arc<FoldMeta>) -> Result<Arc<FoldMeta>>) -> Result<()> {
        self.meta = update(&self.meta)?;
        for in_flight in &mut self.in_flight {
            if let Entry::Untimed { meta, .. } = &mut in_flight.entry { *meta = update(meta)?; }
        }
        for timed in self.timed.values_mut() {
            timed.prepared.meta = update(&timed.prepared.meta)?;
        }
        Ok(())
    }

    pub fn last_store_reading(&self) -> Option<Timestamp> { self.meta.last_store_reading() }

    /// The highest position the pipeline has decided or holds for a terminal record; a caller's
    /// next reservation lies above it.
    pub fn decided_through(&self) -> u64 {
        self.in_flight.iter().map(|entry| entry.position)
            .chain(self.timed.keys().map(|position| position.saturating_add(1)))
            .chain([self.durable.cut().basis.position()])
            .max().unwrap_or(0)
    }

    /// The cut the next decision reads its predecessor from: the speculative head's, the last staged decision's, or
    /// the durable head's while nothing is staged. A grant assigns the next time after it (SHARD-v1 §5).
    pub fn predecessor(&self) -> Cut {
        if self.staged.is_empty() { self.durable.head().cut() } else { self.meta.head() }
    }

    pub fn assign_witnessed_time(&self, witnessed: &rtdb_log::Witnessed) -> GrantedTime {
        use crate::{system_time::TimeRefusal, time::{SystemTime, assign}};

        let predecessor = self.predecessor();
        let previous = (predecessor.basis.position() > 0)
            .then(|| SystemTime::from_persisted(predecessor.system_time))
            .transpose()
            .map_err(|_| TimeRefusal::Exhausted)?;
        assign(previous, witnessed).map(SystemTime::into_persisted).map_err(|_| TimeRefusal::Exhausted)
    }

    fn require_after_decided(&self, position: u64) -> Result<()> {
        if position <= self.decided_through() {
            return Err(order_error("A reserved position must follow every position the pipeline decided"));
        }
        Ok(())
    }

    pub fn in_flight(&self) -> usize { self.in_flight.len() }

    /// Runs `decide` with each staged write it would take bounded to `room` bytes: a larger one refuses
    /// `Overloaded{UnpublishedBytes}` before it takes its position, as admission would have had it known the rows' size.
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

    /// The head a decision of `request` reads at: a validation answers at the durable head and
    /// never reveals an unacknowledged decision; everything else decides at the speculative head.
    pub fn read_head(&self, request: &Transact) -> Result<HeadState> {
        if request.validates_only() { self.durable_read() } else { self.speculative() }
    }

    /// The first-round keys of `request`; see [`TransactState::read_keys`].
    pub fn read_keys(&self, request: &Transact, authority: Option<ScopedTransact<'_>>) -> BTreeSet<ReadKey> {
        state::read_keys(&self.meta, &self.durable.head().snapshot, request, authority)
    }

    /// The durable head under this pipeline's lineage erasures, the root every decision reads through the read law.
    fn root(&self) -> HeadState { self.durable.head().with_lineage_erasures(Arc::clone(&self.erasures)) }

    /// The durable head through the read law: what a validation and a maintenance decision read.
    fn durable_read(&self) -> Result<HeadState> {
        let root = self.root();
        Ok(rtdb_fold_persisted::read::read(&root, None, root.cut())?.into_head())
    }

    /// The durable root and the staged suffix above it through the read law: what a decision reads.
    fn speculative(&self) -> Result<HeadState> {
        if self.staged.is_empty() { return self.durable_read(); }
        let root = self.root();
        let staged = self.staged.iter().map(|(_, write)| Arc::clone(write)).collect::<Vec<_>>();
        let suffix = rtdb_fold_persisted::read::Suffix { writes: &staged, meta: &self.meta };
        Ok(rtdb_fold_persisted::read::read(&root, Some(suffix), root.cut())?.into_head())
    }

    pub fn next_closure_scan_route(&self, reads: &ReadSet, after: Option<ClosureRoute>) -> Result<Lookup<Option<ClosureRoute>>> {
        let head = self.speculative()?;
        let reads = db_writer::Reads::new(reads, &head);
        let view = state::View { head: &head, cut: self.cut, reads: &reads, settlement: Settlement::Ready };
        let result = address_close::scan::next_route(&view, after);
        let misses = reads.misses();
        if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
        result.map(Lookup::Found)
    }

    /// Whether a closure scan of `route` would stage a page at the durable head. A route whose inventory reaches an exact
    /// fact contributor that cannot yet retire its markers would not, until a later write changes that.
    pub fn closure_scan_ready(&self, reads: &ReadSet, route: ClosureRoute) -> Result<Lookup<bool>> {
        let head = self.durable_read()?;
        let reads = db_writer::Reads::new(reads, &head);
        let view = state::View { head: &head, cut: self.cut, reads: &reads, settlement: Settlement::Ready };
        let result = address_close::scan::PreparedScan::take(&view, route).map(|scan| scan.is_some());
        let misses = reads.misses();
        if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
        result.map(Lookup::Found)
    }

    /// Stage one private bounded closure inventory page and its exact marker tombstones at the
    /// acknowledged predecessor. The record's acknowledgement advances scan progress while the
    /// serving fence remains in place.
    /// Decides the closure scan of `route` at `frame`'s version and the time its grant assigned (SHARD-v1 §5).
    pub fn decide_closure_scan(&mut self, frame: Frame, route: ClosureRoute, writer: StoreWriterClaim, reads: &ReadSet,
        now: Timestamp) -> Result<Option<Decision>>
    {
        let position = frame.position.0;
        if !self.in_flight.is_empty() || !self.timed.is_empty() || self.durable.pending.is_some() {
            return Ok(None);
        }
        self.require_after_decided(position)?;
        let head = self.durable_read()?;
        let set = reads;
        let reads = db_writer::Reads::new(set, &head);
        let view = state::View { head: &head, cut: self.cut, reads: &reads, settlement: Settlement::Ready };
        let staged = (|| {
            address_close::scan::require_writer(&view, writer)?;
            let Some(scan) = address_close::scan::PreparedScan::take(&view, route)? else { return Ok(None); };
            let (tx, cut) = scan.stage(&view, writer, position, frame.time, frame.commit_ts, now)?;
            if view.receipt_at(tx.anchor(), tx.receipt_namespace, &tx.receipt.key)?.is_some() {
                return Err(invalid_record());
            }
            Ok(Some((tx, cut)))
        })();
        let misses = reads.misses();
        if !misses.is_empty() { return Ok(Some(Decision::NeedReads(misses))); }
        let Some((tx, cut)) = staged? else { return Ok(None); };
        let key = TxKey { namespace: tx.receipt_namespace, key: tx.receipt.key.clone() };
        let row = StoredReceipt::of(tx.receipt.clone(), &tx).row(tx.receipt_namespace)?;
        let Staged { write, meta } = stage(&head, cut, tx.commit_ts, &tx.effects, Some(row), self.durable.memory(), tx.adapter_frame.as_deref())?;
        let record = TransactionRecord::Tx(tx.clone()).encode()?;
        self.push_staged(position, write.clone(), meta.clone(), cut);
        self.deciding.insert(key.clone(), position);
        self.in_flight.push_back(InFlight { position, key, entry: Entry::Untimed { tx, write, meta, cut } });
        Ok(Some(Decision::Append { position, record }))
    }

    fn push_staged(&mut self, position: u64, write: Arc<StagedWrite>, meta: Arc<FoldMeta>, cut: Cut) {
        self.staged.push_back((position, write));
        self.meta = meta;
        self.cut = cut;
    }

    /// Original positions of timed writes still waiting for their terminal record.
    pub fn awaiting_terminal(&self) -> impl Iterator<Item = u64> + '_ { self.timed.keys().copied() }

    pub fn is_deciding(&self, key: &[u8], namespace: Option<[u8; 32]>) -> bool {
        self.deciding.contains_key(&TxKey { namespace, key: key.to_vec() })
    }

    /// `TxStatus`: a key still in flight reports `rtdb/transaction-pending`.
    pub fn tx_status(&self, reads: &ReadSet, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Lookup<Receipt>> {
        if self.deciding.contains_key(&TxKey { namespace, key: key.to_vec() }) { return Err(pending_error()); }
        self.durable.tx_status(reads, key, namespace)
    }

    /// Decide one request against the speculative head, at the positions the caller reserved.
    pub fn decide(
        &mut self, frame: Frame, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
    ) -> Result<Decision> {
        self.decide_after(frame, request, reads, now, features, claims, None)
    }

    /// Decide one request in an admitted scope (see [`TransactState::resolve_scoped`]).
    pub fn decide_scoped(
        &mut self, frame: Frame, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: ScopedTransact<'_>,
    ) -> Result<Decision> {
        self.decide_after(frame, request, reads, now, features, claims, Some(authority))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn decide_after(
        &mut self, frame: Frame, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>,
    ) -> Result<Decision> {
        self.decide_with(frame, Input {
            request, position: 0, time: None, commit_ts: None, now, features, claims, authority, workload: None, funding: None, timed_store: None,
            derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn decide_workload(&mut self, frame: Frame, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str],
                           claims: &dyn ClaimVerifier, workload: &workload::Admission) -> Result<Decision> {
        self.decide_with(frame, Input {
            request, position: 0, time: None, commit_ts: None, now, features, claims, authority: None, workload: Some(workload), funding: None,
            timed_store: None, derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, None)
    }

    /// A funded decision that spends an offer ([`crate::transact::FundingCommand::takes_terminal`]) takes a [`Frame::timed`]: its
    /// original is pending until the terminal settles it. A booking or a prepared appointment publishes at its own
    /// position.
    pub fn decide_funded(
        &mut self, input: FundedDecisionInput<'_>, reads: &ReadSet, claims: &dyn ClaimVerifier,
    ) -> Result<Decision> {
        let FundedDecisionInput { frame, request, now, features, authority, funding, record_limit } = input;
        self.decide_with(frame, Input {
            request, position: 0, time: None, commit_ts: None, now, features, claims, authority, workload: None, funding: Some(funding),
            timed_store: None, derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, Some(record_limit))
    }

    /// Preview two fresh Store writes from the acknowledged prefix without staging them.
    /// The caller reserves `pair.position` for the companion and the next position for the effect.
    /// `reads` is prefetched at the durable head for both requests, so the effect can only read keys its companion leaves untouched.
    pub fn preview_timed_store_pair(
        &self, pair: TimedStorePair<'_>, reads: &ReadSet, claims: &dyn ClaimVerifier,
    ) -> Result<(Decision, Decision)> {
        self.preview_timed_store_pair_with_derive_capacity(pair, reads, claims, MAX_ORDERED_DERIVE_WORK)
    }

    fn preview_timed_store_pair_with_derive_capacity(
        &self, pair: TimedStorePair<'_>, reads: &ReadSet, claims: &dyn ClaimVerifier, derive_work_capacity: u64,
    ) -> Result<(Decision, Decision)> {
        let TimedStorePair { position, companion, effect, now, commit_ts, features, cutoff } = pair;
        self.require_store_pair_prefix()?;
        self.require_after_decided(position)?;
        if companion.key == effect.key || companion.readmission_epoch_seeds().is_some()
            || companion.store_append().is_none_or(|append| append.writes.is_empty())
        {
            return Err(timed_store_shape());
        }
        let memory = self.durable.memory();
        type Staged = (Decision, PreparedAppend, Arc<StagedWrite>);
        let resolve = |request, head: &HeadState, position, timing| -> Result<std::result::Result<Staged, BTreeSet<ReadKey>>> {
            let input = Input { request, position, time: None, commit_ts, now, features, claims, authority: None, workload: None, funding: None,
                timed_store: timing, derive_work_capacity };
            match state::resolve(head, Settlement::Ready, memory, self.durable.adapter_receipt_retention(), reads, input)? {
                Resolved::NeedReads(keys) => Ok(Err(keys)),
                Resolved::Answered(_) => Err(timed_store_refused()),
                Resolved::Decided(prepared, write) => {
                    let TransactionRecord::Tx(tx) = prepared.record() else {
                        return Err(order_error("A Store append must prepare a resolved transaction"));
                    };
                    if tx.receipt.outcome != Outcome::Then || tx.effects.is_empty() {
                        return Err(timed_store_refused());
                    }
                    let record = prepared.record().encode()?;
                    Ok(Ok((Decision::Append { position, record }, prepared, write)))
                }
            }
        };
        let durable = &self.durable_read()?;
        let (companion_decision, prepared, write) = match resolve(companion, durable, position, None)? {
            Ok(staged) => staged,
            Err(keys) => return Ok((Decision::NeedReads(keys.clone()), Decision::NeedReads(keys))),
        };
        let TransactionRecord::Tx(written) = prepared.record() else { return Err(timed_store_refused()); };
        let effect_reads = state::read_keys(&durable.meta, &durable.snapshot, effect, None);
        let written_point = |written: &Effect, table: &TableRef, id: &EntityId| {
            let iid = match written {
                Effect::DeletePlaced { iid, .. } => *iid,
                Effect::Put { cells, .. } => durable.snapshot.row_iid(table, id, Some(cells)).unwrap_or_else(|_| durable.snapshot.iids(table).of(id)),
                _ => durable.snapshot.row_iid(table, id, None).unwrap_or_else(|_| durable.snapshot.iids(table).of(id)),
            };
            rtdb_fold_persisted::persisted::ReadKey::Point { table: table.clone(), iid }
        };
        if written.effects.iter().filter_map(|written| Some((written, written.row_key()?)))
            .any(|(written, (table, id))| effect_reads.contains(&written_point(written, table, &id))
                || effect.guards.iter().any(|guard| matches!(guard, Guard::Unwritten { range, .. }
                    if *table == store_table() && matches!(&id, EntityId::Binary(key) if range.contains(key)))))
        {
            return Err(timed_store_shape());
        }
        let root = self.root();
        let suffix = rtdb_fold_persisted::read::Suffix { writes: std::slice::from_ref(&write), meta: &prepared.meta };
        let after = rtdb_fold_persisted::read::read(&root, Some(suffix), root.cut())?.into_head();
        let effect_position = position.checked_add(1).ok_or_else(exhausted)?;
        let effect_decision = match resolve(effect, &after, effect_position, Some(cutoff.into()))? {
            Ok((decision, _, _)) => decision,
            Err(keys) => Decision::NeedReads(keys),
        };
        Ok((companion_decision, effect_decision))
    }

    /// Stage the timed effect after its companion is acknowledged.
    #[allow(clippy::too_many_arguments)]
    pub fn decide_timed_store(
        &mut self, frame: Frame, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        cutoff: TimedLogCutoff,
    ) -> Result<Decision> {
        self.decide_timed_store_with_derive_capacity(TimedStoreDecisionInput {
            frame, request, now, features, cutoff, derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, claims)
    }

    fn decide_timed_store_with_derive_capacity(
        &mut self, input: TimedStoreDecisionInput<'_>, reads: &ReadSet, claims: &dyn ClaimVerifier,
    ) -> Result<Decision> {
        let TimedStoreDecisionInput { frame, request, now, features, cutoff, derive_work_capacity } = input;
        self.require_store_pair_prefix()?;
        let decision = self.decide_with(frame, Input {
            request, position: 0, time: None, commit_ts: None, now, features, claims, authority: None, workload: None, funding: None,
            timed_store: Some(cutoff.into()), derive_work_capacity,
        }, reads, None)?;
        match decision {
            Decision::Answer(_) => Err(timed_store_refused()),
            decision => Ok(decision),
        }
    }

    fn require_store_pair_prefix(&self) -> Result<()> {
        if !self.in_flight.is_empty() || !self.timed.is_empty() || self.durable.pending.is_some() {
            return Err(pending_error());
        }
        Ok(())
    }

    /// A source step occupies one frame and is staged with its own receipt.
    pub fn decide_source(
        &mut self, frame: Frame, step: &crate::request::SourceStep, reads: &ReadSet, now: Timestamp,
    ) -> Result<Decision> {
        let retry = step.retry()?;
        if self.deciding.contains_key(&retry.key) {
            return Err(pending_error());
        }
        self.require_append_room()?;
        self.require_after_decided(frame.position.0)?;
        let head = self.speculative()?;
        let resolved = state::prepare(&head, Settlement::Ready, self.durable.memory(), reads,
            |view| super::decide::source::decide_source(view, step, &retry, frame, now))?;
        self.stage_resolved(frame, retry.key, resolved, None, false, false)
    }

    pub fn source_reads(
        &self, step: &crate::request::SourceStep, retry: &crate::request::SourceRetry,
    ) -> Result<(HeadState, BTreeSet<ReadKey>)> {
        let head = self.speculative()?;
        let keys = state::source_read_keys(&head, step, retry);
        Ok((head, keys))
    }

    /// Any pending erase position in the durable state or the speculative in-flight suffix.
    pub fn pending_erasure(&self) -> Option<Basis> {
        if let Some(basis) = self.durable.pending_erasure() {
            return Some(basis);
        }
        self.in_flight.iter().find_map(|entry| match &entry.entry {
            Entry::Untimed { tx, .. } if tx.receipt.erasure == Some(Erasure::Pending) => Some(tx.receipt.basis),
            _ => None,
        })
    }

    /// The head and first-round read keys for any closed [`crate::request::Request`].
    pub fn read_keys_for(
        &self,
        request: &crate::request::Request,
        authority: Option<ScopedTransact<'_>>,
    ) -> Result<(HeadState, BTreeSet<ReadKey>)> {
        use crate::request::Request;
        match request {
            Request::Write(write) => Ok((self.read_head(write)?, self.read_keys(write, authority))),
            Request::Source(step) => self.source_reads(step, &step.retry()?),
            Request::Erasure(erasure) => {
                let head = self.speculative()?;
                let keys = state::erasure_read_keys(&head, erasure);
                Ok((head, keys))
            }
            Request::Publication(_) => Ok((self.durable_read()?, BTreeSet::new())),
        }
    }

    /// Dispatches any closed [`crate::request::Request`] through the single exhaustive
    /// [`crate::decide::dispatch`] and stages transaction decisions on the speculative head.
    pub fn decide_kernel(
        &mut self,
        request: &crate::request::Request,
        reads: &ReadSet,
        mut context: crate::decide::DecisionContext<'_>,
    ) -> Result<PipelineDecision> {
        use crate::decide::DispatchOutcome;
        use crate::request::Request;

        context.pending_erasure = self.pending_erasure();
        context.write.adapter_receipt_retention = self.durable.adapter_receipt_retention();

        if let Request::Publication(_) = request {
            let head = self.durable_read()?;
            let reads = db_writer::Reads::new(reads, &head);
            let view = state::View { head: &head, cut: head.cut(), reads: &reads, settlement: Settlement::Ready };
            return match crate::decide::dispatch(&view, request, context)? {
                DispatchOutcome::Publication(decision) => Ok(PipelineDecision::Publication(decision)),
                DispatchOutcome::Transaction(_) => Err(order_error("Publication dispatch produced a transaction")),
            };
        }

        let identity = match request {
            Request::Write(write) => {
                let namespace = context.write.authority.map(|authority| authority.receipt_namespace);
                TxKey { namespace: write.receipt_namespace(namespace), key: write.key.clone() }
            }
            Request::Source(step) => step.retry()?.key,
            Request::Erasure(erasure) => TxKey { namespace: None, key: erasure.key.clone() },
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
            let resolved = state::prepare(&self.durable_read()?, Settlement::Ready, self.durable.memory(), reads, |view| {
                match crate::decide::dispatch(view, request, context)? {
                    DispatchOutcome::Transaction(decision) => Ok(decision),
                    DispatchOutcome::Publication(_) => Err(order_error("Write dispatch produced a publication")),
                }
            })?;
            return match resolved {
                Resolved::Answered(receipt) => Ok(PipelineDecision::Answer(receipt)),
                Resolved::NeedReads(keys) => Ok(PipelineDecision::NeedReads(keys)),
                Resolved::Decided(..) => Err(order_error("A validation cannot append")),
            };
        }

        self.require_append_room()?;
        self.require_after_decided(context.frame.position.0)?;
        let frame = context.frame;
        let scoped = matches!(request, Request::Write(_)) && context.write.authority.is_some();
        let head = self.speculative()?;
        let resolved = state::prepare(&head, Settlement::Ready, self.durable.memory(), reads, |view| {
            match crate::decide::dispatch(view, request, context)? {
                DispatchOutcome::Transaction(decision) => Ok(decision),
                DispatchOutcome::Publication(_) => Err(order_error("Transaction dispatch produced a publication")),
            }
        })?;
        self.stage_resolved(frame, identity, resolved, None, scoped, false).map(PipelineDecision::from)
    }

    fn require_append_room(&self) -> Result<()> {
        if self.in_flight.len() >= self.max_in_flight {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/pipeline-full",
                "The writer has the maximum number of unacknowledged transactions"));
        }
        Ok(())
    }

    fn decide_with(&mut self, frame: Frame, input: Input<'_>, reads: &ReadSet, record_limit: Option<usize>) -> Result<Decision> {
        let Input { request, workload, authority, funding, timed_store, .. } = input;
        let namespace = workload.map(|admission| admission.namespace).or(authority.map(|authority| authority.receipt_namespace))
            .or(funding.and_then(|input| input.managed_appointment_namespace()));
        let identity = TxKey { namespace: request.receipt_namespace(namespace), key: request.key.clone() };
        if self.deciding.contains_key(&identity) { return Err(pending_error()); }
        if funding.is_some_and(|input| input.is_appointment()) && !self.in_flight.is_empty() {
            return Err(pending_error());
        }
        if timed_store.is_none() && funding.is_none() && workload.is_none() && request.validates_only() {
            // A validation answers at the durable head: never reveal an unacknowledged decision.
            let position = self.durable.cut().basis.position();
            return match state::resolve(&self.durable_read()?, Settlement::Ready, self.durable.memory(), self.durable.adapter_receipt_retention(), reads, Input { position, ..input })? {
                Resolved::Answered(receipt) => Ok(Decision::Answer(receipt)),
                Resolved::NeedReads(keys) => Ok(Decision::NeedReads(keys)),
                Resolved::Decided(..) => Err(order_error("A validation cannot append")),
            };
        }
        self.require_append_room()?;
        let position = frame.position.0;
        self.require_after_decided(position)?;
        let head = self.speculative()?;
        let input = Input { position, time: frame.time, commit_ts: frame.commit_ts, ..input };
        let resolved = state::resolve(&head, Settlement::Ready, self.durable.memory(),
            self.durable.adapter_receipt_retention(), reads, input)?;
        self.stage_resolved(frame, identity, resolved, record_limit, authority.is_some(), funding.is_some())
    }

    fn stage_resolved(
        &mut self, frame: Frame, identity: TxKey, resolved: Resolved, record_limit: Option<usize>,
        scoped: bool, funded: bool,
    ) -> Result<Decision> {
        let position = frame.position.0;
        let (prepared, write) = match resolved {
            Resolved::Answered(receipt) => return Ok(Decision::Answer(receipt)),
            Resolved::NeedReads(keys) => return Ok(Decision::NeedReads(keys)),
            Resolved::Decided(prepared, write) => (prepared, write),
        };
        if write.retained_batch_bytes() > self.staging_room {
            return Err(rtdb_fold_persisted::table_catalog::pressure::WritePressure::UnpublishedBytes.into_anomaly());
        }
        let bytes = prepared.record.encode()?;
        let TransactionRecord::Tx(tx) = &prepared.record else { return Err(order_error("A decision prepares a Tx record")) };
        if let Some(limit) = record_limit {
            let charge = if scoped {
                tx.canonical_request().ok_or_else(invalid_record)?.as_bytes().len().saturating_mul(4).saturating_add(4096)
            } else {
                bytes.len()
            };
            if charge > limit {
                return Err(Anomaly::incorrect("rtdb/decision-clock-record-size", "The funded transaction exceeds the log record limit").with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded));
            }
        }
        let timed = tx.before.is_some();
        if frame.terminal != timed.then(|| position.checked_add(1)).flatten().map(Version) {
            return Err(order_error("A timed write reserves its terminal position directly after its own, and no other decision does"));
        }
        let (cut, meta) = (prepared.cut, Arc::clone(&prepared.meta));
        let entry = if funded && !timed {
            Entry::Funded { record: prepared.record }
        } else if timed {
            // Kept to derive the terminal record; the in-flight copy is folded on acknowledgement.
            let entry = Entry::TimedTx { record: TransactionRecord::Tx(tx.clone()) };
            self.timed.insert(position, Timed { prepared, write: Arc::clone(&write) });
            entry
        } else {
            let TransactionRecord::Tx(tx) = prepared.record else { unreachable!("checked above") };
            Entry::Untimed { tx, write: Arc::clone(&write), meta: Arc::clone(&meta), cut }
        };
        // A timed write's staged write publishes at `position + 1`, which it assumes settles.
        self.push_staged(cut.basis.position(), write, meta, cut);
        self.deciding.insert(identity.clone(), position);
        self.in_flight.push_back(InFlight { position, key: identity, entry });
        Ok(Decision::Append { position, record: bytes })
    }

    /// For the timed write at `tx_position`, once its original record is durable under this
    /// writer and `clock_upper` bounds the writer's clock after that acknowledgement: its terminal
    /// record. See the module documentation for `Refuse`.
    pub fn terminal(&mut self, tx_position: u64, clock_upper: Timestamp) -> Result<Terminal> {
        let position = tx_position.checked_add(1).ok_or_else(exhausted)?;
        let (record, key, original) = {
            let Timed { prepared, .. } = self.timed.get(&tx_position).ok_or_else(|| order_error("No timed write waits at that position"))?;
            if self.in_flight.iter().any(|entry| entry.position == tx_position + 1) {
                return Err(order_error("The timed write's terminal record is already in flight"));
            }
            if self.durable.pending.as_ref().is_none_or(|pending| pending.position != tx_position) {
                return Err(order_error("Acknowledge the timed write before its terminal record"));
            }
            let record = prepared.after_original_ack(clock_upper, position)
                .ok_or_else(|| order_error("Only a timed write has a terminal record"))?;
            let TransactionRecord::Tx(tx) = &prepared.record else { unreachable!("checked by after_original_ack") };
            let key = TxKey { namespace: tx.receipt_namespace, key: tx.receipt.key.clone() };
            (record, key, tx.clone())
        };
        let refused = matches!(record, TransactionRecord::Refuse { .. });
        let mut redecide = Vec::new();
        let settled = if refused {
            // Later decisions assumed the effects; none passed the reserved slot.
            let kept = self.in_flight.iter().take_while(|entry| entry.position < position).count();
            for dropped in self.in_flight.drain(kept..) {
                self.deciding.remove(&dropped.key);
                redecide.push(dropped.key);
            }
            self.timed.retain(|at, _| *at <= tx_position);
            // `Refuse` publishes the original receipt's time at `position` with no effects.
            let receipt = refused_terminal(&original.receipt, position);
            let row = StoredReceipt::of(receipt.clone(), &original).row(original.receipt_namespace)?;
            let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
            let Staged { write, meta } = stage(self.durable.head(), cut, original.commit_ts, &[], Some(row), self.durable.memory(), None)?;
            self.staged.clear();
            self.push_staged(position, write, meta, cut);
            Vec::new()
        } else {
            original.effects
        };
        let bytes = record.encode()?;
        self.in_flight.insert(
            self.in_flight.iter().take_while(|entry| entry.position < position).count(),
            InFlight { position, key, entry: Entry::Terminal { record } },
        );
        Ok(Terminal { position, record: bytes, redecide, settled })
    }

    /// The log has made every position through `through` durable under this writer. Folds
    /// those decisions into the durable state and returns the receipts to release, in position
    /// order. A timed write's receipt is released with its terminal record.
    pub fn acknowledge(&mut self, through: u64) -> Result<Vec<Receipt>> {
        let mut released = Vec::new();
        while self.in_flight.front().is_some_and(|entry| entry.position <= through) {
            let InFlight { position, key, entry } = self.in_flight.pop_front().expect("checked front");
            match entry {
                Entry::Untimed { tx, write, meta, cut } => {
                    if self.durable.pending.is_some() {
                        return Err(order_error("A timed write's terminal record must be durable before later records"));
                    }
                    // Adopt the decided write: identical to applying the record, without staging it again.
                    released.push(self.durable.adopt(&tx, write, meta, cut)?);
                    self.deciding.remove(&key);
                }
                Entry::TimedTx { record } => {
                    if self.durable.apply(position, record)?.is_some() {
                        return Err(order_error("A timed write publishes only at its terminal record"));
                    }
                }
                Entry::Funded { record } => {
                    let receipt = self.durable.apply(position, record)?
                        .ok_or_else(|| order_error("A funded decision publishes its booking or receipt"))?;
                    self.deciding.remove(&key);
                    released.push(receipt);
                }
                Entry::Terminal { record } => {
                    self.timed.remove(&(position - 1));
                    let receipt = self.durable.apply(position, record)?
                        .ok_or_else(|| order_error("A terminal record publishes its receipt"))?;
                    self.deciding.remove(&key);
                    released.push(receipt);
                }
            }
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

    /// The append failed or this writer's epoch is in doubt. Drops every unacknowledged decision
    /// and returns their keys: those callers get "outcome unknown" and recover with `TxStatus`.
    /// Then fold any records the log committed beyond the acknowledged prefix with
    /// [`Self::recover`], and continue with [`Self::resume`].
    pub fn withdraw(&mut self) -> Vec<TxKey> {
        self.deciding.clear();
        self.staged.clear();
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        self.in_flight.drain(..).map(|entry| entry.key).collect()
    }

    /// After [`Self::withdraw`]: folds one record the log committed at `position` beyond the
    /// acknowledged prefix, in position order. A returned receipt is final and may be released to
    /// a caller that is asking `TxStatus`.
    pub fn recover(&mut self, position: u64, record: &[u8]) -> Result<Option<Receipt>> {
        self.recover_decoded(position, TransactionRecord::decode(record)?)
    }

    pub fn recover_decoded(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        if !self.in_flight.is_empty() { return Err(order_error("Withdraw before recovering committed records")); }
        let terminal_of = match &record {
            TransactionRecord::Settle { tx } | TransactionRecord::Refuse { tx } => Some(*tx),
            TransactionRecord::Tx(_) => None,
        };
        let receipt = self.durable.apply(position, record)?;
        if let Some(original) = terminal_of { self.timed.remove(&original); }
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        Ok(receipt)
    }

    /// After [`Self::withdraw`] and any [`Self::recover`]: decide again from the durable prefix, at
    /// positions the caller reserves after the log's committed end. A timed write whose
    /// original record is durable keeps its terminal slot: decisions resume after it, assuming it
    /// settles, and [`Self::terminal`] fills the slot.
    pub fn resume(&mut self) -> Result<()> {
        if !self.in_flight.is_empty() { return Err(order_error("Withdraw before resuming")); }
        let pending = self.durable.pending.as_ref().map(|pending| {
            (pending.position, TxKey { namespace: pending.tx.receipt_namespace, key: pending.tx.receipt.key.clone() })
        });
        self.timed.retain(|at, _| pending.as_ref().is_some_and(|(position, _)| position == at));
        self.staged.clear();
        match pending {
            Some((position, key)) => {
                let Timed { prepared, write } = self.timed.get(&position).ok_or_else(|| {
                    Anomaly::fault("rtdb/transaction-pending",
                        "A recovered timed write without this writer's decision must be refused; reopen the pipeline")
                })?;
                let (write, meta, cut) = (Arc::clone(write), Arc::clone(&prepared.meta), prepared.cut);
                self.push_staged(cut.basis.position(), write, meta, cut);
                self.deciding.insert(key, position);
            }
            None => {
                self.meta = Arc::clone(&self.durable.head().meta);
                self.cut = self.durable.cut();
            }
        }
        Ok(())
    }
}

fn order_error(message: &str) -> Anomaly { Anomaly::fault("rtdb/transaction-order", message) }

fn exhausted() -> Anomaly { order_error("The log position space is exhausted") }

#[cfg(test)]
mod reclaim_tests {
    use rtdb_store::ObjectStore as _;
    use rtdb_fold_persisted::pages::PageCache;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::{ObjectStore};
    use rtdb_budget::{memory::MemoryBudget, kernel::DatabaseId};

    use super::*;

    #[test]
    fn reclaiming_store_history_raises_the_floor_the_next_decision_reads() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), &store, PageCache::new(MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys());
        let mut pipeline = TransactPipeline::new(TransactState::new(head, MemoryBudget::new(1 << 20)), 4).unwrap();
        pipeline.reclaim_store_history(5).unwrap();
        pipeline.reclaim_store_history(3).unwrap();
        assert_eq!(pipeline.durable().head().meta.store_history_floor(), 5);
        assert_eq!(pipeline.meta.store_history_floor(), 5, "the speculative metadata sees the floor without a rebase");
        assert_eq!(pipeline.cut, pipeline.durable().cut());
    }
    fn pipeline(store: &Arc<dyn ObjectStore>) -> TransactPipeline {
        let head = HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), store, PageCache::new(MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(), rtdb_testkit::keys::lineage_keys());
        TransactPipeline::new(TransactState::new(head, MemoryBudget::new(1 << 24)), 8).unwrap()
    }

    fn delete(key: &[u8]) -> Transact {
        Transact {
            key: key.to_vec(),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops: vec![Op::Delete { table: TableRef::new("public", "docs"), ids: vec![EntityId::Binary(b"a".to_vec())], valid: None }],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: None, anchor: Default::default(),
        }
    }

    struct NoClaims;
    impl ClaimVerifier for NoClaims {
        fn verify(&self, _: &rtdb_keys::claims::Claim) -> Result<rtdb_keys::claims::ClaimEvidence> {
            Err(Anomaly::incorrect("rtdb/claim", "No claims in this test"))
        }
    }

    async fn decide_at(pipeline: &mut TransactPipeline, store: &Arc<dyn ObjectStore>, frame: Frame, request: &Transact)
        -> Result<Decision>
    {
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(store), 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let head = pipeline.read_head(request)?;
        let keys = pipeline.read_keys(request, None);
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await?;
        loop {
            match pipeline.decide(frame, request, &reads, Timestamp(1_000), &[], &NoClaims)? {
                Decision::NeedReads(more) =>
                    reads.merge(rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await?)?,
                decided => return Ok(decided),
            }
        }
    }

    #[tokio::test]
    async fn a_decision_appends_at_the_position_its_caller_reserved() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let first = decide_at(&mut pipeline, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        assert!(matches!(first, Decision::Append { position: 5, .. }));
        let second = decide_at(&mut pipeline, &store, Frame::at(Version(9)), &delete(&[2; 16])).await.unwrap();
        assert!(matches!(second, Decision::Append { position: 9, .. }), "reserved positions need not be dense");
        assert_eq!(pipeline.decided_through(), 9);
    }

    #[tokio::test]
    async fn receipt_row_is_readable_after_the_first_ordered_write() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let key = [1; 16];
        let decision = decide_at(&mut pipeline, &store, Frame::at(Version(5)), &delete(&key)).await?;
        assert!(matches!(decision, Decision::Append { position: 5, .. }));
        let committed = pipeline.acknowledge(5)?.remove(0);
        let head = pipeline.durable().head();
        let keys = BTreeSet::from([TransactState::receipt_read_key(&key, None)]);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let prefetched =
            rtdb_fold_persisted::persisted::prefetch(head, &storage, &keys, head.cut(), &mut admission).await?;

        let Lookup::Found(found) = pipeline.tx_status(&prefetched, &key, None)? else {
            panic!("the receipt was already prefetched");
        };
        assert_eq!(
            found,
            Receipt {
                replayed: true,
                ..committed
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn exact_basis_uses_a_retained_predecessor_and_refuses_a_missing_positive_cut()
    -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut head = pipeline(&store).durable().head().clone();
        let database_id = head.cut().basis.database_id();
        let basis = |position| Basis::new(database_id, position);
        let budget = MemoryBudget::new(1 << 20);
        for (position, time) in [(5, 10), (9, 20)] {
            let cut = Cut {
                basis: basis(position),
                system_time: Timestamp(time),
            };
            let write = rtdb_fold_persisted::live::TransactionBuffer::new(
                head.snapshot.clone(),
                db_writer::tx_key(cut)?,
                Arc::clone(&budget),
            )?
            .stage()?;
            let live = head.live().apply(&write)?;
            let meta = Arc::new(head.meta.advance(cut)?);
            head = HeadState::from_parts(
                (*head.catalog).clone(),
                meta,
                live,
                head.snapshot.lineage_keys().clone(),
            )?;
        }
        let cut = head.cut();
        let keys = BTreeSet::from([
            ReadKey::BatchTime { pos: 0 },
            ReadKey::BatchTime { pos: 2 },
            ReadKey::BatchTime { pos: 7 },
        ]);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let prefetched = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, cut, &mut admission).await?;
        let reads = db_writer::Reads::new(&prefetched, &head);

        assert_eq!(
            state::exact(&reads, cut, basis(0))?.system_time,
            Timestamp::MIN
        );
        assert_eq!(
            state::exact(&reads, cut, basis(7))?.system_time,
            Timestamp(10)
        );
        assert_eq!(
            state::exact(&reads, cut, basis(2)).unwrap_err().code,
            "rtdb/unknown-basis"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_reserved_position_at_or_below_a_decided_one_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        decide_at(&mut pipeline, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        let error = decide_at(&mut pipeline, &store, Frame::at(Version(5)), &delete(&[2; 16])).await.err().unwrap();
        assert_eq!(error.code, "rtdb/transaction-order");
        assert_eq!(pipeline.in_flight(), 1);
    }

    #[tokio::test]
    async fn an_untimed_write_refuses_a_terminal_reservation() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let error = decide_at(&mut pipeline, &store, Frame::timed(Version(5)).unwrap(), &delete(&[1; 16])).await.err().unwrap();
        assert_eq!(error.code, "rtdb/transaction-order");
        assert_eq!(pipeline.in_flight(), 0);
    }

    fn transact(key: &[u8], ops: Vec<Op>) -> Transact {
        Transact {
            key: key.to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(), ops,
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
        }
    }

    fn seats() -> TableRef { TableRef::new("public", "seats") }

    fn seat(id: u32, room: u32) -> Row {
        Row {
            id: EntityId::Integer(id.into()), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
            cells: StructFields::from([("room".into(), Cell::Value(Value::Binary(room.to_be_bytes().to_vec())))]),
        }
    }

    fn encoded_len(meta: &FoldMeta) -> usize {
        let mut bytes = Vec::new();
        ciborium::into_writer(meta, &mut bytes).unwrap();
        bytes.len()
    }

    #[tokio::test]
    async fn grouped_counts_are_rows_so_fold_metadata_keeps_its_size_however_many_groups_there_are() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let rule = GroupedCount { column: "room".into(), prefix_bytes: None, equals: BTreeMap::new(), valid_at: None, n: 1 };
        let declare = transact(&[3; 16], vec![Op::Declare { table: seats(), change: Declaration::GroupedConstraint { name: "per_room".into(), rule } }]);
        decide_at(&mut pipeline, &store, Frame::at(Version(1)), &declare).await.unwrap();
        let declared = encoded_len(&pipeline.meta);
        for batch in 0..4u32 {
            let rows = (0..256).map(|room| seat(batch * 256 + room, batch * 256 + room)).collect();
            let put = transact(&u128::from(batch).to_be_bytes(), vec![Op::Put { table: seats(), rows, if_absent: false }]);
            decide_at(&mut pipeline, &store, Frame::at(Version(2 + u64::from(batch))), &put).await.unwrap();
        }
        assert_eq!(encoded_len(&pipeline.meta), declared, "a thousand groups add nothing to fold metadata");

        let table = rtdb_fold_persisted::meta::group_counts_table();
        let head = pipeline.read_head(&declare).unwrap();
        let group = rtdb_fold_persisted::meta::CountedGroup::keyed(head.snapshot.lineage_keys(), &seats(), "per_room", 1, &7u32.to_be_bytes());
        let iid = head.snapshot.iids(&table).of(&group.id());
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let keys = BTreeSet::from([ReadKey::Point { table: table.clone(), iid }]);
        let reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let events = rtdb_fold_persisted::meta::store_rows::StoreReads::point(&reads, &table, iid).unwrap();
        let rtdb_format::data::StoredOperation::Put(cells) = &events[0].operation else { panic!("a count row") };
        assert_eq!(rtdb_fold_persisted::meta::GroupCount::from_cells(Some(cells)).unwrap().at(Timestamp::MAX), 1,
            "the group's count is read back from its row");
    }

    #[tokio::test]
    async fn a_put_if_absent_ignores_an_erased_entity() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let put = |retry: u8| transact(&[retry; 16], vec![Op::Put { table: seats(), rows: vec![seat(1, 7)], if_absent: true }]);
        assert!(matches!(decide_at(&mut pipeline, &store, Frame::at(Version(1)), &put(1)).await.unwrap(), Decision::Append { position: 1, .. }));
        assert!(matches!(pipeline.acknowledge(1).unwrap().as_slice(), [Receipt { outcome: Outcome::Then, .. }]));
        assert!(matches!(decide_at(&mut pipeline, &store, Frame::at(Version(2)), &put(2)).await.unwrap(), Decision::Append { position: 2, .. }));
        assert!(matches!(pipeline.acknowledge(2).unwrap().as_slice(),
            [Receipt { outcome: Outcome::Refused { error }, .. }] if error.code == "rtdb/already-present"));
        let iid = pipeline.durable().head().snapshot.iids(&seats()).of(&EntityId::Integer(1));
        let mut erased = rtdb_fold_core::erase_mask::LineageErasures::default();
        erased.add(&rtdb_fold_core::erase_mask::ErasedSubjects {
            t_e: pipeline.durable().cut().system_time, tables: BTreeMap::from([(seats(), BTreeMap::from([(iid, u64::MAX)]))]),
        });
        pipeline.set_lineage_erasures(Arc::new(erased));
        assert!(matches!(decide_at(&mut pipeline, &store, Frame::at(Version(3)), &put(3)).await.unwrap(), Decision::Append { position: 3, .. }));
        assert!(matches!(pipeline.acknowledge(3).unwrap().as_slice(), [Receipt { outcome: Outcome::Then, .. }]));
    }

    fn orders() -> TableRef { TableRef::new("public", "orders") }

    fn order(id: u32, customer: Option<&str>) -> Row {
        Row {
            id: EntityId::Integer(id.into()), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
            cells: customer.map(|customer| StructFields::from([("customer".into(), Cell::Value(Value::Utf8(customer.into())))])).unwrap_or_default(),
        }
    }

    /// The code a request is refused with, whether its decision fails or it appends a refusal.
    async fn refusal(pipeline: &mut TransactPipeline, store: &Arc<dyn ObjectStore>, frame: Frame, request: &Transact) -> String {
        match decide_at(pipeline, store, frame, request).await {
            Err(error) => error.code,
            Ok(Decision::Append { position, .. }) => match pipeline.acknowledge(position).unwrap().as_slice() {
                [Receipt { outcome: Outcome::Refused { error }, .. }] => error.code.clone(),
                other => panic!("the request was not refused: {other:?}"),
            },
            Ok(_) => panic!("the request was not decided"),
        }
    }

    async fn committed(pipeline: &mut TransactPipeline, store: &Arc<dyn ObjectStore>, frame: Frame, request: &Transact) {
        let Decision::Append { position, .. } = decide_at(pipeline, store, frame, request).await.unwrap() else { panic!("no append") };
        assert!(matches!(pipeline.acknowledge(position).unwrap().as_slice(), [Receipt { outcome: Outcome::Then, .. }]));
    }

    #[tokio::test]
    async fn a_placed_table_keys_its_rows_by_their_locality_value_and_keeps_its_class() {
        use rtdb_value::id::{PLACEMENT_IMMUTABLE, PLACEMENT_LOCALITY, PlacementClass};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        let place = |key: u8, class: PlacementClass| transact(&[key; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class) }]);
        let put = |key: u8, row: Row| transact(&[key; 16], vec![Op::Put { table: orders(), rows: vec![row], if_absent: true }]);

        committed(&mut pipeline, &store, Frame::at(Version(1)), &place(1, class.clone())).await;
        committed(&mut pipeline, &store, Frame::at(Version(2)), &put(2, order(1, Some("acme")))).await;
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(3)), &put(3, order(1, Some("acme")))).await, "rtdb/already-present",
            "the decision reads the placed row back under its placed iid");
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(4)), &place(4, PlacementClass::PlaceBy { column: "region".into() })).await,
            PLACEMENT_IMMUTABLE);
        committed(&mut pipeline, &store, Frame::at(Version(5)), &place(5, class.clone())).await;
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(6)), &put(6, order(2, None))).await, PLACEMENT_LOCALITY);
        let delete = transact(&[7; 16], vec![Op::Delete { table: orders(), ids: vec![EntityId::Integer(1)], valid: None }]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(7)), &delete).await, PLACEMENT_LOCALITY);

        let head = pipeline.read_head(&delete).unwrap();
        assert_eq!(head.snapshot.placement(&orders()), &class);
        assert!(head.snapshot.placement(&seats()).is_home());
        let keys = head.snapshot.lineage_keys();
        let iid = keys.table(&orders()).at(keys.place_of(&class, &EntityId::String("acme".into())), &EntityId::Integer(1));
        assert_ne!(iid, keys.table(&orders()).of(&EntityId::Integer(1)));
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let point = BTreeSet::from([ReadKey::Point { table: orders(), iid }]);
        let reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &point, head.cut(), &mut admission).await.unwrap();
        let events = rtdb_fold_persisted::meta::store_rows::StoreReads::point(&reads, &orders(), iid).unwrap();
        assert!(matches!(events, [event] if matches!(event.operation, rtdb_format::data::StoredOperation::Put(_))), "{events:?}");
    }

    #[tokio::test]
    async fn a_transaction_retains_only_the_rows_at_the_places_a_receiving_shard_owns() {
        use rtdb_value::id::{Place, PlacementClass};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        committed(&mut pipeline, &store, Frame::at(Version(1)),
            &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class) }])).await;
        let both = transact(&[2; 16], vec![
            Op::Put { table: orders(), rows: vec![order(1, Some("acme"))], if_absent: false },
            Op::Put { table: seats(), rows: vec![seat(1, 7)], if_absent: false },
        ]);
        let head = pipeline.read_head(&both).unwrap();
        let Decision::Append { record, .. } = decide_at(&mut pipeline, &store, Frame::at(Version(2)), &both).await.unwrap() else {
            panic!("the transaction appends");
        };
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("a resolved transaction") };
        let puts = |tx: &ResolvedTransact| tx.effects().iter().filter_map(|effect| match effect {
            Effect::Put { table, .. } => Some(table.clone()),
            _ => None,
        }).collect::<Vec<_>>();
        assert_eq!(puts(&tx).len(), 2);
        assert_eq!(tx.retaining_places(&head, |_| true).unwrap().effects().len(), tx.effects().len(),
            "a receiver owning every place keeps the whole transaction");
        assert_eq!(puts(&tx.retaining_places(&head, |place: Place| place.is_home()).unwrap()), vec![seats()],
            "a home table's row lies at Home");
        assert_eq!(puts(&tx.retaining_places(&head, |place: Place| !place.is_home()).unwrap()), vec![orders()],
            "a placed row lies at its locality value's place");
        assert!(!tx.receipt_elsewhere(), "a record as the log holds it writes its receipt");
        assert!(!tx.retaining_places(&head, |place: Place| place.is_home()).unwrap().receipt_elsewhere(),
            "a home-anchored receipt stays with home's owner");
        assert!(tx.retaining_places(&head, |place: Place| !place.is_home()).unwrap().receipt_elsewhere(),
            "a receiver of only placed places writes no home-anchored receipt");
    }

    #[tokio::test]
    async fn a_receipt_anchored_at_a_moved_place_moves_with_the_handoff() {
        use rtdb_value::id::{Place, PlacementClass};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        committed(&mut pipeline, &store, Frame::at(Version(1)),
            &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class.clone()) }])).await;
        let probe = transact(&[2; 16], Vec::new());
        let acme = pipeline.read_head(&probe).unwrap().snapshot.lineage_keys().place_of(&class, &EntityId::String("acme".into()));
        assert!(!acme.is_home(), "a placed class puts acme at a place");
        let anchored = Transact {
            anchor: acme,
            ..transact(&[2; 16], vec![Op::Put { table: orders(), rows: vec![order(1, Some("acme"))], if_absent: false }])
        };
        let head = pipeline.read_head(&anchored).unwrap();
        let Decision::Append { record, .. } = decide_at(&mut pipeline, &store, Frame::at(Version(2)), &anchored).await.unwrap() else {
            panic!("the transaction appends");
        };
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("a resolved transaction") };
        assert_eq!(tx.anchor(), acme);
        let receiver = tx.retaining_places(&head, |place: Place| place == acme).unwrap();
        assert!(!receiver.receipt_elsewhere(), "the receipt moves with its anchor place");
        assert_eq!(receiver.effects().len(), tx.effects().len());
        let giver = tx.retaining_places(&head, |place: Place| place.is_home()).unwrap();
        assert!(giver.receipt_elsewhere(), "the giver keeping only Home writes no receipt anchored at the moved place");
        assert!(!giver.effects().iter().any(|effect| matches!(effect, Effect::Put { .. })));
    }

    #[tokio::test]
    async fn a_home_table_that_holds_rows_keeps_its_class() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        committed(&mut pipeline, &store, Frame::at(Version(1)), &transact(&[1; 16], vec![Op::Put { table: seats(), rows: vec![seat(1, 7)], if_absent: false }])).await;
        let place = transact(&[2; 16], vec![Op::Declare {
            table: seats(), change: Declaration::Place(rtdb_value::id::PlacementClass::PlaceBy { column: "room".into() }),
        }]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(2)), &place).await, rtdb_value::id::PLACEMENT_IMMUTABLE);
        let placed_after_a_write = transact(&[3; 16], vec![
            Op::Put { table: orders(), rows: vec![order(1, Some("acme"))], if_absent: false },
            Op::Declare { table: orders(), change: Declaration::Place(rtdb_value::id::PlacementClass::PlaceBy { column: "customer".into() }) },
        ]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(3)), &placed_after_a_write).await, rtdb_value::id::PLACEMENT_IMMUTABLE);
        let head = pipeline.read_head(&place).unwrap();
        assert!(head.snapshot.placement(&seats()).is_home());
        assert!(head.snapshot.placement(&orders()).is_home());
        let keys = head.snapshot.lineage_keys();
        assert!(head.snapshot.id_iids(&seats()).is_ok_and(|iids| iids == keys.table(&seats())), "a home table keeps its 16-byte iids");
    }

    #[tokio::test]
    async fn an_erase_of_a_placed_row_names_its_locality_value_and_removes_the_row() {
        use rtdb_value::id::{PLACEMENT_LOCALITY, PlacementClass};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        let accepted = |receipts: &[Receipt]| assert!(!receipts.iter().any(|receipt| matches!(receipt.outcome, Outcome::Refused { .. })), "{receipts:?}");
        committed(&mut pipeline, &store, Frame::at(Version(1)), &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class.clone()) }])).await;
        committed(&mut pipeline, &store, Frame::at(Version(2)), &transact(&[2; 16], vec![
            Op::Put { table: orders(), rows: vec![order(1, Some("acme")), order(2, Some("zeta"))], if_absent: false },
        ])).await;
        let by_id = transact(&[3; 16], vec![Op::Erase { table: orders(), ids: vec![EntityId::Integer(1)], permit_digest: None }]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(3)), &by_id).await, PLACEMENT_LOCALITY, "an _id alone names no place");

        let placed = transact(&[4; 16], vec![Op::ErasePlaced {
            table: orders(), rows: vec![PlacedEntity { id: EntityId::Integer(1), locality: EntityId::String("acme".into()) }], permit_digest: None,
        }]);
        let Decision::Append { position, .. } = decide_at(&mut pipeline, &store, Frame::at(Version(4)), &placed).await.unwrap() else { panic!("no append") };
        accepted(&pipeline.acknowledge(position).unwrap());
        let keys = pipeline.durable().head().snapshot.lineage_keys().clone();
        let at = |id: i64, customer: &str| keys.table(&orders()).at(keys.place_of(&class, &EntityId::String(customer.into())), &EntityId::Integer(id));
        // The head's raw history keeps the put under the erase until the erase is armed and masked; what the erase decides
        // is where it lands: newest at the row's placed iid.
        let erased = |events: &[rtdb_format::data::StoredOperation]| matches!(events.first(), Some(rtdb_format::data::StoredOperation::Erase));
        let events = placed_events(&pipeline, &store, &placed, &[at(1, "acme"), at(2, "zeta")]).await;
        assert!(erased(&events[0]), "the erase lands at the placed row's place: {events:?}");
        assert!(!erased(&events[1]) && events[1].len() == 1, "a row at another place stays: {events:?}");

        // The writer arms an erase before it decides another (`EraseRecorded`), which this pipeline has no ledger for: the
        // second erase runs on a pipeline of its own.
        let mut other = self::pipeline(&store);
        committed(&mut other, &store, Frame::at(Version(1)), &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class.clone()) }])).await;
        let put_then_erase = transact(&[5; 16], vec![
            Op::Put { table: orders(), rows: vec![order(3, Some("acme"))], if_absent: false },
            Op::Erase { table: orders(), ids: vec![EntityId::Integer(3)], permit_digest: None },
        ]);
        let Decision::Append { position, .. } = decide_at(&mut other, &store, Frame::at(Version(2)), &put_then_erase).await.unwrap() else { panic!("no append") };
        accepted(&other.acknowledge(position).unwrap());
        let events = placed_events(&other, &store, &put_then_erase, &[at(3, "acme")]).await;
        assert!(erased(&events[0]), "an erase by _id after a put of the same request erases the row the put placed: {events:?}");
    }

    /// The events the head holds at each of `iids` of `orders`, newest first.
    async fn placed_events(
        pipeline: &TransactPipeline, store: &Arc<dyn ObjectStore>, probe: &Transact, iids: &[rtdb_value::id::Iid],
    ) -> Vec<Vec<rtdb_format::data::StoredOperation>> {
        let head = pipeline.read_head(probe).unwrap();
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(store), 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let keys_read = iids.iter().map(|iid| ReadKey::Point { table: orders(), iid: *iid }).collect::<BTreeSet<_>>();
        let reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys_read, head.cut(), &mut admission).await.unwrap();
        iids.iter().map(|iid| rtdb_fold_persisted::meta::store_rows::StoreReads::point(&reads, &orders(), *iid).unwrap().iter()
            .map(|event| event.operation.clone()).collect()).collect()
    }

    /// SHARD-v1 §7: a delete of a row of a table placed by a column names its locality value, and the writer deletes the
    /// row at the place that value keys it at, as `Effect::DeletePlaced`; a delete by `_id` alone deletes it only where
    /// a put of the same request keyed it.
    #[tokio::test]
    async fn a_delete_of_a_placed_row_names_its_locality_value_and_deletes_the_row_at_its_place() {
        use rtdb_format::data::StoredOperation;
        use rtdb_value::id::{PLACEMENT_LOCALITY, PlacementClass};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        committed(&mut pipeline, &store, Frame::at(Version(1)), &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class.clone()) }])).await;
        committed(&mut pipeline, &store, Frame::at(Version(2)), &transact(&[2; 16], vec![
            Op::Put { table: orders(), rows: vec![order(1, Some("acme")), order(2, Some("zeta"))], if_absent: false },
        ])).await;
        let placed = |id: i64, customer: &str| PlacedEntity { id: EntityId::Integer(id), locality: EntityId::String(customer.into()) };
        let delete = transact(&[3; 16], vec![Op::DeletePlaced { table: orders(), rows: vec![placed(1, "acme")], valid: None }]);
        let Decision::Append { position, record } = decide_at(&mut pipeline, &store, Frame::at(Version(3)), &delete).await.unwrap() else { panic!("no append") };
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("a resolved transaction") };
        let keys = pipeline.read_head(&delete).unwrap().snapshot.lineage_keys().clone();
        let at = |id: i64, customer: &str| keys.table(&orders()).at(keys.place_of(&class, &EntityId::String(customer.into())), &EntityId::Integer(id));
        assert!(tx.effects().iter().any(|effect| matches!(effect, Effect::DeletePlaced { iid, id: EntityId::Integer(1), .. } if *iid == at(1, "acme"))),
            "{:?}", tx.effects());
        assert!(tx.writes_beyond_erasure() && !tx.erases(), "a placed delete is a row write, not an erase");
        assert!(matches!(pipeline.acknowledge(position).unwrap().as_slice(), [Receipt { outcome: Outcome::Then, .. }]));

        let put_then_delete = transact(&[4; 16], vec![
            Op::Put { table: orders(), rows: vec![order(3, Some("acme"))], if_absent: false },
            Op::Delete { table: orders(), ids: vec![EntityId::Integer(3)], valid: None },
        ]);
        committed(&mut pipeline, &store, Frame::at(Version(4)), &put_then_delete).await;
        let unkeyed = transact(&[5; 16], vec![Op::Delete { table: orders(), ids: vec![EntityId::Integer(2)], valid: None }]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(5)), &unkeyed).await, PLACEMENT_LOCALITY, "an _id alone names no place");

        let events = placed_events(&pipeline, &store, &unkeyed, &[at(1, "acme"), at(2, "zeta"), at(3, "acme")]).await;
        let deletes = |events: &[StoredOperation]| events.iter().filter(|operation| matches!(operation, StoredOperation::Delete)).count();
        assert_eq!((deletes(&events[0]), events[0].len()), (1, 2), "the placed delete lands at the row's place: {:?}", events[0]);
        assert_eq!((deletes(&events[1]), events[1].len()), (0, 1), "a row at another place stays: {:?}", events[1]);
        assert_eq!((deletes(&events[2]), events[2].len()), (1, 2),
            "a delete by _id after a put of the same request deletes the row the put placed: {:?}", events[2]);
    }

    /// SHARD-v1 §7: a row assigned another locality value moves, as one transaction that deletes it at its old place and
    /// puts it at its new one. One transaction keys an `_id` at a second place only so: a delete at another place after
    /// a put, or a third place, is refused `rtdb.place/locality`.
    #[tokio::test]
    async fn a_placed_row_moves_as_a_delete_at_its_old_place_and_a_put_at_its_new_one() {
        use rtdb_format::data::StoredOperation;
        use rtdb_value::id::{PLACEMENT_LOCALITY, PlacementClass};
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        committed(&mut pipeline, &store, Frame::at(Version(1)), &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class.clone()) }])).await;
        committed(&mut pipeline, &store, Frame::at(Version(2)), &transact(&[2; 16], vec![
            Op::Put { table: orders(), rows: vec![order(1, Some("acme"))], if_absent: false },
        ])).await;
        let placed = |id: i64, customer: &str| PlacedEntity { id: EntityId::Integer(id), locality: EntityId::String(customer.into()) };
        let delete = |customer: &str| Op::DeletePlaced { table: orders(), rows: vec![placed(1, customer)], valid: None };
        let put = |customer: &str| Op::Put { table: orders(), rows: vec![order(1, Some(customer))], if_absent: false };

        let put_then_delete = transact(&[3; 16], vec![put("zeta"), delete("acme")]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(3)), &put_then_delete).await, PLACEMENT_LOCALITY,
            "a delete at another place after a put is no move");
        let third = transact(&[4; 16], vec![delete("acme"), put("zeta"), put("omega")]);
        assert_eq!(refusal(&mut pipeline, &store, Frame::at(Version(4)), &third).await, PLACEMENT_LOCALITY, "a row moves once in a transaction");
        let moved = transact(&[5; 16], vec![delete("acme"), put("zeta")]);
        committed(&mut pipeline, &store, Frame::at(Version(5)), &moved).await;

        let keys = pipeline.read_head(&moved).unwrap().snapshot.lineage_keys().clone();
        let at = |customer: &str| keys.table(&orders()).at(keys.place_of(&class, &EntityId::String(customer.into())), &EntityId::Integer(1));
        let events = placed_events(&pipeline, &store, &moved, &[at("acme"), at("zeta"), at("omega")]).await;
        let counts = |events: &[StoredOperation]| (
            events.iter().filter(|operation| matches!(operation, StoredOperation::Delete)).count(),
            events.iter().filter(|operation| matches!(operation, StoredOperation::Put(_))).count(),
        );
        assert_eq!(counts(&events[0]), (1, 1), "the row is deleted at its old place: {:?}", events[0]);
        assert_eq!(counts(&events[1]), (0, 1), "and put at its new one: {:?}", events[1]);
        assert!(events[2].is_empty(), "a refused move writes nothing: {:?}", events[2]);
    }

    #[test]
    fn a_timed_frame_reserves_the_position_after_its_own() {
        assert_eq!(Frame::timed(Version(7)).unwrap(), Frame { position: Version(7), terminal: Some(Version(8)), time: None, commit_ts: None });
        assert!(Frame::timed(Version(u64::MAX)).is_err());
        let granted = Frame::at(Version(7)).granted(Ok(Timestamp(9)));
        assert_eq!((granted.position, granted.terminal, granted.time), (Version(7), None, Some(Ok(Timestamp(9)))));
    }

    /// SHARD-v1 §3 step 5: a decision takes its time from its grant, and the grant's time is the one the decision
    /// assigned itself before the sequencer granted times (`assign` after the predecessor with the floor `now`).
    #[tokio::test]
    async fn a_decision_takes_the_time_its_grant_assigned() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut ungranted = pipeline(&store);
        let mut granted = pipeline(&store);
        for (position, key) in [(1, [1; 16]), (2, [2; 16]), (3, [3; 16])] {
            let request = delete(&key);
            let previous = granted.predecessor();
            let time = crate::system_time::assign(
                None, (previous.basis.position() > 0).then_some(previous.system_time.0),
                crate::system_time::TimeReq::Observed(1_000),
            ).map(Timestamp);
            decide_at(&mut ungranted, &store, Frame::at(Version(position)), &request).await.unwrap();
            decide_at(&mut granted, &store, Frame::at(Version(position)).granted(time), &request).await.unwrap();
            assert_eq!(granted.predecessor(), ungranted.predecessor(), "the granted time is today's time at {position}");
            assert_eq!(Ok(granted.predecessor().system_time), time);
        }
        let mut forced = pipeline(&store);
        decide_at(&mut forced, &store, Frame::at(Version(1)).granted(Ok(Timestamp(77))), &delete(&[1; 16])).await.unwrap();
        assert_eq!(forced.predecessor().system_time, Timestamp(77), "the decision assigns no time of its own");
        let refused = decide_at(&mut pipeline(&store), &store,
            Frame::at(Version(1)).granted(Err(crate::system_time::TimeRefusal::Exhausted)), &delete(&[1; 16])).await;
        assert_eq!(refused.err().map(|error| error.code), Some("xtdb/time-overflow".into()));
    }

    /// SHARD-v1 §5: a Store append takes its grant's time, which is its own rule's (after `last_sql_time`, at the
    /// sample), so a granted Store append decides at N = 1 exactly what an ungranted one does.
    #[tokio::test]
    async fn a_store_append_takes_the_time_its_grant_assigned() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let append = |key: u8| transact(&[key; 16], vec![Op::Store(StoreAppend {
            writes: Vec::new(), bounds: Vec::new(), derives: Vec::new(), window: Window::default(), alternative: None,
        })]);
        let mut ungranted = pipeline(&store);
        let mut granted = pipeline(&store);
        for position in 1..=3u8 {
            let previous = granted.predecessor();
            let time = crate::system_time::assign(
                None, (previous.basis.position() > 0).then_some(previous.system_time.0),
                crate::system_time::TimeReq::Observed(1_000),
            ).map(Timestamp);
            let version = Version(position.into());
            assert!(matches!(decide_at(&mut ungranted, &store, Frame::at(version), &append(position)).await.unwrap(), Decision::Append { .. }));
            assert!(matches!(decide_at(&mut granted, &store, Frame::at(version).granted(time), &append(position)).await.unwrap(), Decision::Append { .. }));
            assert_eq!(granted.predecessor(), ungranted.predecessor(), "the granted time is today's time at {position}");
        }
        let mut forced = pipeline(&store);
        decide_at(&mut forced, &store, Frame::at(Version(1)).granted(Ok(Timestamp(77))), &append(1)).await.unwrap();
        assert_eq!(forced.predecessor().system_time, Timestamp(77), "the Store append assigns no time of its own");
        let refused = decide_at(&mut pipeline(&store), &store,
            Frame::at(Version(1)).granted(Err(crate::system_time::TimeRefusal::Exhausted)), &append(1)).await;
        assert_eq!(refused.err().map(|error| error.code), Some("xtdb/time-overflow".into()));
    }

    #[tokio::test]
    async fn staged_decisions_keep_commit_ts_below_system_time_and_expose_speculative_moment_time() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);

        decide_at(&mut pipeline, &store, Frame::at(Version(1)).granted(Ok(Timestamp(1_000))).with_commit_ts(Timestamp(500)),
            &delete(&[1; 16])).await.unwrap();
        assert_eq!(pipeline.meta().census_fold().moment_time(), Timestamp(500));
        assert_eq!(pipeline.durable().head().meta.census_fold().moment_time(), Timestamp::MIN);

        // Second staged decision advances bitemporal system_time while commit_ts stays at 500.
        decide_at(&mut pipeline, &store, Frame::at(Version(2)).granted(Ok(Timestamp(1_001))).with_commit_ts(Timestamp(500)),
            &delete(&[2; 16])).await.unwrap();
        assert_eq!(pipeline.meta().census_fold().moment_time(), Timestamp(500));

        // A third staged decision below the speculative moment_time is still refused.
        let regressed = decide_at(&mut pipeline, &store, Frame::at(Version(3)).granted(Ok(Timestamp(1_002))).with_commit_ts(Timestamp(499)),
            &delete(&[3; 16])).await.err().expect("a commit time below the speculative moment is refused");
        assert_eq!(regressed.code, "rtdb.census/moment-regressed");

        pipeline.acknowledge(2).unwrap();
        assert_eq!(pipeline.durable().head().meta.census_fold().moment_time(), Timestamp(500));
        assert_eq!(pipeline.meta().census_fold().moment_time(), Timestamp(500));
    }

    #[tokio::test]
    async fn refused_terminal_stages_at_original_commit_ts_not_system_time() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut pipeline = pipeline(&store);
        let mut timed = delete(&[1; 16]);
        timed.window.before = Some(Timestamp(1_500));

        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let head = pipeline.read_head(&timed).unwrap();
        let keys = pipeline.read_keys(&timed, None);
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let frame = Frame::timed(Version(1)).unwrap().granted(Ok(Timestamp(1_000))).with_commit_ts(Timestamp(5_000));
        loop {
            match pipeline.decide(frame, &timed, &reads, Timestamp(1_000), &[TIMED_TRANSACT], &NoClaims).unwrap() {
                Decision::NeedReads(more) =>
                    reads.merge(rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await.unwrap()).unwrap(),
                Decision::Append { position: 1, .. } => break,
                other => panic!("expected timed append at position 1, got {}", matches!(other, Decision::Answer(_))),
            }
        }
        pipeline.acknowledge(1).unwrap();
        assert_eq!(pipeline.durable().head().meta.census_fold().moment_time(), Timestamp::MIN);

        // Witnessed upper past `window.before` produces a Refuse terminal staged at original.commit_ts (5_000), not system_time (1_000).
        let terminal = pipeline.terminal(1, Timestamp(2_000)).unwrap();
        assert_eq!(terminal.position, 2);
        assert_eq!(pipeline.meta().census_fold().moment_time(), Timestamp(5_000));

        pipeline.acknowledge(2).unwrap();
        assert_eq!(pipeline.durable().head().meta.census_fold().moment_time(), Timestamp(5_000));
        assert_eq!(pipeline.meta().census_fold().moment_time(), Timestamp(5_000));
    }

    #[tokio::test]
    async fn a_participant_share_keeps_its_split_rows_and_counts_census_at_commit_ts() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        use rtdb_value::id::{Place, PlacementClass};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut coordinator = pipeline(&store);
        let class = PlacementClass::PlaceBy { column: "customer".into() };
        committed(&mut coordinator, &store, Frame::at(Version(1)),
            &transact(&[1; 16], vec![Op::Declare { table: orders(), change: Declaration::Place(class) }])).await;
        let both = transact(&[2; 16], vec![
            Op::Put { table: orders(), rows: vec![order(1, Some("acme"))], if_absent: false },
            Op::Put { table: seats(), rows: vec![seat(1, 7)], if_absent: false },
        ]);
        let head = coordinator.read_head(&both).unwrap();
        let Decision::Append { record, .. } = decide_at(
            &mut coordinator, &store, Frame::at(Version(2)).with_commit_ts(Timestamp(50_000)), &both,
        ).await.unwrap() else {
            panic!("the transaction appends");
        };
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("a resolved transaction") };
        let share = tx.retaining_places(&head, |place: Place| !place.is_home()).unwrap();
        let encoded = TransactionRecord::Tx(share).encode().unwrap().to_vec();

        let mut participant = pipeline(&store).into_durable();
        participant.fold_place(
            rtdb_fold_persisted::meta::place_effect(&[PlaceRange::Prefixes { start: [0; 4], end: None }], ShardId(1), 1, 1),
            ShardId(1),
        ).unwrap();
        let TransactionRecord::Tx(for_participant) = crate::log_entry::share_for(&encoded, participant.head(), ShardId(1)).unwrap() else {
            panic!("a share decodes as a resolved transaction");
        };
        assert!(for_participant.receipt_elsewhere());
        assert_eq!(for_participant.effects().iter().filter(|effect| matches!(effect, Effect::Put { .. })).count(), 1);
        let TransactionRecord::Tx(for_home) = crate::log_entry::share_for(&encoded, participant.head(), ShardId::HOME).unwrap() else {
            panic!("a share decodes as a resolved transaction");
        };
        assert!(!for_home.receipt_elsewhere());

        participant.apply(2, TransactionRecord::Tx(for_participant)).unwrap();
        let ungrouped = participant.head().meta.census_aggregate().ungrouped_moments();
        assert_eq!(ungrouped.totals.live_keys, 1);
        assert_eq!(participant.head().meta.census_fold().moment_time(), Timestamp(50_000));
        assert_eq!(ungrouped.moments[0].value(), 50_000);
    }

    #[test]
    fn decision_implements_debug() {
        let decision = Decision::NeedReads(BTreeSet::new());
        assert!(format!("{decision:?}").contains("NeedReads"));
        let err: Result<Decision> = Err(Anomaly::incorrect("rtdb.test/debug", "refused"));
        assert_eq!(err.unwrap_err().code, "rtdb.test/debug");
    }
}
