//! The writer's commit pipeline (DESIGN.md, "Write-path performance rules").
//!
//! Execution never waits for durability; only replies do. The writer decides each `Transact`
//! against a speculative head: the durable head with every staged write decided but not yet
//! acknowledged on top (`Snapshot::with_staged`). It hands the driver one record per
//! transaction at increasing positions, which the driver appends in position order and may group
//! into one journal request. When the journal acknowledges a position, every decision through it
//! becomes durable and its receipt is released. If an append fails or the writer's epoch is in
//! doubt, the unacknowledged suffix is withdrawn: its callers learn that the outcome is unknown and
//! recover with `TxStatus` by key. Nothing acknowledged depends on a withdrawn decision, because
//! decisions are made, acknowledged and withdrawn in position order.
//!
//! A decision reads only what the holder prefetched for it. When it needs more, the pipeline
//! answers [`Decision::NeedReads`] and stages nothing; the holder prefetches those keys at
//! [`TransactPipeline::read_head`] into the same admission and decides again with the same clock
//! sample.
//!
//! # Timed writes
//!
//! A timed write (`window.before`) at position `p` publishes at its terminal record at `p + 1`:
//! `Settle` when the original record was durable before the cutoff, else `Refuse`. The terminal
//! record can only be produced after `p` is acknowledged, so the pipeline reserves `p + 1` and
//! keeps deciding: later decisions assume the write will settle, and their positions start at
//! `p + 2`. The driver appends in position order, so nothing after the reserved position is
//! appended before [`TransactPipeline::terminal`] fills it; the terminal record and the waiting
//! decisions then go out in one group. On the rare `Refuse`, every decision after `p + 1` assumed
//! effects that will not publish. None of them can have been appended (the hole blocked them), so
//! the pipeline drops them and returns their requests' keys to be decided again: their outcome is
//! not unknown.
use std::collections::{BTreeMap, VecDeque};

use rtdb_index::live::StagedWrite;

use super::holder::{Cut, FoldMeta, FoldMetaEffect, HeadState, ReadKey, ReadSet, Staged, stage};
use super::state::{Input, Resolved, refused_terminal};
use super::*;

/// What the pipeline asks the driver to do with one request.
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
    next_position: u64,
    max_in_flight: usize,
}

impl TransactPipeline {
    /// `durable` is the folded state through the journal's committed end, and the next append
    /// goes at `next_position`. `max_in_flight` bounds the speculative suffix.
    pub fn new(durable: TransactState, next_position: u64, max_in_flight: usize) -> Result<Self> {
        if durable.pending.is_some() {
            return Err(Anomaly::fault("rtdb/transaction-pending",
                "Order the recovered timed write's refusal before opening the pipeline"));
        }
        if next_position <= durable.cut().basis.position() {
            return Err(order_error("The pipeline must start after the durable prefix"));
        }
        Ok(Self {
            meta: Arc::clone(&durable.head().meta),
            cut: durable.cut(),
            durable,
            staged: VecDeque::new(),
            in_flight: VecDeque::new(),
            deciding: BTreeMap::new(),
            timed: BTreeMap::new(),
            next_position,
            max_in_flight: max_in_flight.max(1),
        })
    }

    /// The acknowledged state. Reads and `TxStatus` use only this.
    pub fn durable(&self) -> &TransactState { &self.durable }
    pub fn durable_mut(&mut self) -> &mut TransactState { &mut self.durable }

    pub fn into_durable(self) -> TransactState { self.durable }

    /// Raises the store history floor in the durable head and in the metadata every staged decision publishes, so neither
    /// the next decision nor the adoption of an acknowledged one reverts it.
    pub fn reclaim_store_history(&mut self, keep_from: u64) -> Result<()> {
        let effect = FoldMetaEffect::ReclaimStoreHistory { keep_from };
        let raise = |meta: &Arc<FoldMeta>| meta.apply(effect.clone()).map(Arc::new);
        self.durable.reclaim_store_history(keep_from)?;
        self.meta = raise(&self.meta)?;
        for in_flight in &mut self.in_flight {
            if let Entry::Untimed { meta, .. } = &mut in_flight.entry { *meta = raise(meta)?; }
        }
        for timed in self.timed.values_mut() {
            timed.prepared.meta = raise(&timed.prepared.meta)?;
        }
        Ok(())
    }

    pub fn last_store_reading(&self) -> Option<Timestamp> { self.meta.last_store_reading() }

    pub fn next_position(&self) -> u64 { self.next_position }

    pub fn in_flight(&self) -> usize { self.in_flight.len() }

    /// The head a decision of `request` reads at: a validation answers at the durable head and
    /// never reveals an unacknowledged decision; everything else decides at the speculative head.
    pub fn read_head(&self, request: &Transact) -> Result<HeadState> {
        if request.validates_only() { return Ok(self.durable.head().clone()); }
        self.speculative()
    }

    /// The first-round keys of `request`; see [`TransactState::read_keys`].
    pub fn read_keys(&self, request: &Transact, authority: Option<ScopedTransact<'_>>) -> BTreeSet<ReadKey> {
        state::read_keys(&self.meta, request, authority)
    }

    fn speculative(&self) -> Result<HeadState> {
        let head = self.durable.head();
        if self.staged.is_empty() { return Ok(head.clone()); }
        let staged = self.staged.iter().map(|(_, write)| Arc::clone(write)).collect::<Vec<_>>();
        Ok(HeadState { snapshot: head.snapshot.with_staged(&staged)?, catalog: Arc::clone(&head.catalog), meta: Arc::clone(&self.meta) })
    }

    pub fn next_closure_scan_route(&self, reads: &ReadSet, after: Option<ClosureRoute>) -> Result<Lookup<Option<ClosureRoute>>> {
        let head = self.speculative()?;
        let reads = holder::Reads::new(reads);
        let view = state::View { head: &head, cut: self.cut, reads: &reads, pending: false };
        let result = address_close::scan::next_route(&view, after);
        let misses = reads.misses();
        if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
        result.map(Lookup::Found)
    }

    /// Stage one private bounded closure inventory page and its exact marker tombstones at the
    /// acknowledged predecessor. The record's acknowledgement advances scan progress while the
    /// serving fence remains in place.
    pub fn decide_closure_scan(&mut self, route: ClosureRoute, writer: StoreWriterClaim, reads: &ReadSet, now: Timestamp)
        -> Result<Option<Decision>>
    {
        if !self.in_flight.is_empty() || !self.timed.is_empty() || self.durable.pending.is_some() {
            return Ok(None);
        }
        let head = self.durable.head().clone();
        let set = reads;
        let reads = holder::Reads::new(set);
        let view = state::View { head: &head, cut: self.cut, reads: &reads, pending: false };
        let position = self.next_position;
        let staged = (|| {
            address_close::scan::require_writer(&view, writer)?;
            let Some(scan) = address_close::scan::PreparedScan::take(&view, route)? else { return Ok(None); };
            let (tx, cut) = scan.stage(&view, writer, position, now)?;
            if view.receipt(tx.receipt_namespace, &tx.receipt.key)?.is_some() {
                return Err(invalid_record());
            }
            Ok(Some((tx, cut)))
        })();
        let misses = reads.misses();
        if !misses.is_empty() { return Ok(Some(Decision::NeedReads(misses))); }
        let Some((tx, cut)) = staged? else { return Ok(None); };
        let key = TxKey { namespace: tx.receipt_namespace, key: tx.receipt.key.clone() };
        let row = StoredReceipt::of(tx.receipt.clone(), &tx).row(tx.receipt_namespace)?;
        let Staged { write, meta } = stage(&head, cut, &tx.effects, Some(row), self.durable.memory())?;
        let record = TransactionRecord::Tx(tx.clone()).encode()?;
        let next = position.checked_add(1).ok_or_else(exhausted)?;
        self.push_staged(position, write.clone(), meta.clone(), cut);
        self.next_position = next;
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

    /// Decide one request against the speculative head.
    pub fn decide(
        &mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
    ) -> Result<Decision> {
        self.decide_after(request, reads, now, features, claims, None)
    }

    /// Decide one request in an admitted scope (see [`TransactState::resolve_scoped`]).
    pub fn decide_scoped(
        &mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: ScopedTransact<'_>,
    ) -> Result<Decision> {
        self.decide_after(request, reads, now, features, claims, Some(authority))
    }

    pub fn decide_after(
        &mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>,
    ) -> Result<Decision> {
        self.decide_with(Input {
            request, position: 0, now, features, claims, authority, workload: None, funding: None, timed_store: None,
            derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, None)
    }

    pub fn decide_workload(&mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str],
                           claims: &dyn ClaimVerifier, workload: &workload::Admission) -> Result<Decision> {
        self.decide_with(Input {
            request, position: 0, now, features, claims, authority: None, workload: Some(workload), funding: None,
            timed_store: None, derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn decide_funded(
        &mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>, funding: FundingInput, record_limit: usize,
    ) -> Result<Decision> {
        self.decide_with(Input {
            request, position: 0, now, features, claims, authority, workload: None, funding: Some(funding),
            timed_store: None, derive_work_capacity: MAX_ORDERED_DERIVE_WORK,
        }, reads, Some(record_limit))
    }

    /// Preview two fresh Store writes from the acknowledged prefix without staging either of
    /// them. `reads` is prefetched at the durable head for both requests: the effect may not
    /// read what its companion writes, since that read would miss the companion's write.
    #[allow(clippy::too_many_arguments)]
    pub fn preview_timed_store_pair(
        &self, companion: &Transact, effect: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, cutoff: TimedJournalCutoff,
    ) -> Result<(Decision, Decision)> {
        self.preview_timed_store_pair_with_derive_capacity(
            companion, effect, reads, now, features, claims, cutoff, MAX_ORDERED_DERIVE_WORK,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn preview_timed_store_pair_with_derive_capacity(
        &self, companion: &Transact, effect: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, cutoff: TimedJournalCutoff, derive_work_capacity: u64,
    ) -> Result<(Decision, Decision)> {
        self.require_store_pair_prefix()?;
        if companion.key == effect.key || companion.readmission_epoch_seeds().is_some()
            || companion.store_append().is_none_or(|append| append.writes.is_empty())
        {
            return Err(timed_store_shape());
        }
        let memory = self.durable.memory();
        type Staged = (Decision, PreparedAppend, Arc<StagedWrite>);
        let resolve = |request, head: &HeadState, position, timing| -> Result<std::result::Result<Staged, BTreeSet<ReadKey>>> {
            let input = Input { request, position, now, features, claims, authority: None, workload: None, funding: None,
                timed_store: timing, derive_work_capacity };
            match state::resolve(head, false, memory, reads, input)? {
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
        let durable = self.durable.head();
        let position = self.next_position;
        let (companion_decision, prepared, write) = match resolve(companion, durable, position, None)? {
            Ok(staged) => staged,
            Err(keys) => return Ok((Decision::NeedReads(keys.clone()), Decision::NeedReads(keys))),
        };
        let TransactionRecord::Tx(written) = prepared.record() else { return Err(timed_store_refused()); };
        let effect_reads = state::read_keys(&durable.meta, effect, None);
        if written.effects.iter().filter_map(Effect::row_key)
            .any(|(table, id)| effect_reads.contains(&holder::point(table, &id))
                || effect.guards.iter().any(|guard| matches!(guard, Guard::Unwritten { range, .. }
                    if *table == store_table() && matches!(&id, EntityId::Binary(key) if range.contains(key)))))
        {
            return Err(timed_store_shape());
        }
        let after = HeadState {
            snapshot: durable.snapshot.with_staged(std::slice::from_ref(&write))?,
            catalog: Arc::clone(&durable.catalog),
            meta: Arc::clone(&prepared.meta),
        };
        let effect_position = position.checked_add(1).ok_or_else(exhausted)?;
        let effect_decision = match resolve(effect, &after, effect_position, Some(cutoff.into()))? {
            Ok((decision, _, _)) => decision,
            Err(keys) => Decision::NeedReads(keys),
        };
        Ok((companion_decision, effect_decision))
    }

    /// Stage the timed effect after its companion is acknowledged.
    pub fn decide_timed_store(
        &mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        cutoff: TimedJournalCutoff,
    ) -> Result<Decision> {
        self.decide_timed_store_with_derive_capacity(request, reads, now, features, claims, cutoff, MAX_ORDERED_DERIVE_WORK)
    }

    #[allow(clippy::too_many_arguments)]
    fn decide_timed_store_with_derive_capacity(
        &mut self, request: &Transact, reads: &ReadSet, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        cutoff: TimedJournalCutoff, derive_work_capacity: u64,
    ) -> Result<Decision> {
        self.require_store_pair_prefix()?;
        let decision = self.decide_with(Input {
            request, position: 0, now, features, claims, authority: None, workload: None, funding: None,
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

    fn decide_with(&mut self, input: Input<'_>, reads: &ReadSet, record_limit: Option<usize>) -> Result<Decision> {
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
            return match state::resolve(self.durable.head(), false, self.durable.memory(), reads, Input { position, ..input })? {
                Resolved::Answered(receipt) => Ok(Decision::Answer(receipt)),
                Resolved::NeedReads(keys) => Ok(Decision::NeedReads(keys)),
                Resolved::Decided(..) => Err(order_error("A validation cannot append")),
            };
        }
        if self.in_flight.len() >= self.max_in_flight {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/pipeline-full",
                "The writer has the maximum number of unacknowledged transactions"));
        }
        let position = self.next_position;
        let head = self.speculative()?;
        let (prepared, write) = match state::resolve(&head, false, self.durable.memory(), reads, Input { position, ..input })? {
            Resolved::Answered(receipt) => return Ok(Decision::Answer(receipt)),
            Resolved::NeedReads(keys) => return Ok(Decision::NeedReads(keys)),
            Resolved::Decided(prepared, write) => (prepared, write),
        };
        let bytes = prepared.record.encode()?;
        let TransactionRecord::Tx(tx) = &prepared.record else { return Err(order_error("A decision prepares a Tx record")) };
        if let Some(limit) = record_limit {
            let charge = if authority.is_some() {
                tx.canonical_request().ok_or_else(invalid_record)?.as_bytes().len().saturating_mul(4).saturating_add(4096)
            } else {
                bytes.len()
            };
            if charge > limit {
                return Err(Anomaly::incorrect("rtdb/decision-clock-record-size", "The funded transaction exceeds the journal record limit").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded));
            }
        }
        let timed = tx.before.is_some();
        let next = position.checked_add(if timed { 2 } else { 1 }).ok_or_else(exhausted)?;
        let (cut, meta) = (prepared.cut, Arc::clone(&prepared.meta));
        let entry = if funding.is_some() {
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
        self.next_position = next;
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
        if refused {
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
            let Staged { write, meta } = stage(self.durable.head(), cut, &[], Some(row), self.durable.memory())?;
            self.staged.clear();
            self.push_staged(position, write, meta, cut);
            self.next_position = position + 1;
        } else {
            // After a withdrawal the slot may be the next free position; never reuse it.
            self.next_position = self.next_position.max(position + 1);
        }
        let bytes = record.encode()?;
        self.in_flight.insert(
            self.in_flight.iter().take_while(|entry| entry.position < position).count(),
            InFlight { position, key, entry: Entry::Terminal { record } },
        );
        Ok(Terminal { position, record: bytes, redecide })
    }

    /// The journal has made every position through `through` durable under this writer. Folds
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

    /// Reserves the next position for a record that is not a transaction (`Lease`, `Pin`, …),
    /// keeping the driver's appends in position order.
    pub fn reserve(&mut self) -> Result<u64> {
        let position = self.next_position;
        self.next_position = position.checked_add(1).ok_or_else(exhausted)?;
        Ok(position)
    }

    /// The append failed or this writer's epoch is in doubt. Drops every unacknowledged decision
    /// and returns their keys: those callers get "outcome unknown" and recover with `TxStatus`.
    /// Then fold any records the journal committed beyond the acknowledged prefix with
    /// [`Self::recover`], and continue with [`Self::resume`].
    pub fn withdraw(&mut self) -> Vec<TxKey> {
        self.deciding.clear();
        self.staged.clear();
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        self.in_flight.drain(..).map(|entry| entry.key).collect()
    }

    /// After [`Self::withdraw`]: folds one record the journal committed at `position` beyond the
    /// acknowledged prefix, in position order. A returned receipt is final and may be released to
    /// a caller that is asking `TxStatus`.
    pub fn recover(&mut self, position: u64, record: &[u8]) -> Result<Option<Receipt>> {
        self.recover_decoded(position, TransactionRecord::decode(record)?)
    }

    pub fn recover_decoded(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        if !self.in_flight.is_empty() { return Err(order_error("Withdraw before recovering committed records")); }
        let terminal_of = match &record {
            TransactionRecord::Settle { tx_lsn } | TransactionRecord::Refuse { tx_lsn } => Some(*tx_lsn),
            TransactionRecord::Tx(_) => None,
        };
        let receipt = self.durable.apply(position, record)?;
        if let Some(tx_lsn) = terminal_of { self.timed.remove(&tx_lsn); }
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        Ok(receipt)
    }

    /// After [`Self::withdraw`] and any [`Self::recover`]: decide again from the durable prefix,
    /// appending from `next_position` (after the journal's committed end). A timed write whose
    /// original record is durable keeps its reserved terminal slot: decisions resume after it,
    /// assuming it settles, and [`Self::terminal`] fills the slot.
    pub fn resume(&mut self, next_position: u64) -> Result<()> {
        if !self.in_flight.is_empty() { return Err(order_error("Withdraw before resuming")); }
        if next_position <= self.durable.cut().basis.position() {
            return Err(order_error("The pipeline must resume after the durable prefix"));
        }
        self.next_position = next_position;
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
                self.next_position = self.next_position.max(position + 2);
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

fn exhausted() -> Anomaly { order_error("The journal position space is exhausted") }

#[cfg(test)]
mod reclaim_tests {
    use rtdb_index::catalog::PageCache;
    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_types::{MemoryBudget, kernel::Incarnation};

    use super::*;

    #[test]
    fn reclaiming_store_history_raises_the_floor_the_next_decision_reads() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(Incarnation([3; 32]), FoldMeta::new([1; 16]), &store, PageCache::new(1 << 20),
            rtdb_trie::TrieConfig::default());
        let mut pipeline = TransactPipeline::new(TransactState::new(head, MemoryBudget::new(1 << 20)), 1, 4).unwrap();
        pipeline.reclaim_store_history(5).unwrap();
        pipeline.reclaim_store_history(3).unwrap();
        assert_eq!(pipeline.durable().head().meta.store_history_floor(), 5);
        assert_eq!(pipeline.meta.store_history_floor(), 5, "the speculative metadata sees the floor without a rebase");
        assert_eq!(pipeline.cut, pipeline.durable().cut());
    }
}
