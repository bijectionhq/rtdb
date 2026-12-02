//! The writer's commit pipeline (DESIGN.md, "Write-path performance rules").
//!
//! Execution never waits for durability; only replies do. The writer decides each
//! `Transact` against a speculative index: the durable prefix plus every decision made
//! but not yet acknowledged. It hands the driver one record per transaction at increasing
//! positions, which the driver appends in position order and may group into one journal
//! request. When the journal acknowledges a position, every decision through it becomes
//! durable and its receipt is released. If an append fails or the writer's epoch is in
//! doubt, the unacknowledged suffix is withdrawn: its callers learn that the outcome is
//! unknown and recover with `TxStatus` by key. Nothing acknowledged depends on a
//! withdrawn decision, because decisions are made, acknowledged and withdrawn in position
//! order.
//!
//! # Timed writes
//!
//! A timed write (`window.before`) at position `p` publishes at its terminal record at
//! `p + 1`: `Settle` when the original record was durable before the cutoff, else
//! `Refuse`. The terminal record can only be produced after `p` is acknowledged, so the
//! pipeline reserves `p + 1` and keeps deciding: later decisions assume the write will
//! settle, and their positions start at `p + 2`. The driver appends in position order, so
//! nothing after the reserved position is appended before [`TransactPipeline::terminal`]
//! fills it; the terminal record and the waiting decisions then go out in one group. On
//! the rare `Refuse`, every decision after `p + 1` assumed effects that will not publish.
//! None of them can have been appended (the hole blocked them), so the pipeline drops them
//! and returns their requests' keys to be decided again: their outcome is not unknown.
use std::collections::{BTreeMap, VecDeque};

use super::*;

/// What the pipeline asks the driver to do with one request.
pub enum Decision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at
    /// the durable prefix. Nothing is appended.
    Answer(Receipt),
    /// Append `record` at `position`, in position order. Reply with the receipt that
    /// [`TransactPipeline::acknowledge`] releases once `position` is durable.
    Append { position: u64, record: Bytes },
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
    /// An ordinary decision; `after` is the index once it applies.
    Untimed { after: BranchIndex, receipt: StoredReceipt },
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

pub struct TransactPipeline {
    durable: TransactState,
    /// Index after the last decision; equals `durable.index` when nothing is in flight.
    speculative: BranchIndex,
    in_flight: VecDeque<InFlight>,
    /// Keys decided but not yet durable.
    deciding: BTreeMap<TxKey, u64>,
    /// Timed writes awaiting their terminal record, by original position, with the index
    /// once each settles.
    timed: BTreeMap<u64, (PreparedAppend, BranchIndex)>,
    next_position: u64,
    max_in_flight: usize,
}

impl TransactPipeline {
    /// `durable` is the folded state through the journal's committed end, and the next
    /// append goes at `next_position`. `max_in_flight` bounds the speculative suffix.
    pub fn new(durable: TransactState, next_position: u64, max_in_flight: usize) -> Result<Self> {
        if durable.pending.is_some() {
            return Err(Anomaly::fault("rtdb/transaction-pending",
                "Order the recovered timed write's refusal before opening the pipeline"));
        }
        if next_position <= durable.index.head().basis.position() {
            return Err(order_error("The pipeline must start after the durable prefix"));
        }
        Ok(Self {
            speculative: durable.index.clone(),
            durable,
            in_flight: VecDeque::new(),
            deciding: BTreeMap::new(),
            timed: BTreeMap::new(),
            next_position,
            max_in_flight: max_in_flight.max(1),
        })
    }

    /// The acknowledged state. Reads, `TxStatus` and checkpoints use only this.
    pub fn durable(&self) -> &TransactState { &self.durable }
    pub fn durable_mut(&mut self) -> &mut TransactState { &mut self.durable }

    pub fn into_durable(self) -> TransactState { self.durable }

    pub fn last_store_reading(&self) -> Option<Timestamp> { self.speculative.last_store_reading() }

    pub fn next_position(&self) -> u64 { self.next_position }

    pub fn in_flight(&self) -> usize { self.in_flight.len() }

    pub fn next_closure_scan_route(&self, after: Option<ClosureRoute>) -> Result<Option<ClosureRoute>> {
        address_close::scan::next_route(self.durable.index(), after)
    }

    /// Stage one private bounded closure inventory page and its exact marker
    /// tombstones at the acknowledged predecessor. The record's acknowledgement
    /// advances scan progress while the serving fence remains in place.
    pub fn decide_closure_scan(&mut self, route: ClosureRoute, writer: StoreWriterClaim, now: Timestamp)
        -> Result<Option<Decision>>
    {
        if !self.in_flight.is_empty() || !self.timed.is_empty() || self.durable.pending.is_some() {
            return Ok(None);
        }
        address_close::scan::require_writer(&self.speculative, writer)?;
        let Some(scan) = address_close::scan::PreparedScan::take(&self.speculative, route)? else { return Ok(None); };
        let position = self.next_position;
        let (tx, after) = scan.stage(&self.speculative, writer, position, now)?;
        let key = TxKey { namespace: tx.receipt_namespace, key: tx.receipt.key.clone() };
        if self.durable.receipts.get(&key.namespace).is_some_and(|receipts| receipts.contains_key(&key.key)) {
            return Err(invalid_record());
        }
        let record = TransactionRecord::Tx(tx.clone()).encode()?;
        let next = position.checked_add(1).ok_or_else(exhausted)?;
        let receipt = StoredReceipt { receipt: tx.receipt, fingerprint: tx.fingerprint, receipt_namespace: tx.receipt_namespace,
            installed: None, workload: None, workload_digest: None, timed_store: None };
        self.speculative = after.clone();
        self.next_position = next;
        self.deciding.insert(key.clone(), position);
        self.in_flight.push_back(InFlight { position, key, entry: Entry::Untimed { after, receipt } });
        Ok(Some(Decision::Append { position, record }))
    }

    /// Original positions of timed writes still waiting for their terminal record.
    pub fn awaiting_terminal(&self) -> impl Iterator<Item = u64> + '_ { self.timed.keys().copied() }

    pub fn is_deciding(&self, key: &[u8], namespace: Option<[u8; 32]>) -> bool {
        self.deciding.contains_key(&TxKey { namespace, key: key.to_vec() })
    }

    /// `TxStatus`: a key still in flight reports `rtdb/transaction-pending`.
    pub fn tx_status(&self, key: &[u8]) -> Result<Receipt> {
        if self.deciding.contains_key(&TxKey { namespace: None, key: key.to_vec() }) { return Err(pending_error()); }
        self.durable.tx_status(key)
    }

    pub fn tx_status_in_mode(&self, key: &[u8], mode: super::ReceiptMode, now: Timestamp) -> Result<Receipt> {
        mode.require_open(key, now.max(self.durable.index().head().system_time))?;
        if self.is_deciding(key, mode.namespace()) { return Err(pending_error()); }
        self.durable.tx_status_in_mode(key, mode, now)
    }

    /// `TxStatus` within an admitted scope's receipt namespace.
    pub fn tx_status_scoped(&self, key: &[u8], authority: ScopedTransact<'_>) -> Result<Receipt> {
        let identity = TxKey { namespace: Some(authority.receipt_namespace), key: key.to_vec() };
        if self.deciding.contains_key(&identity) { return Err(pending_error()); }
        self.durable.tx_status_scoped(key, authority)
    }

    /// Decide one request against the speculative index.
    pub fn decide(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
    ) -> Result<Decision> {
        self.decide_after(request, now, features, claims, None)
    }

    /// Decide one request in an admitted scope (see [`TransactState::resolve_scoped`]).
    pub fn decide_scoped(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: ScopedTransact<'_>,
    ) -> Result<Decision> {
        self.decide_after(request, now, features, claims, Some(authority))
    }

    pub fn decide_after(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>,
    ) -> Result<Decision> {
        self.decide_with_admission(request, now, features, claims, authority, None, None, None)
    }

    pub fn decide_workload(&mut self, request: &Transact, now: Timestamp, features: &[&str],
                           claims: &dyn ClaimVerifier, workload: &workload::Admission) -> Result<Decision> {
        self.decide_with_admission(request, now, features, claims, None, Some(workload), None, None)
    }

    pub fn decide_funded(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>, funding: FundingInput, record_limit: usize,
    ) -> Result<Decision> {
        self.decide_with_admission(request, now, features, claims, authority, None, Some((funding, record_limit)), None)
    }

    /// Preview two fresh Store writes from the acknowledged prefix without staging either of them.
    pub fn preview_timed_store_pair(
        &self, companion: &Transact, effect: &Transact, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, cutoff: TimedJournalCutoff,
    ) -> Result<(Decision, Decision)> {
        self.preview_timed_store_pair_with_derive_capacity(
            companion, effect, now, features, claims, cutoff, MAX_ORDERED_DERIVE_WORK,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn preview_timed_store_pair_with_derive_capacity(
        &self, companion: &Transact, effect: &Transact, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, cutoff: TimedJournalCutoff, derive_work_capacity: u64,
    ) -> Result<(Decision, Decision)> {
        self.require_store_pair_prefix()?;
        if companion.key == effect.key || companion.store_append().is_none_or(|append| append.writes.is_empty()) {
            return Err(timed_store_shape());
        }
        if self.durable.receipts.get(&None).is_some_and(|receipts| {
            receipts.contains_key(&companion.key) || receipts.contains_key(&effect.key)
        }) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/timed-append-ordered",
                "The timed Store attempt is already ordered. Recover its original evidence"));
        }
        let resolve = |request, index: &BranchIndex, position, timing| -> Result<(Decision, BranchIndex)> {
            let view = View {
                index,
                durable_index: index,
                receipts: &self.durable.receipts,
                appointment_addresses: &self.durable.appointment_addresses,
                pending: false,
            };
            let (resolution, after) = TransactState::resolve_in_with_derive_capacity(
                view, request, position, now, features, claims, None, None, None, timing, derive_work_capacity,
            )?;
            let (Resolution::Append(prepared), Some(after)) = (resolution, after) else {
                return Err(timed_store_refused());
            };
            let TransactionRecord::Tx(tx) = prepared.record() else {
                return Err(order_error("A Store append must prepare a resolved transaction"));
            };
            if tx.receipt.outcome != Outcome::Then || tx.effects.is_empty() {
                return Err(timed_store_refused());
            }
            Ok((Decision::Append { position, record: prepared.record().encode()? }, after))
        };
        let position = self.next_position;
        let (companion, after) = resolve(companion, self.durable.index(), position, None)?;
        let effect_position = position.checked_add(1).ok_or_else(exhausted)?;
        let (effect, _) = resolve(effect, &after, effect_position, Some(cutoff.into()))?;
        Ok((companion, effect))
    }

    /// Stage the timed effect after its companion is acknowledged.
    pub fn decide_timed_store(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        cutoff: TimedJournalCutoff,
    ) -> Result<Decision> {
        self.decide_timed_store_with_derive_capacity(
            request, now, features, claims, cutoff, MAX_ORDERED_DERIVE_WORK,
        )
    }

    fn decide_timed_store_with_derive_capacity(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        cutoff: TimedJournalCutoff, derive_work_capacity: u64,
    ) -> Result<Decision> {
        self.require_store_pair_prefix()?;
        let decision = self.decide_with_admission_and_derive_capacity(
            request, now, features, claims, None, None, None, Some(cutoff.into()), derive_work_capacity,
        )?;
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

    #[allow(clippy::too_many_arguments)]
    fn decide_with_admission(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>, workload: Option<&workload::Admission>,
        funding: Option<(FundingInput, usize)>,
        timed_store: Option<TimedStoreEvidence>,
    ) -> Result<Decision> {
        self.decide_with_admission_and_derive_capacity(
            request, now, features, claims, authority, workload, funding, timed_store, MAX_ORDERED_DERIVE_WORK,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn decide_with_admission_and_derive_capacity(
        &mut self, request: &Transact, now: Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
        authority: Option<ScopedTransact<'_>>, workload: Option<&workload::Admission>,
        funding: Option<(FundingInput, usize)>,
        timed_store: Option<TimedStoreEvidence>,
        derive_work_capacity: u64,
    ) -> Result<Decision> {
        let namespace = workload.map(|admission| admission.namespace).or(authority.map(|authority| authority.receipt_namespace))
            .or(funding.and_then(|(input, _)| input.managed_appointment_namespace()));
        let identity = TxKey { namespace: request.receipt_namespace(namespace), key: request.key.clone() };
        if request.bounded_retry() {
            ReceiptMode::Bounded.require_open(&request.key, now.max(self.durable.index().head().system_time))?;
        }
        if self.deciding.contains_key(&identity) { return Err(pending_error()); }
        if funding.is_some_and(|(input, _)| input.is_appointment()) && !self.in_flight.is_empty() {
            return Err(pending_error());
        }
        if timed_store.is_none() && funding.is_none() && workload.is_none() && request.validates_only() {
            // A validation answers at the durable prefix: never reveal an unacknowledged decision.
            let view = View {
                index: &self.durable.index,
                durable_index: &self.durable.index,
                receipts: &self.durable.receipts,
                appointment_addresses: &self.durable.appointment_addresses,
                pending: false,
            };
            let position = self.durable.index.head().basis.position();
            return match TransactState::resolve_in(view, request, position, now, features, claims, authority, workload, None, None)?.0 {
                Resolution::Answer(receipt) => Ok(Decision::Answer(receipt)),
                Resolution::Append(_) => Err(order_error("A validation cannot append")),
            };
        }
        if self.in_flight.len() >= self.max_in_flight {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/pipeline-full",
                "The writer has the maximum number of unacknowledged transactions"));
        }
        let position = self.next_position;
        let view = View {
            index: &self.speculative,
            durable_index: &self.durable.index,
            receipts: &self.durable.receipts,
            appointment_addresses: &self.durable.appointment_addresses,
            pending: false,
        };
        let (resolution, after) = TransactState::resolve_in_with_derive_capacity(
            view, request, position, now, features, claims, authority, workload,
            funding.map(|(input, _)| input), timed_store, derive_work_capacity,
        )?;
        let prepared = match resolution {
            Resolution::Answer(receipt) => return Ok(Decision::Answer(receipt)),
            Resolution::Append(prepared) => prepared,
        };
        let after = after.ok_or_else(|| order_error("An append carries its resulting index"))?;
        let bytes = prepared.record.encode()?;
        let TransactionRecord::Tx(tx) = &prepared.record else { return Err(order_error("A decision prepares a Tx record")) };
        if let Some((_, limit)) = funding {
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
        let entry = if funding.is_some() {
            Entry::Funded { record: prepared.record }
        } else if timed {
            // Kept to derive the terminal record; the in-flight copy is folded on acknowledgement.
            let entry = Entry::TimedTx { record: TransactionRecord::Tx(tx.clone()) };
            self.timed.insert(position, (prepared, after.clone()));
            entry
        } else {
            let TransactionRecord::Tx(tx) = prepared.record else { unreachable!("checked above") };
            Entry::Untimed { after: after.clone(), receipt: StoredReceipt {
                receipt: tx.receipt, fingerprint: tx.fingerprint, receipt_namespace: tx.receipt_namespace,
                installed: None, workload: tx.workload, workload_digest: tx.workload_digest, timed_store: tx.timed_store,
            } }
        };
        // A timed write's overlay assumes it settles at `position + 1`.
        self.speculative = after;
        self.next_position = next;
        self.deciding.insert(identity.clone(), position);
        self.in_flight.push_back(InFlight { position, key: identity, entry });
        Ok(Decision::Append { position, record: bytes })
    }

    /// Decide queued requests in order, as one group the driver may append in one journal
    /// request. Each result is independent; a full pipeline refuses the rest.
    ///
    /// The writer's `clock` is sampled for each request at its own ordering point.
    /// Ties at one microsecond are admitted and ordered by version.
    pub fn decide_batch(
        &mut self, requests: &[Transact], clock: &dyn Fn() -> Timestamp, features: &[&str], claims: &dyn ClaimVerifier,
    ) -> Vec<Result<Decision>> {
        requests.iter().map(|request| self.decide(request, clock(), features, claims)).collect()
    }

    /// For the timed write at `tx_position`, once its original record is durable under
    /// this writer and `clock_upper` bounds the writer's clock after that acknowledgement:
    /// its terminal record. See the module documentation for `Refuse`.
    pub fn terminal(&mut self, tx_position: u64, clock_upper: Timestamp) -> Result<Terminal> {
        let position = tx_position.checked_add(1).ok_or_else(exhausted)?;
        let (record, key, incarnation, system_time) = {
            let (prepared, _) = self.timed.get(&tx_position).ok_or_else(|| order_error("No timed write waits at that position"))?;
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
            (record, key, tx.receipt.basis.incarnation(), tx.receipt.system_time)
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
            let mut index = self.durable.index.clone();
            index.advance(BranchCut { basis: Basis::new(incarnation, position), system_time })?;
            self.speculative = index;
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

    /// The journal has made every position through `through` durable under this writer.
    /// Folds those decisions into the durable state and returns the receipts to release,
    /// in position order. A timed write's receipt is released with its terminal record.
    pub fn acknowledge(&mut self, through: u64) -> Result<Vec<Receipt>> {
        let mut released = Vec::new();
        while self.in_flight.front().is_some_and(|entry| entry.position <= through) {
            let InFlight { position, key, entry } = self.in_flight.pop_front().expect("checked front");
            match entry {
                Entry::Untimed { after, receipt } => {
                    if self.durable.pending.is_some() {
                        return Err(order_error("A timed write's terminal record must be durable before later records"));
                    }
                    // Adopt the decided index: identical to applying the record, without re-applying it.
                    self.durable.index = after;
                    let released_receipt = receipt.receipt.clone();
                    let previous = self.durable.store_receipt(receipt);
                    debug_assert!(previous.is_none());
                    self.deciding.remove(&key);
                    released.push(released_receipt);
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
        if self.in_flight.is_empty() && self.timed.is_empty() { self.speculative = self.durable.index.clone(); }
        Ok(released)
    }

    /// Reserves the next position for a record that is not a transaction (`Lease`,
    /// `Checkpoint`, `Pin`, …), keeping the driver's appends in position order.
    pub fn reserve(&mut self) -> Result<u64> {
        let position = self.next_position;
        self.next_position = position.checked_add(1).ok_or_else(exhausted)?;
        Ok(position)
    }

    /// The append failed or this writer's epoch is in doubt. Drops every unacknowledged
    /// decision and returns their keys: those callers get "outcome unknown" and recover
    /// with `TxStatus`. Then fold any records the journal committed beyond the acknowledged
    /// prefix with [`Self::recover`], and continue with [`Self::resume`].
    pub fn withdraw(&mut self) -> Vec<TxKey> {
        self.deciding.clear();
        self.in_flight.drain(..).map(|entry| entry.key).collect()
    }

    /// After [`Self::withdraw`]: folds one record the journal committed at `position` beyond
    /// the acknowledged prefix, in position order. A returned receipt is final and may be
    /// released to a caller that is asking `TxStatus`.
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
        Ok(receipt)
    }

    /// After [`Self::withdraw`] and any [`Self::recover`]: decide again from the durable
    /// prefix, appending from `next_position` (after the journal's committed end). A timed
    /// write whose original record is durable keeps its reserved terminal slot: decisions
    /// resume after it, assuming it settles, and [`Self::terminal`] fills the slot.
    pub fn resume(&mut self, next_position: u64) -> Result<()> {
        if !self.in_flight.is_empty() { return Err(order_error("Withdraw before resuming")); }
        if next_position <= self.durable.index.head().basis.position() {
            return Err(order_error("The pipeline must resume after the durable prefix"));
        }
        self.next_position = next_position;
        let pending = self.durable.pending.as_ref().map(|pending| {
            (pending.position, TxKey { namespace: pending.tx.receipt_namespace, key: pending.tx.receipt.key.clone() })
        });
        self.timed.retain(|at, _| pending.as_ref().is_some_and(|(position, _)| position == at));
        match pending {
            Some((position, key)) => {
                let (_, settled) = self.timed.get(&position).ok_or_else(|| {
                    Anomaly::fault("rtdb/transaction-pending",
                        "A recovered timed write without this writer's decision must be refused; reopen the pipeline")
                })?;
                self.speculative = settled.clone();
                self.next_position = self.next_position.max(position + 2);
                self.deciding.insert(key, position);
            }
            None => self.speculative = self.durable.index.clone(),
        }
        Ok(())
    }
}

fn order_error(message: &str) -> Anomaly { Anomaly::fault("rtdb/transaction-order", message) }

fn exhausted() -> Anomaly { order_error("The journal position space is exhausted") }

#[cfg(test)]
mod tests {
    use rtdb_types::rtdb_v1::ClaimSealer;

    use super::*;

    const INCARNATION: [u8; 16] = [9; 16];
    const FEATURES: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES, BOUNDED_RETRY];

    fn claims() -> ClaimSealer { ClaimSealer::new(INCARNATION, [4; 32]) }
    fn table() -> TableRef { TableRef::new("public", "items") }
    fn key(n: u8) -> Vec<u8> { vec![n; 16] }
    fn keys(keys: Vec<TxKey>) -> Vec<Vec<u8>> { keys.into_iter().map(|key| key.key).collect() }

    fn put(n: u8, id: i64, if_absent: bool) -> Transact {
        let row = Row { id: EntityId::Integer(id), valid: None, cells: StructFields::from([("v".into(), Cell::Value(Value::Utf8(format!("{n}"))))]), custody_group: None, protected_columns: Vec::new(), custody_payload: None };
        Transact {
            custody_request_digest: None,
            request_memory: None,
            key: key(n), require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::Put { branch: MAIN_BRANCH.into(), table: table(), rows: vec![row], if_absent }],
            otherwise: Vec::new(),
            requires: Vec::new(),
        }
    }

    fn timed(n: u8, id: i64, before: i64) -> Transact {
        let mut request = put(n, id, false);
        request.window.before = Some(Timestamp(before));
        request
    }

    fn pipeline() -> TransactPipeline { TransactPipeline::new(TransactState::new(INCARNATION), 1, 8).unwrap() }

    fn append(pipeline: &mut TransactPipeline, request: &Transact, now: i64) -> (u64, Bytes) {
        match pipeline.decide(request, Timestamp(now), FEATURES, &claims()).unwrap() {
            Decision::Append { position, record } => (position, record),
            Decision::Answer(_) => panic!("expected an append"),
        }
    }

    fn outcome(record: &Bytes) -> Outcome {
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(record).unwrap() else { panic!("expected a Tx") };
        tx.receipt.outcome
    }

    /// The durable state must equal a follower folding the same records in position order.
    fn assert_matches_follower(pipeline: &TransactPipeline, records: &[(u64, Bytes)]) {
        let mut follower = TransactState::new(INCARNATION);
        let mut records = records.to_vec();
        records.sort_by_key(|(position, _)| *position);
        for (position, record) in records {
            follower.apply(position, TransactionRecord::decode(&record).unwrap()).unwrap();
        }
        assert_eq!(pipeline.durable().encode_checkpoint().unwrap(), follower.encode_checkpoint().unwrap());
    }

    #[test]
    fn acknowledged_state_equals_sequential_apply() {
        let mut pipeline = pipeline();
        let mut records = Vec::new();
        for n in 1..=5u8 {
            records.push(append(&mut pipeline, &put(n, i64::from(n % 3), false), 10 + i64::from(n)));
        }
        assert_eq!(pipeline.in_flight(), 5);
        let first = pipeline.acknowledge(2).unwrap();
        let rest = pipeline.acknowledge(5).unwrap();
        let released = first.into_iter().chain(rest).map(|receipt| receipt.basis.position()).collect::<Vec<_>>();
        assert_eq!(released, vec![1, 2, 3, 4, 5]);
        assert_matches_follower(&pipeline, &records);
    }

    #[test]
    fn decisions_see_unacknowledged_earlier_decisions() {
        let mut pipeline = pipeline();
        append(&mut pipeline, &put(1, 7, true), 10);
        let (_, record) = append(&mut pipeline, &put(2, 7, true), 11);
        assert!(matches!(outcome(&record), Outcome::Refused { ref error } if error.code == "rtdb/already-present"));
    }

    #[test]
    fn bounded_retry_expires_and_is_omitted_from_the_checkpoint() {
        let mut pipeline = pipeline();
        let mut request = put(1, 7, false);
        request.key = [100i64.to_be_bytes().as_slice(), &[1; 16]].concat();
        request.require.push(BOUNDED_RETRY.into());
        let written = append(&mut pipeline, &request, 10);
        let mode = ReceiptMode::Bounded;
        let error = pipeline.decide(&request, Timestamp(100), FEATURES, &claims()).err().unwrap();
        assert_eq!(error.code, "rtdb/retry-expired");
        assert_eq!(pipeline.tx_status_in_mode(&request.key, mode, Timestamp(11)).unwrap_err().code,
            "rtdb/transaction-pending");
        let receipt = pipeline.acknowledge(written.0).unwrap().pop().unwrap();
        let original = Receipt { replayed: true, ..receipt };
        assert_eq!(pipeline.tx_status_in_mode(&request.key, mode, Timestamp(12)).unwrap(), original);
        assert_eq!(pipeline.tx_status(&request.key).unwrap_err().code, "rtdb/unknown-transaction");
        let Decision::Answer(replayed) = pipeline.decide(&request, Timestamp(13), FEATURES, &claims()).unwrap()
        else { panic!("expected the original receipt"); };
        assert_eq!(replayed, original);

        assert_eq!(pipeline.tx_status_in_mode(&request.key, mode, Timestamp(100)).unwrap_err().code, "rtdb/retry-expired");
        let advanced = append(&mut pipeline, &put(2, 8, false), 101);
        pipeline.acknowledge(advanced.0).unwrap();
        assert_matches_follower(&pipeline, &[written, advanced.clone()]);
        let checkpoint = pipeline.durable().encode_authenticated_portable_checkpoint().unwrap();
        let recovered = TransactState::decode_binary_checkpoint(&checkpoint, pipeline.durable().index().head()).unwrap();
        assert!(recovered.checkpoint_receipt(mode.namespace(), &request.key).unwrap().is_none());
        let error = recovered.resolve(&request, advanced.0 + 1, Timestamp(14), FEATURES, &claims()).err().unwrap();
        assert_eq!(error.code, "rtdb/retry-expired");
    }

    #[test]
    fn bounded_retry_replays_after_the_observed_clock_moves_back() {
        let mut writer = pipeline();
        let mut request = put(1, 7, false);
        let deadline = 30 * 60 * 1_000_000 + 10i64;
        request.key = [deadline.to_be_bytes().as_slice(), &[1; 16]].concat();
        request.require.push(BOUNDED_RETRY.into());
        let stored = append(&mut writer, &request, 10);
        let receipt = writer.acknowledge(stored.0).unwrap().pop().unwrap();

        let Decision::Answer(replayed) = writer.decide(&request, Timestamp(9), FEATURES, &claims()).unwrap()
        else { panic!("expected the durable receipt"); };
        assert_eq!(replayed, Receipt { replayed: true, ..receipt });
    }

    #[test]
    fn bounded_retry_remains_open_when_only_speculative_time_reaches_the_deadline() {
        let mut writer = pipeline();
        let durable = append(&mut writer, &put(1, 7, false), 10);
        writer.acknowledge(durable.0).unwrap();
        let speculative = append(&mut writer, &put(2, 8, false), 9);
        let mut request = put(3, 9, false);
        request.key = [12i64.to_be_bytes().as_slice(), &[1; 16]].concat();
        request.require.push(BOUNDED_RETRY.into());

        let error = writer.decide(&request, Timestamp(9), FEATURES, &claims()).err().unwrap();
        assert_eq!(error.code, "rtdb/retry-clock-uncertain");
        let mut successor = TransactPipeline::new(writer.into_durable(), speculative.0, 4).unwrap();
        assert!(matches!(successor.decide(&request, Timestamp(9), FEATURES, &claims()).unwrap(),
            Decision::Append { position, .. } if position == speculative.0));
    }

    #[test]
    fn requires_refusal_uses_the_speculative_prefix_and_replays() {
        let mut pipeline = pipeline();
        let original = append(&mut pipeline, &put(1, 7, false), 10);
        pipeline.acknowledge(original.0).unwrap();
        let replacement = append(&mut pipeline, &put(2, 7, false), 11);

        let mut stale = put(3, 8, false);
        stale.requires.push(Guard::Version {
            branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(7), valid_at: None,
            expect: Version::Written(Basis::new(INCARNATION, original.0)),
        });
        stale.guards.push(Guard::Unchanged(Claim::from_bytes(vec![0])));
        stale.otherwise = put(4, 9, false).ops;
        let refusal = append(&mut pipeline, &stale, 12);
        assert_eq!(pipeline.tx_status(&stale.key).unwrap_err().code, "rtdb/transaction-pending");

        let receipt = pipeline.acknowledge(refusal.0).unwrap().pop().unwrap();
        assert_eq!(receipt.outcome, Outcome::Refused {
            error: Anomaly::new(AnomalyCategory::Conflict, REQUIREMENT_FAILED, "Requirement 0 failed"),
        });
        let view = pipeline.durable().index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(20)).unwrap();
        assert_eq!(view.ids(&table()).into_iter().collect::<Vec<_>>(), [&EntityId::Integer(7)]);
        let replayed = Receipt { replayed: true, ..receipt };
        assert_eq!(pipeline.tx_status(&stale.key).unwrap(), replayed);
        let Decision::Answer(retry) = pipeline.decide(&stale, Timestamp(20), FEATURES, &claims()).unwrap()
            else { panic!("expected replay"); };
        assert_eq!(retry, replayed);
        stale.requires.clear();
        assert_eq!(pipeline.decide(&stale, Timestamp(20), FEATURES, &claims()).err().unwrap().code, "rtdb/idempotency-key");
        assert_matches_follower(&pipeline, &[original, replacement, refusal]);
    }

    #[test]
    fn requires_refusal_survives_a_missed_timed_cutoff() {
        let mut pipeline = pipeline();
        let mut request = timed(1, 1, 100);
        request.requires.push(Guard::Version {
            branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(2), valid_at: None,
            expect: Version::Present,
        });
        request.otherwise = put(2, 3, false).ops;
        let original = append(&mut pipeline, &request, 10);
        assert!(pipeline.acknowledge(original.0).unwrap().is_empty());
        let terminal = pipeline.terminal(original.0, Timestamp(100)).unwrap();
        assert!(matches!(TransactionRecord::decode(&terminal.record).unwrap(), TransactionRecord::Refuse { .. }));
        let receipt = pipeline.acknowledge(terminal.position).unwrap().pop().unwrap();
        assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == REQUIREMENT_FAILED));
        assert_eq!(pipeline.tx_status(&request.key).unwrap(), Receipt { replayed: true, ..receipt });
        assert_matches_follower(&pipeline, &[original, (terminal.position, terminal.record)]);
    }

    #[test]
    fn withdrawal_releases_nothing_and_allows_redeciding() {
        let mut pipeline = pipeline();
        let first = append(&mut pipeline, &put(1, 1, false), 10);
        append(&mut pipeline, &put(2, 2, false), 11);
        assert_eq!(pipeline.acknowledge(1).unwrap().len(), 1);
        assert_eq!(pipeline.tx_status(&key(2)).unwrap_err().code, "rtdb/transaction-pending");
        assert_eq!(keys(pipeline.withdraw()), vec![key(2)]);
        pipeline.resume(2).unwrap();
        let error = pipeline.tx_status(&key(2)).unwrap_err();
        assert_eq!(error.code, "rtdb/unknown-transaction");
        assert_eq!(
            error.message.as_deref(),
            Some("No transaction outcome is recorded for this key in the selected history"),
        );
        let durable = pipeline.durable().index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(20)).unwrap();
        assert!(durable.row(&table(), &EntityId::Integer(2), Timestamp(20)).is_none());
        let again = append(&mut pipeline, &put(2, 2, false), 12);
        assert_eq!(again.0, 2);
        assert_eq!(pipeline.acknowledge(2).unwrap()[0].basis.position(), 2);
        assert_matches_follower(&pipeline, &[first, again]);
    }

    #[test]
    fn keys_in_flight_wait_and_acknowledged_keys_replay() {
        let mut pipeline = pipeline();
        append(&mut pipeline, &put(1, 1, false), 10);
        assert_eq!(pipeline.decide(&put(1, 1, false), Timestamp(11), FEATURES, &claims()).err().unwrap().code, "rtdb/transaction-pending");
        pipeline.acknowledge(1).unwrap();
        let Decision::Answer(receipt) = pipeline.decide(&put(1, 1, false), Timestamp(12), FEATURES, &claims()).unwrap() else { panic!() };
        assert!(receipt.replayed);
    }

    #[test]
    fn validation_reads_only_the_durable_prefix() {
        let mut pipeline = pipeline();
        append(&mut pipeline, &put(1, 1, false), 10);
        let mut validate = put(2, 1, false);
        validate.ops.clear();
        validate.guards = vec![Guard::Version { branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(1), valid_at: None, expect: Version::Absent }];
        let Decision::Answer(receipt) = pipeline.decide(&validate, Timestamp(11), FEATURES, &claims()).unwrap() else { panic!() };
        assert_eq!(receipt.outcome, Outcome::Then, "the unacknowledged put is not visible to a validation");
    }

    #[test]
    fn later_decisions_proceed_past_a_settling_timed_write() {
        let mut pipeline = pipeline();
        let original = append(&mut pipeline, &timed(1, 1, 100), 10);
        assert_eq!(original.0, 1);
        // The overlay assumes the timed write settles: an if_absent put on its row conflicts.
        let later = append(&mut pipeline, &put(2, 1, true), 11);
        assert_eq!(later.0, 3, "position 2 is reserved for the terminal record");
        assert!(matches!(outcome(&later.1), Outcome::Refused { .. }));
        assert!(pipeline.terminal(1, Timestamp(50)).is_err(), "the original record must be durable first");
        assert!(pipeline.acknowledge(1).unwrap().is_empty());
        let terminal = pipeline.terminal(1, Timestamp(50)).unwrap();
        assert_eq!(terminal.position, 2);
        assert!(terminal.redecide.is_empty());
        assert!(matches!(TransactionRecord::decode(&terminal.record).unwrap(), TransactionRecord::Settle { tx_lsn: 1 }));
        let released = pipeline.acknowledge(3).unwrap().into_iter().map(|receipt| receipt.basis.position()).collect::<Vec<_>>();
        assert_eq!(released, vec![2, 3]);
        assert_matches_follower(&pipeline, &[original, (terminal.position, terminal.record), later]);
    }

    #[test]
    fn a_refused_timed_write_hands_later_decisions_back() {
        let mut pipeline = pipeline();
        let original = append(&mut pipeline, &timed(1, 1, 20), 10);
        append(&mut pipeline, &put(2, 1, true), 11);
        pipeline.acknowledge(1).unwrap();
        let terminal = pipeline.terminal(1, Timestamp(25)).unwrap();
        assert!(matches!(TransactionRecord::decode(&terminal.record).unwrap(), TransactionRecord::Refuse { tx_lsn: 1 }));
        assert_eq!(keys(terminal.redecide), vec![key(2)]);
        assert_eq!(pipeline.acknowledge(2).unwrap()[0].basis.position(), 2);
        // Decided again without the refused write's row, the put now applies.
        let again = append(&mut pipeline, &put(2, 1, true), 30);
        assert_eq!(again.0, 3);
        assert_eq!(outcome(&again.1), Outcome::Then);
        pipeline.acknowledge(3).unwrap();
        assert_matches_follower(&pipeline, &[original, (terminal.position, terminal.record), again]);
    }

    #[test]
    fn withdrawal_after_a_durable_timed_write_keeps_its_terminal_slot() {
        let mut pipeline = pipeline();
        let original = append(&mut pipeline, &timed(1, 1, 100), 10);
        pipeline.acknowledge(1).unwrap();
        append(&mut pipeline, &put(2, 2, false), 11);
        // The journal's committed end is 1: the driver resumes at 2, the reserved slot.
        assert_eq!(keys(pipeline.withdraw()), vec![key(2)]);
        pipeline.resume(2).unwrap();
        // Decisions resume after the slot and still assume the timed write settles.
        let again = append(&mut pipeline, &put(2, 1, true), 12);
        assert_eq!(again.0, 3, "the terminal slot is never reused");
        assert!(matches!(outcome(&again.1), Outcome::Refused { .. }));
        let terminal = pipeline.terminal(1, Timestamp(50)).unwrap();
        assert_eq!(terminal.position, 2);
        pipeline.acknowledge(3).unwrap();
        assert_matches_follower(&pipeline, &[original, (terminal.position, terminal.record), again]);
    }

    #[test]
    fn records_committed_before_a_withdrawal_are_recovered_with_their_receipts() {
        let mut pipeline = pipeline();
        let first = append(&mut pipeline, &put(1, 1, false), 10);
        let second = append(&mut pipeline, &put(2, 2, false), 11);
        append(&mut pipeline, &put(3, 3, false), 12);
        // The reply for 1 and 2 was lost, but the journal committed both; 3 is unknown.
        assert_eq!(keys(pipeline.withdraw()), vec![key(1), key(2), key(3)]);
        assert!(pipeline.resume(1).is_ok(), "resuming before recovery is allowed");
        assert!(pipeline.withdraw().is_empty());
        assert_eq!(pipeline.recover(first.0, &first.1).unwrap().unwrap().key, key(1));
        assert_eq!(pipeline.recover(second.0, &second.1).unwrap().unwrap().key, key(2));
        assert!(pipeline.resume(2).is_err(), "resume after the committed end");
        pipeline.resume(3).unwrap();
        assert!(pipeline.tx_status(&key(2)).is_ok());
        let again = append(&mut pipeline, &put(3, 3, false), 14);
        assert_eq!(again.0, 3);
        pipeline.acknowledge(3).unwrap();
        assert_matches_follower(&pipeline, &[first, second, again]);
    }

    #[test]
    fn backpressure_bounds_the_unacknowledged_suffix() {
        let mut pipeline = TransactPipeline::new(TransactState::new(INCARNATION), 1, 2).unwrap();
        append(&mut pipeline, &put(1, 1, false), 10);
        append(&mut pipeline, &put(2, 2, false), 11);
        assert_eq!(pipeline.decide(&put(3, 3, false), Timestamp(12), FEATURES, &claims()).err().unwrap().code, "rtdb/pipeline-full");
        pipeline.acknowledge(1).unwrap();
        append(&mut pipeline, &put(3, 3, false), 13);
    }

    #[test]
    fn records_carry_the_admission_witness() {
        let mut pipeline = pipeline();
        let request = put(1, 1, false);
        let (_, record) = append(&mut pipeline, &request, 42);
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!() };
        let (identity, submitted_at, commitment) = tx.admission();
        assert_eq!(identity, request.key.as_slice());
        assert_eq!(submitted_at, Timestamp(42));
        assert_eq!(commitment, request.logical_sha256().unwrap());
        assert_eq!(tx.canonical_request(), Some(&request.canonical_request().unwrap()));
    }

    #[test]
    fn canonical_admission_survives_recovery_without_changing_retry_identity() {
        let mut pipeline = pipeline();
        let request = put(1, 1, false);
        let (position, record) = append(&mut pipeline, &request, 42);
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!() };
        assert_eq!(tx.admission(), (request.key.as_slice(), Timestamp(42), request.logical_sha256().unwrap()));
        pipeline.withdraw();
        pipeline.recover(position, &record).unwrap();
        pipeline.resume(position + 1).unwrap();
        let Decision::Answer(receipt) = pipeline.decide(&request, Timestamp(43), FEATURES, &claims()).unwrap() else {
            panic!("a retry should recover the admitted decision");
        };
        assert_eq!(receipt.basis.position(), position);
        assert!(receipt.replayed);
    }

    fn store(n: u8, writes: Vec<rtdb_index::branches::store::StoreWrite>) -> Transact {
        Transact {
            custody_request_digest: None,
            request_memory: None,
            key: key(n), require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::Store(StoreAppend { alternative: None, writes, bounds: Vec::new(), derives: Vec::new(), window: Window::default() })],
            otherwise: Vec::new(),
            requires: Vec::new(),
        }
    }

    fn timed_store_test_requests() -> (Transact, Transact) {
        let write = |n| StoreWrite {
            key: vec![0, 1, b'p', n], value: Some(vec![n]), key_stamp: None, value_stamp: None,
        };
        let companion = store(1, vec![write(1)]);
        let mut effect = store(2, vec![write(2)]);
        let Op::Store(append) = &mut effect.ops[0] else { unreachable!() };
        append.window = Window { not_before: Some(Timestamp(90)), before: Some(Timestamp(120)) };
        (companion, effect)
    }

    #[test]
    fn timed_store_admission_uses_the_raw_reading_after_a_future_sql_head() {
        let mut state = TransactState::new(INCARNATION);
        let mut index = state.index().clone();
        index.advance_classic(BranchCut { basis: Basis::new(INCARNATION, 1), system_time: Timestamp(1_000) }).unwrap();
        state.replace_applied_index(index).unwrap();
        let pipeline = TransactPipeline::new(state, 2, 8).unwrap();
        let (companion, effect) = timed_store_test_requests();
        let cutoff = TimedJournalCutoff::new(Timestamp(115), [7; 32]).unwrap();
        let (_, Decision::Append { position: 3, record }) =
            pipeline.preview_timed_store_pair(&companion, &effect, Timestamp(100), FEATURES, &claims(), cutoff).unwrap()
        else { panic!("expected the timed Store effect"); };
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap()
        else { panic!("expected a Store transaction"); };
        assert_eq!(tx.receipt.system_time, Timestamp(1_002));
        assert_eq!(tx.receipt.store_reading, Some(Timestamp(100)));
    }

    #[test]
    fn timed_store_pair_previews_exact_bytes_and_retains_authenticated_checkpoint_boundary() {
        let mut pipeline = pipeline();
        let (companion, effect) = timed_store_test_requests();
        let cutoff = TimedJournalCutoff::new(Timestamp(115), [7; 32]).unwrap();
        let (Decision::Append { position: 1, record: companion_bytes }, Decision::Append { position: 2, record: effect_bytes }) =
            pipeline.preview_timed_store_pair(&companion, &effect, Timestamp(100), FEATURES, &claims(), cutoff).unwrap()
        else { panic!("expected the two fresh Store appends"); };
        assert_eq!(pipeline.next_position(), 1);
        assert_eq!(pipeline.in_flight(), 0);
        assert!(pipeline.durable().tx_status(&companion.key).is_err());

        assert!(!TransactionRecord::is_timed_store_record(&companion_bytes));
        assert!(TransactionRecord::is_timed_store_record(&effect_bytes));
        assert_eq!(TransactionRecord::timed_journal_cutoff(&companion_bytes).unwrap(), None);
        assert_eq!(TransactionRecord::timed_journal_cutoff(&effect_bytes).unwrap(), Some(cutoff));
        let framed = TransactionRecord::decode(&effect_bytes).unwrap();
        assert_eq!(framed.encode().unwrap(), effect_bytes);
        let mut erased = effect_bytes.to_vec();
        erased[0] = RECORD_VERSION;
        assert!(TransactionRecord::decode(&erased).is_err());
        let mut missing = companion_bytes.to_vec();
        missing[0] = TIMED_STORE_RECORD_VERSION;
        assert!(TransactionRecord::timed_journal_cutoff(&missing).is_err());

        let TransactionRecord::Tx(tx) = framed else { panic!("expected a resolved Store effect") };
        let mut timing = tx.timed_store.unwrap();
        timing.certificate_sha256 = [8; 32];
        let changed = encoding::encode_versioned(TIMED_STORE_RECORD_VERSION, &(TransactionRecord::Tx(tx), timing)).unwrap();
        assert!(TransactionRecord::timed_journal_cutoff(&changed).is_err());

        assert_eq!(append(&mut pipeline, &companion, 100), (1, companion_bytes.clone()));
        pipeline.acknowledge(1).unwrap();
        let Decision::Append { position: 2, record } =
            pipeline.decide_timed_store(&effect, Timestamp(100), FEATURES, &claims(), cutoff).unwrap()
        else { panic!("expected the timed Store effect"); };
        assert_eq!(record, effect_bytes);
        assert_eq!(pipeline.acknowledge(2).unwrap()[0].basis.position(), 2);
        assert_matches_follower(&pipeline, &[(1, companion_bytes), (2, effect_bytes)]);
        let stored = pipeline.durable();
        let checkpoint = stored.encode_authenticated_portable_checkpoint().unwrap();
        let restored = TransactState::decode_binary_checkpoint(&checkpoint, stored.index().head()).unwrap();
        assert!(restored.require_authenticated_portable_checkpoint().is_ok());

        assert!(matches!(
            pipeline.decide(&effect, Timestamp(140), FEATURES, &claims()),
            Err(error) if error.code == "rtdb/idempotency-key"
        ));
        assert!(pipeline.decide_timed_store(&effect, Timestamp(140), FEATURES, &claims(), cutoff).is_err());
        assert_eq!(pipeline.next_position(), 3);
    }

    #[test]
    fn timed_store_pair_refuses_non_effects_and_companion_conflicts_without_staging() {
        let pipeline = pipeline();
        let (companion, effect) = timed_store_test_requests();
        let cutoff = TimedJournalCutoff::new(Timestamp(115), [7; 32]).unwrap();
        let preview = |companion, effect, now, cutoff| {
            pipeline.preview_timed_store_pair(companion, effect, Timestamp(now), FEATURES, &claims(), cutoff)
        };
        let mut checks_companion = effect.clone();
        checks_companion.guards.push(Guard::Unwritten {
            range: KeyRange { start: vec![0, 1, b'p', 1], end: Some(vec![0, 1, b'p', 2]) },
            since: Basis::new(INCARNATION, 0),
        });
        assert!(preview(&companion, &checks_companion, 100, cutoff).is_err());
        let empty_companion = store(1, Vec::new());
        let empty_effect = store(2, Vec::new());
        assert!(preview(&empty_companion, &effect, 100, cutoff).is_err());
        assert!(preview(&companion, &empty_effect, 100, cutoff).is_err());
        assert!(preview(&companion, &effect, 114, cutoff).is_err());
        let too_late = TimedJournalCutoff::new(Timestamp(121), [7; 32]).unwrap();
        assert!(preview(&companion, &effect, 100, too_late).is_err());
        assert_eq!(pipeline.next_position(), 1);
        assert_eq!(pipeline.in_flight(), 0);
    }

    /// Each request of a group samples the clock at its own ordering point, so every
    /// store commit of the group commits at its own time, and a write-free store append
    /// is appended as a receipt rather than answered.
    #[test]
    fn a_group_of_store_appends_commits_each_at_its_own_sample() {
        use std::cell::Cell as Tick;
        use rtdb_index::branches::store::StoreWrite;
        let mut pipeline = pipeline();
        let write = |n: u8| StoreWrite { key: vec![0, 1, b'p', n], value: Some(vec![n]), key_stamp: None, value_stamp: None };
        let requests = [store(1, vec![write(1)]), store(2, vec![write(2)]), store(3, Vec::new()), store(4, vec![write(4)])];
        let now = Tick::new(100);
        let clock = || { let at = now.get(); now.set(at + 1); Timestamp(at) };
        let decisions = pipeline.decide_batch(&requests, &clock, FEATURES, &claims());
        let positions = decisions.into_iter().map(|decision| match decision.unwrap() {
            Decision::Append { position, .. } => position,
            Decision::Answer(_) => panic!("every store append is appended"),
        }).collect::<Vec<_>>();
        assert_eq!(positions, vec![1, 2, 3, 4]);
        let released = pipeline.acknowledge(4).unwrap();
        let times = released.iter().map(|receipt| receipt.system_time).collect::<Vec<_>>();
        assert_eq!(times, vec![Timestamp(100), Timestamp(101), Timestamp(102), Timestamp(103)]);
        assert!(released.iter().all(|receipt| receipt.outcome == Outcome::Then));

        // Two commits sampled at the same microsecond get distinct times, as XTDB's do: the second one tick later.
        let mut shared = TransactPipeline::new(TransactState::new(INCARNATION), 1, 8).unwrap();
        let decisions = shared.decide_batch(&requests[..2], &|| Timestamp(100), FEATURES, &claims());
        assert!(matches!(decisions[0], Ok(Decision::Append { position: 1, .. })));
        assert!(matches!(decisions[1], Ok(Decision::Append { position: 2, .. })));
        let smoothed = shared.acknowledge(2).unwrap();
        assert_eq!(smoothed.iter().map(|r| r.system_time).collect::<Vec<_>>(), vec![Timestamp(100), Timestamp(101)]);
        // A sample behind the last commit follows it by one tick rather than faulting.
        assert!(matches!(shared.decide(&requests[2], Timestamp(99), FEATURES, &claims()), Ok(Decision::Append { position: 3, .. })));
        let behind = shared.acknowledge(3).unwrap();
        assert_eq!(behind.iter().map(|r| r.system_time).collect::<Vec<_>>(), vec![Timestamp(102)]);
    }

    #[test]
    fn canonical_admission_sorts_named_cells_and_required_features() {
        let mut request = put(1, 1, false);
        request.require = vec![TRANSACT_REQUIRES.into(), LINEARIZABLE.into(), LINEARIZABLE.into()];
        let Op::Put { rows, .. } = &mut request.ops[0] else { panic!("expected a Put"); };
        rows[0].cells.insert("first".into(), Cell::Value(Value::I64(17)));

        let mut equivalent = request.clone();
        equivalent.require = vec![LINEARIZABLE.into(), TRANSACT_REQUIRES.into()];
        let Op::Put { rows, .. } = &mut equivalent.ops[0] else { panic!("expected a Put"); };
        rows[0].cells.sort_keys();

        let (_, first) = append(&mut pipeline(), &request, 42);
        let (_, second) = append(&mut pipeline(), &equivalent, 42);
        assert_eq!(first, second);
        let mut follower = TransactState::new(INCARNATION);
        follower.apply(1, TransactionRecord::decode(&first).unwrap()).unwrap();
        let checkpoint = follower.encode_checkpoint().unwrap();
        let follower = TransactState::decode_checkpoint(&checkpoint, follower.index().head()).unwrap();
        let receipt = follower.tx_status(&request.key).unwrap();
        assert!(matches!(follower.resolve(&equivalent, 2, Timestamp(99), FEATURES, &claims()).unwrap(),
            Resolution::Answer(replay) if replay == receipt));
    }

    #[test]
    fn canonical_admission_checks_the_request_key_and_refuses_json_era_records() {
        let request = put(1, 1, false);
        let (_, record) = append(&mut pipeline(), &request, 42);
        let TransactionRecord::Tx(mut tx) = TransactionRecord::decode(&record).unwrap() else { panic!("expected a Tx") };
        let mut other = request.clone();
        other.key = key(2);
        tx.request = Some(other.canonical_request().unwrap());
        let mismatched = TransactionRecord::decode(&TransactionRecord::Tx(tx.clone()).encode().unwrap()).unwrap_err();
        assert_eq!(mismatched.code, "rtdb/invalid-resolved-transaction");

        tx.request = Some(request.canonical_request().unwrap());
        let json = serde_json::to_vec(&(2u8, TransactionRecord::Tx(tx.clone()))).unwrap();
        assert_eq!(TransactionRecord::decode(&json).unwrap_err().code, "rtdb/transaction-version");

        tx.request = None;
        let mut unrequested = vec![record[0]];
        unrequested.extend(crate::transact::encoding::encode(&TransactionRecord::Tx(tx)).unwrap());
        let record = TransactionRecord::decode(&unrequested).unwrap();
        assert!(record.encode().is_err());
        let mut follower = TransactState::new(INCARNATION);
        follower.apply(1, record).unwrap();
        assert!(matches!(follower.resolve(&request, 2, Timestamp(99), FEATURES, &claims()).unwrap(),
            Resolution::Answer(receipt) if receipt.replayed));
    }

    #[test]
    fn timed_store_stages_enforce_ordered_derivation_work_bound() {
        use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
        use ::store::persistence::derive_work::declared_derives;
        use rtdb_index::branches::store::StoreWrite;

        let place = |family: u8, inner: &[u8]| {
            let world: Vec<u8> = [0u8; 16].iter().flat_map(|_| [0u8, 0xff]).chain([0u8, 1]).collect();
            [vec![0u8, 1, b'p', family], world, inner.to_vec()].concat()
        };
        let make_derive = |row: &[u8], idx: &[u8]| {
            let manifest_prefix = place(16, row);
            Derive {
                levels: vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }],
                manifest_prefix,
                mode: DeriveMode::Replace {
                    interval: DeriveInterval::from_stamp(i64::MAX),
                    entries: vec![DeriveEntry {
                        kind: EntryKind::Marker,
                        identity: place(17, idx),
                        key_stamp: None,
                        key_instants: Vec::new(),
                        value_instants: Vec::new(),
                        enter_value: vec![1; 32],
                        leave_value: Vec::new(),
                    }],
                },
            }
        };
        let timed_req = |k: u8, write_suffix: &[u8], derive: Option<Derive>| Transact {
            key: key(k),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops: vec![Op::Store(StoreAppend {
                writes: vec![StoreWrite { key: place(16, write_suffix), value: Some(vec![k]), key_stamp: None, value_stamp: None }],
                bounds: Vec::new(),
                derives: derive.into_iter().map(|d| d.encode()).collect(),
                window: Window { not_before: Some(Timestamp(90)), before: Some(Timestamp(120)) },
                alternative: None,
            })],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: None,
        };
        let cutoff = TimedJournalCutoff::new(Timestamp(115), [7; 32]).unwrap();
        let d_comp = make_derive(b"comp\x04", b"idx/comp");
        let d_eff = make_derive(b"eff\x04", b"idx/eff");
        let companion = timed_req(1, b"w/comp", Some(d_comp.clone()));
        let plain_companion = timed_req(2, b"w/comp2", None);
        let effect = timed_req(3, b"w/eff", Some(d_eff.clone()));

        let mut pipeline = pipeline();
        // Exhausting on companion in preview_timed_store_pair returns definitive bound error.
        let err = pipeline.preview_timed_store_pair_with_derive_capacity(
            &companion, &effect, Timestamp(100), FEATURES, &claims(), cutoff, declared_derives([&d_comp]) - 1,
        ).err().expect("companion over budget");
        assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
        assert_eq!(pipeline.next_position(), 1);
        assert_eq!(pipeline.in_flight(), 0);

        // Exhausting on effect in preview_timed_store_pair returns definitive bound error.
        let err = pipeline.preview_timed_store_pair_with_derive_capacity(
            &plain_companion, &effect, Timestamp(100), FEATURES, &claims(), cutoff, declared_derives([&d_eff]) - 1,
        ).err().expect("effect over budget");
        assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
        assert_eq!(pipeline.next_position(), 1);
        assert_eq!(pipeline.in_flight(), 0);

        // Exhausting on decide_timed_store returns definitive bound error and leaves pipeline clean.
        let err = pipeline.decide_timed_store_with_derive_capacity(
            &effect, Timestamp(100), FEATURES, &claims(), cutoff, declared_derives([&d_eff]) - 1,
        ).err().expect("decide_timed_store over budget");
        assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
        assert_eq!(pipeline.next_position(), 1);
        assert_eq!(pipeline.in_flight(), 0);
        assert!(pipeline.tx_status(&effect.key).is_err());
    }
}
