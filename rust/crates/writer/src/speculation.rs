//! The writer actor's speculative head (`RECONCILED.md` §3.4).
//!
//! Execution never waits for durability; only replies do. The writer decides each request against
//! a speculative head: the durable head with every staged write decided but not yet acknowledged
//! on top. When the log acknowledges a position, every decision through it becomes durable and
//! its receipt is released. If an append fails or the writer's seat is in doubt, the
//! unacknowledged suffix is withdrawn and its callers learn that the outcome is unknown.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use bytes::Bytes;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{
    live::StagedWrite,
    meta::{FoldMeta, FoldMetaEffect, FoldMetaView},
    persisted::{ReadKey, ReadSet},
};
use rtdb_keys::claims::ClaimVerifier;
use rtdb_reclaim::erase::settlement::Erasure;
use rtdb_tx::{
    decide::{DecisionContext, Dispatched, dispatch_request, read_keys as dispatch_read_keys},
    request::{PublicationDecision, Request},
    transact::{
        Decision, Frame, FundedDecisionInput, GrantedTime, HeadState, Lookup, PreparedAppend,
        Receipt, Resolved, ResolvedTransact, ScopedTransact, Terminal, Transact, TransactState,
        TransactionRecord, TxKey, read_keys_for_write, resolve_funded, resolve_workload, workload,
    },
};
use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut, Version},
    error::{Anomaly, AnomalyCategory, Result},
    timestamp::Timestamp,
};

/// The outcome of dispatching any closed [`Request`] through [`SpeculativeHead::decide_kernel`].
#[derive(Debug)]
pub(crate) enum SpeculationDecision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the durable head.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and receipts nothing.
    NotYet { retry_after: std::time::Duration },
    /// Append `record` at `position`, in position order.
    Append { position: u64, record: Bytes },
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
            Decision::Append { position, record } => Self::Append { position, record },
            Decision::NeedReads(keys) => Self::NeedReads(keys),
        }
    }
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

/// The writer actor's transient speculative head over the durable [`TransactState`].
pub(crate) struct SpeculativeHead {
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
    /// The bytes a decision's staged write may hold, set by [`Self::within_room`] for one decision
    /// and unbounded otherwise.
    staging_room: u64,
    /// The erases of the database's lineage chain, which every head a decision reads applies.
    erasures: Arc<LineageErasures>,
}

impl SpeculativeHead {
    /// `durable` is the folded state through the log's committed end. `max_in_flight` bounds
    /// the speculative suffix.
    pub(crate) fn new(durable: TransactState, max_in_flight: usize) -> Result<Self> {
        if durable.pending_tx().is_some() {
            return Err(Anomaly::fault(
                "rtdb/transaction-pending",
                "Order the recovered timed write's refusal before opening the writer",
            ));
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
            erasures: LineageErasures::none(),
        })
    }

    /// Reads every later decision under `erasures`, the lineage chain's erases as its database last read them.
    pub(crate) fn set_lineage_erasures(&mut self, erasures: Arc<LineageErasures>) {
        self.erasures = erasures;
    }

    /// The acknowledged state. Reads and `TxStatus` use only this.
    pub(crate) fn durable(&self) -> &TransactState { &self.durable }
    pub(crate) fn durable_mut(&mut self) -> &mut TransactState { &mut self.durable }

    /// The metadata the next decision resolves over: the last staged decision's while writes are in flight,
    /// or the durable head's while nothing is staged.
    pub(crate) fn meta(&self) -> &FoldMeta {
        if self.staged.is_empty() { &self.durable.head().meta } else { &self.meta }
    }

    /// Folds a control record's effect into the durable head and into the metadata every staged decision publishes.
    pub(crate) fn fold_control(&mut self, effect: FoldMetaEffect) -> Result<()> {
        self.durable.fold_control(effect.clone())?;
        self.update_staged_meta(|meta| meta.apply(effect.clone()).map(Arc::new))
    }

    /// Folds the metadata effect of home's global record at `version` on a shard other than home, stamped at home's cut,
    /// `version` and `time` (SHARD-v1 V6, [`rtdb_tx::transact::TransactState::fold_global`]).
    pub(crate) fn fold_global(&mut self, effect: FoldMetaEffect, version: u64, time: Timestamp, commit_ts: Timestamp) -> Result<()> {
        self.durable.fold_global(effect.clone(), version, time, commit_ts)?;
        self.update_staged_meta(|meta| {
            let mut next = meta.apply_global(effect.clone(), version, time)?;
            if let FoldMetaEffect::RevokeCustodyGroup { group } = &effect {
                next.census_fold_mut().advance_moment_time(commit_ts);
                next.census_fold_mut().revoke_custody_group(*group)?;
            }
            Ok(Arc::new(next))
        })
    }

    pub(crate) fn compact_writer_history(&mut self, oldest: u64) -> Result<()> {
        if oldest == 0 { return Ok(()); }
        let compact = |meta: &Arc<FoldMeta>| meta.compact_writer_history(oldest).map(Arc::new);
        let head = self.durable.head().clone();
        self.durable.rebase(HeadState { meta: compact(&head.meta)?, ..head })?;
        self.update_staged_meta(compact)
    }

    fn update_staged_meta(&mut self, update: impl Fn(&Arc<FoldMeta>) -> Result<Arc<FoldMeta>>) -> Result<()> {
        self.meta = update(&self.meta)?;
        for in_flight in &mut self.in_flight {
            if let Entry::Untimed { meta, .. } = &mut in_flight.entry {
                *meta = update(meta)?;
            }
        }
        for timed in self.timed.values_mut() {
            timed.prepared.update_meta(&update)?;
        }
        Ok(())
    }

    /// The highest position decided or held for a terminal record.
    pub(crate) fn decided_through(&self) -> u64 {
        self.in_flight
            .iter()
            .map(|entry| entry.position)
            .chain(self.timed.keys().map(|position| position.saturating_add(1)))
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
    pub(crate) fn within_room<T>(&mut self, room: u64, decide: impl FnOnce(&mut Self) -> T) -> T {
        self.staging_room = room;
        let decided = decide(self);
        self.staging_room = u64::MAX;
        decided
    }

    /// The bytes the newest decision's staged write holds.
    pub(crate) fn newest_staged_bytes(&self) -> u64 {
        self.staged.back().map_or(0, |(_, write)| write.retained_batch_bytes())
    }

    /// The head a decision of `request` reads at.
    pub(crate) fn read_head(&self, request: &Transact) -> Result<HeadState> {
        if request.validates_only() { self.durable_read() } else { self.speculative() }
    }

    /// The first-round keys of `request`.
    pub(crate) fn read_keys(&self, request: &Transact, authority: Option<ScopedTransact<'_>>) -> BTreeSet<ReadKey> {
        read_keys_for_write(&self.meta, &self.durable.head().snapshot, request, authority)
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

    fn push_staged(&mut self, position: u64, write: Arc<StagedWrite>, meta: Arc<FoldMeta>, cut: Cut) {
        self.staged.push_back((position, write));
        self.meta = meta;
        self.cut = cut;
    }

    /// Original positions of timed writes still waiting for their terminal record.
    pub(crate) fn awaiting_terminal(&self) -> impl Iterator<Item = u64> + '_ {
        self.timed.keys().copied()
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

    /// Any pending erase position in the durable state or the speculative in-flight suffix.
    pub(crate) fn pending_erasure(&self) -> Option<Basis> {
        if let Some(basis) = self.durable.pending_erasure() {
            return Some(basis);
        }
        self.in_flight.iter().find_map(|entry| match &entry.entry {
            Entry::Untimed { tx, .. } if tx.receipt().erasure == Some(Erasure::Pending) => Some(tx.receipt().basis),
            _ => None,
        })
    }

    /// The head and first-round read keys for any closed [`Request`].
    pub(crate) fn read_keys_for(
        &self,
        request: &Request,
        authority: Option<ScopedTransact<'_>>,
    ) -> Result<(HeadState, BTreeSet<ReadKey>)> {
        let head = match request {
            Request::Write(write) => self.read_head(write)?,
            Request::Source(_) | Request::Erasure(_) => self.speculative()?,
            Request::Publication(_) => self.durable_read()?,
        };
        let keys = dispatch_read_keys(&head, request, authority)?;
        Ok((head, keys))
    }

    /// Dispatches any closed [`Request`] through the single exhaustive `rtdb_tx::decide::dispatch_request`
    /// and stages transaction decisions on the speculative head.
    pub(crate) fn decide_kernel(
        &mut self,
        request: &Request,
        reads: &ReadSet,
        mut context: DecisionContext<'_>,
    ) -> Result<SpeculationDecision> {
        context.pending_erasure = self.pending_erasure();
        context.write.adapter_receipt_retention = self.durable.adapter_receipt_retention();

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
        let scoped = matches!(request, Request::Write(_)) && context.write.authority.is_some();
        let head = self.speculative()?;
        let (prepared, write) = match dispatch_request(&head, self.durable.memory(), reads, request, context)? {
            Dispatched::Answered(receipt) => return Ok(SpeculationDecision::Answer(receipt)),
            Dispatched::NotYet { retry_after } => return Ok(SpeculationDecision::NotYet { retry_after }),
            Dispatched::NeedReads(keys) => return Ok(SpeculationDecision::NeedReads(keys)),
            Dispatched::Decided(prepared, write) => (prepared, write),
            Dispatched::Publication(_) => return Err(order_error("Transaction dispatch produced a publication")),
        };
        self.stage_decided(frame, identity, prepared, write, None, scoped, false).map(SpeculationDecision::from)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decide_workload(
        &mut self,
        frame: Frame,
        request: &Transact,
        reads: &ReadSet,
        now: Timestamp,
        features: &[&str],
        claims: &dyn ClaimVerifier,
        workload: &workload::Admission,
    ) -> Result<Decision> {
        let identity = TxKey {
            namespace: request.receipt_namespace(Some(workload.namespace)),
            key: request.key.clone(),
        };
        if self.deciding.contains_key(&identity) {
            return Err(pending_error());
        }
        self.require_append_room()?;
        self.require_after_decided(frame.position.0)?;
        let head = self.speculative()?;
        let resolved = resolve_workload(
            &head,
            self.durable.memory(),
            self.durable.adapter_receipt_retention(),
            reads,
            frame,
            request,
            now,
            features,
            claims,
            workload,
        )?;
        self.stage_resolved(frame, identity, resolved, None, false, false)
    }

    pub(crate) fn decide_funded(
        &mut self,
        input: FundedDecisionInput<'_>,
        reads: &ReadSet,
        claims: &dyn ClaimVerifier,
    ) -> Result<Decision> {
        let namespace = input
            .authority
            .map(|authority| authority.receipt_namespace)
            .or_else(|| input.funding.managed_appointment_namespace());
        let identity = TxKey {
            namespace: input.request.receipt_namespace(namespace),
            key: input.request.key.clone(),
        };
        if self.deciding.contains_key(&identity) {
            return Err(pending_error());
        }
        if input.funding.is_appointment() && !self.in_flight.is_empty() {
            return Err(pending_error());
        }
        self.require_append_room()?;
        self.require_after_decided(input.frame.position.0)?;
        let frame = input.frame;
        let record_limit = input.record_limit;
        let scoped = input.authority.is_some();
        let head = self.speculative()?;
        let resolved = resolve_funded(
            &head,
            self.durable.memory(),
            self.durable.adapter_receipt_retention(),
            reads,
            input,
            claims,
        )?;
        self.stage_resolved(frame, identity, resolved, Some(record_limit), scoped, true)
    }

    fn require_append_room(&self) -> Result<()> {
        if self.in_flight.len() >= self.max_in_flight {
            return Err(Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/pipeline-full",
                "The writer has the maximum number of unacknowledged transactions",
            ));
        }
        Ok(())
    }

    fn stage_resolved(
        &mut self,
        frame: Frame,
        identity: TxKey,
        resolved: Resolved,
        record_limit: Option<usize>,
        scoped: bool,
        funded: bool,
    ) -> Result<Decision> {
        let (prepared, write) = match resolved {
            Resolved::Answered(receipt) => return Ok(Decision::Answer(receipt)),
            Resolved::NotYet { retry_after } => return Ok(Decision::NotYet { retry_after }),
            Resolved::NeedReads(keys) => return Ok(Decision::NeedReads(keys)),
            Resolved::Decided(prepared, write) => (prepared, write),
        };
        self.stage_decided(frame, identity, prepared, write, record_limit, scoped, funded)
    }

    /// Stages a decided append (`PreparedAppend` + `StagedWrite`) onto the speculative head.
    /// Non-terminal outcomes such as `NotYet` cannot reach this function by type.
    fn stage_decided(
        &mut self,
        frame: Frame,
        identity: TxKey,
        prepared: PreparedAppend,
        write: Arc<StagedWrite>,
        record_limit: Option<usize>,
        scoped: bool,
        funded: bool,
    ) -> Result<Decision> {
        let position = frame.position.0;
        if write.retained_batch_bytes() > self.staging_room {
            return Err(rtdb_fold_persisted::table_catalog::pressure::WritePressure::UnpublishedBytes.into_anomaly());
        }
        let bytes = prepared.record().encode()?;
        let TransactionRecord::Tx(tx) = prepared.record() else {
            return Err(order_error("A decision prepares a Tx record"));
        };
        if let Some(limit) = record_limit {
            let charge = if scoped {
                tx.canonical_request().ok_or_else(invalid_record)?.as_bytes().len().saturating_mul(4).saturating_add(4096)
            } else {
                bytes.len()
            };
            if charge > limit {
                return Err(Anomaly::incorrect(
                    "rtdb/decision-clock-record-size",
                    "The funded transaction exceeds the log record limit",
                )
                .with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded));
            }
        }
        let timed = tx.needs_terminal();
        if frame.terminal != timed.then(|| position.checked_add(1)).flatten().map(Version) {
            return Err(order_error(
                "A timed write reserves its terminal position directly after its own, and no other decision does",
            ));
        }
        let cut = prepared.cut();
        let meta = Arc::clone(prepared.meta());
        let entry = if funded && !timed {
            Entry::Funded { record: prepared.into_record() }
        } else if timed {
            let entry = Entry::TimedTx { record: TransactionRecord::Tx(tx.clone()) };
            self.timed.insert(position, Timed { prepared, write: Arc::clone(&write) });
            entry
        } else {
            let TransactionRecord::Tx(tx) = prepared.into_record() else { unreachable!("checked above") };
            Entry::Untimed { tx, write: Arc::clone(&write), meta: Arc::clone(&meta), cut }
        };
        self.push_staged(cut.basis.position(), write, meta, cut);
        self.deciding.insert(identity.clone(), position);
        self.in_flight.push_back(InFlight { position, key: identity, entry });
        Ok(Decision::Append { position, record: bytes })
    }

    /// For the timed write at `tx_position`, once its original record is durable under this writer.
    pub(crate) fn terminal(&mut self, tx_position: u64, clock_upper: Timestamp) -> Result<Terminal> {
        let position = tx_position.checked_add(1).ok_or_else(exhausted)?;
        let (record, key, original) = {
            let Timed { prepared, .. } = self.timed.get(&tx_position)
                .ok_or_else(|| order_error("No timed write waits at that position"))?;
            if self.in_flight.iter().any(|entry| entry.position == tx_position + 1) {
                return Err(order_error("The timed write's terminal record is already in flight"));
            }
            if self.durable.pending_tx().is_none_or(|(pending_pos, _)| pending_pos != tx_position) {
                return Err(order_error("Acknowledge the timed write before its terminal record"));
            }
            let record = prepared
                .after_original_ack(clock_upper, position)
                .ok_or_else(|| order_error("Only a timed write has a terminal record"))?;
            let TransactionRecord::Tx(tx) = prepared.record() else { unreachable!("checked by after_original_ack") };
            (record, tx.tx_key(), tx.clone())
        };
        let refused = matches!(record, TransactionRecord::Refuse { .. });
        let mut redecide = Vec::new();
        let settled = if refused {
            let kept = self.in_flight.iter().take_while(|entry| entry.position < position).count();
            for dropped in self.in_flight.drain(kept..) {
                self.deciding.remove(&dropped.key);
                redecide.push(dropped.key);
            }
            self.timed.retain(|at, _| *at <= tx_position);
            let (cut, write, meta) = self.durable.stage_refused_terminal(&original, position)?;
            self.staged.clear();
            self.push_staged(position, write, meta, cut);
            Vec::new()
        } else {
            original.into_effects()
        };
        let bytes = record.encode()?;
        self.in_flight.insert(
            self.in_flight.iter().take_while(|entry| entry.position < position).count(),
            InFlight { position, key, entry: Entry::Terminal { record } },
        );
        Ok(Terminal { position, record: bytes, redecide, settled })
    }

    /// Folds every acknowledged decision through `through` into the durable state and returns
    /// their receipts in position order.
    pub(crate) fn acknowledge(&mut self, through: u64) -> Result<Vec<Receipt>> {
        let mut released = Vec::new();
        while self.in_flight.front().is_some_and(|entry| entry.position <= through) {
            let InFlight { position, key, entry } = self.in_flight.pop_front().expect("checked front");
            match entry {
                Entry::Untimed { tx, write, meta, cut } => {
                    if self.durable.pending_tx().is_some() {
                        return Err(order_error("A timed write's terminal record must be durable before later records"));
                    }
                    released.push(self.durable.adopt_staged(&tx, write, meta, cut)?);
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

    /// Drops every unacknowledged decision and returns their keys.
    pub(crate) fn withdraw(&mut self) -> Vec<TxKey> {
        self.deciding.clear();
        self.staged.clear();
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        self.in_flight.drain(..).map(|entry| entry.key).collect()
    }

    /// After [`Self::withdraw`]: folds one record committed beyond the acknowledged prefix.
    pub(crate) fn recover_decoded(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        if !self.in_flight.is_empty() {
            return Err(order_error("Withdraw before recovering committed records"));
        }
        let terminal_of = match &record {
            TransactionRecord::Settle { tx } | TransactionRecord::Refuse { tx } => Some(*tx),
            TransactionRecord::Tx(_) => None,
        };
        let receipt = self.durable.apply(position, record)?;
        if let Some(original) = terminal_of {
            self.timed.remove(&original);
        }
        self.meta = Arc::clone(&self.durable.head().meta);
        self.cut = self.durable.cut();
        Ok(receipt)
    }

    /// After [`Self::withdraw`] and any [`Self::recover_decoded`]: resumes deciding from the durable prefix.
    pub(crate) fn resume(&mut self) -> Result<()> {
        if !self.in_flight.is_empty() {
            return Err(order_error("Withdraw before resuming"));
        }
        let pending = self.durable.pending_tx().map(|(position, tx)| (position, tx.tx_key()));
        self.timed.retain(|at, _| pending.as_ref().is_some_and(|(position, _)| position == at));
        self.staged.clear();
        match pending {
            Some((position, key)) => {
                let Timed { prepared, write } = self.timed.get(&position).ok_or_else(|| {
                    Anomaly::fault(
                        "rtdb/transaction-pending",
                        "A recovered timed write without this writer's decision must be refused; reopen the writer",
                    )
                })?;
                let (write, meta, cut) = (Arc::clone(write), Arc::clone(prepared.meta()), prepared.cut());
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

fn order_error(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/transaction-order", message)
}

fn exhausted() -> Anomaly {
    order_error("The log position space is exhausted")
}

fn invalid_record() -> Anomaly {
    Anomaly::fault("rtdb/invalid-resolved-transaction", "The record cannot be applied at the committed position")
}

fn pending_error() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Busy,
        "rtdb/transaction-pending",
        "The timed transaction is waiting for a terminal record",
    )
}

#[cfg(test)]
mod tests {
    use rtdb_budget::{kernel::DatabaseId, memory::MemoryBudget};
    use rtdb_fold_persisted::pages::PageCache;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_tx::{
        decide::WriteContext,
        request::{ErasureRequest, PublicationRequest, SourceStep},
        transact::{Declaration, Op, Window},
        transaction_api::TIMED_TRANSACT,
    };
    use rtdb_unit_store::ObjectStore;
    use rtdb_value::id::{EntityId, TableRef};

    use super::*;

    fn speculative(store: &Arc<dyn ObjectStore>) -> SpeculativeHead {
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([1; 16]),
            store,
            PageCache::new(MemoryBudget::new(1 << 20)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_testkit::keys::lineage_keys(),
        );
        SpeculativeHead::new(TransactState::new(head, MemoryBudget::new(1 << 24)), 8).unwrap()
    }

    fn delete(key: &[u8]) -> Transact {
        Transact {
            key: key.to_vec(),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            ops: vec![Op::Delete {
                table: TableRef::new("public", "docs"),
                ids: vec![EntityId::Binary(b"a".to_vec())],
                valid: None,
            }],
            otherwise: Vec::new(),
            requires: Vec::new(),
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
        }
    }

    struct NoClaims;
    impl ClaimVerifier for NoClaims {
        fn verify(&self, _: &rtdb_keys::claims::Claim) -> Result<rtdb_keys::claims::ClaimEvidence> {
            Err(Anomaly::incorrect("rtdb/claim", "No claims in this test"))
        }
    }

    async fn decide_at(
        head_state: &mut SpeculativeHead,
        store: &Arc<dyn ObjectStore>,
        frame: Frame,
        request: &Transact,
    ) -> Result<Decision> {
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(store),
            1 << 20,
            &rtdb_testkit::TestHostClock,
        ));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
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
                SpeculationDecision::Append { position, record } => return Ok(Decision::Append { position, record }),
                SpeculationDecision::Publication(_) => unreachable!("write never produces publication"),
            }
        }
    }

    #[tokio::test]
    async fn a_decision_appends_at_the_position_its_caller_reserved() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut head = speculative(&store);
        let first = decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        assert!(matches!(first, Decision::Append { position: 5, .. }));
        let second = decide_at(&mut head, &store, Frame::at(Version(9)), &delete(&[2; 16])).await.unwrap();
        assert!(matches!(second, Decision::Append { position: 9, .. }));
        assert_eq!(head.decided_through(), 9);
    }

    #[tokio::test]
    async fn a_reserved_position_at_or_below_a_decided_one_is_refused() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut head = speculative(&store);
        decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[1; 16])).await.unwrap();
        assert_eq!(
            decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&[2; 16])).await.unwrap_err().code,
            "rtdb/transaction-order"
        );
        assert_eq!(
            decide_at(&mut head, &store, Frame::at(Version(4)), &delete(&[3; 16])).await.unwrap_err().code,
            "rtdb/transaction-order"
        );
    }

    #[tokio::test]
    async fn receipt_row_is_readable_after_the_first_ordered_write() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut head = speculative(&store);
        let key = [1; 16];
        let decision = decide_at(&mut head, &store, Frame::at(Version(5)), &delete(&key)).await?;
        assert!(matches!(decision, Decision::Append { position: 5, .. }));
        let committed = head.acknowledge(5)?.remove(0);
        let durable_head = head.durable().head();
        let keys = BTreeSet::from([TransactState::receipt_read_key(&key, None)]);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let prefetched = rtdb_fold_persisted::persisted::prefetch(durable_head, &storage, &keys, durable_head.cut(), &mut admission).await?;

        let Lookup::Found(found) = head.tx_status(&prefetched, &key, None)? else {
            panic!("the receipt was already prefetched");
        };
        assert_eq!(found, Receipt { replayed: true, ..committed });
        Ok(())
    }

    #[tokio::test]
    async fn refused_terminal_stages_at_original_commit_ts_not_system_time() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut head_state = speculative(&store);
        let mut timed = delete(&[1; 16]);
        timed.window.before = Some(Timestamp(1_500));

        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&store),
            1 << 20,
            &rtdb_testkit::TestHostClock,
        ));
        let budget = MemoryBudget::new(1 << 20);
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let kernel = Request::Write(Box::new(timed));
        let (head, keys) = head_state.read_keys_for(&kernel, None).unwrap();
        let mut reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let frame = Frame::timed(Version(1)).unwrap().granted(Ok(Timestamp(1_000))).with_commit_ts(Timestamp(5_000));
        let context = DecisionContext::for_write(frame, Timestamp(1_000), WriteContext::new(&[TIMED_TRANSACT], &NoClaims, None));
        loop {
            match head_state.decide_kernel(&kernel, &reads, context).unwrap() {
                SpeculationDecision::NeedReads(more) => {
                    reads.merge(rtdb_fold_persisted::persisted::prefetch(&head, &storage, &more, reads.cut(), &mut admission).await.unwrap()).unwrap();
                }
                SpeculationDecision::Append { position: 1, .. } => break,
                other => panic!("expected timed append at position 1, got {other:?}"),
            }
        }
        head_state.acknowledge(1).unwrap();
        assert_eq!(head_state.durable().head().meta.census_fold().moment_time(), Timestamp::MIN);

        let terminal = head_state.terminal(1, Timestamp(2_000)).unwrap();
        assert_eq!(terminal.position, 2);
        assert_eq!(head_state.meta().census_fold().moment_time(), Timestamp(5_000));

        head_state.acknowledge(2).unwrap();
        assert_eq!(head_state.durable().head().meta.census_fold().moment_time(), Timestamp(5_000));
        assert_eq!(head_state.meta().census_fold().moment_time(), Timestamp(5_000));
    }

    #[tokio::test]
    async fn decide_kernel_stages_source_erasure_and_evaluates_publication() {
        use logkeeper_contract::Lsn;
        use rtdb_budget::kernel::{ObjectName, Publication};
        use rtdb_fold_core::erasure::LedgerMark;
        use rtdb_format::{PublishRecord, source::{CredentialRef, SourceBinding}};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let mut head_state = speculative(&store);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&store),
            1 << 20,
            &rtdb_testkit::TestHostClock,
        ));
        let budget = MemoryBudget::new(1 << 20);

        let binding = SourceBinding {
            owner: [1; 16],
            kind: "kafka".into(),
            settings: vec![1, 2],
            credential: CredentialRef::new("source-cred").unwrap(),
            rewound: false,
            bound_at: 1,
            snapshot_until: None,
        };
        let source_req = Request::Source(SourceStep::Bind {
            retry_key: vec![1; 16],
            binding,
            cursor: None,
        });
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let (head, keys) = head_state.read_keys_for(&source_req, None).unwrap();
        let reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let source_ctx = DecisionContext::for_kernel(Frame::at(Version(1)), Timestamp(1_000), Timestamp::MIN, &NoClaims);
        assert!(matches!(
            head_state.decide_kernel(&source_req, &reads, source_ctx).unwrap(),
            SpeculationDecision::Append { position: 1, .. }
        ));
        head_state.acknowledge(1).unwrap();

        let declare = Transact {
            ops: vec![Op::Declare { table: TableRef::new("public", "docs"), change: Declaration::Erasable }],
            ..delete(&[2; 16])
        };
        assert!(matches!(
            decide_at(&mut head_state, &store, Frame::at(Version(2)), &declare).await.unwrap(),
            Decision::Append { position: 2, .. }
        ));
        head_state.acknowledge(2).unwrap();

        let erase_req = Request::Erasure(ErasureRequest::scope(vec![3; 16], TableRef::new("public", "docs"), None, true));
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(&budget).unwrap();
        let (head, keys) = head_state.read_keys_for(&erase_req, None).unwrap();
        let reads = rtdb_fold_persisted::persisted::prefetch(&head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        let erase_ctx = DecisionContext::for_kernel(Frame::at(Version(3)), Timestamp(2_000), Timestamp::MIN, &NoClaims);
        assert!(matches!(
            head_state.decide_kernel(&erase_req, &reads, erase_ctx).unwrap(),
            SpeculationDecision::Append { position: 3, .. }
        ));
        head_state.acknowledge(3).unwrap();

        let input = ObjectName { database_id: DatabaseId([3; 32]), seq: 0 };
        let record = PublishRecord::new(
            &Publication {
                table_oid: 1,
                base: Lsn(3),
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
        let pub_ctx = DecisionContext::for_kernel(Frame::at(Version(4)), Timestamp::MIN, Timestamp::MIN, &NoClaims);
        let pub_decision = head_state
            .decide_kernel(&pub_req, &ReadSet::empty(head_state.durable().cut()), pub_ctx)
            .unwrap();
        assert!(matches!(
            pub_decision,
            SpeculationDecision::Publication(decision) if decision != PublicationDecision::Applied
        ));
    }
}
