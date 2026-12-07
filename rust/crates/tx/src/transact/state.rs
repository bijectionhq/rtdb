//! `TransactState`: decisions over a [`HeadState`] and a prefetched [`ReadSet`]
//! (`dev/doc/bounded-writer-cutover.md` §2.7).

use crate::transaction_api::LATE_DURABILITY;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::pages::{CatalogEvent, OwedNotice, Revocation, Taint};
use rtdb_fold_persisted::store::StoreView;
use rtdb_fold_persisted::live::StagedWrite;

use super::db_writer::{
    Cut, Effect, FoldMeta, FoldMetaEffect, HeadState, NEED_READS, ReceiptRow, Reads, Staged,
    Version, head_cut, point, stage, store_point, visible, whole_table,
};
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
use super::*;

/// The outcome of one resolve round.
pub enum Resolved {
    /// Reply now: a replayed receipt, or a validation answered at the head. Nothing is written.
    Answered(Receipt),
    /// Append the record; `StagedWrite` is what it adds to the live index once it publishes.
    Decided(PreparedAppend, Arc<StagedWrite>),
    /// The decision reads keys the read set lacks: prefetch them into the same admission and resolve again.
    NeedReads(BTreeSet<ReadKey>),
}

pub struct PreparedAppend {
    pub(super) position: u64,
    pub(super) record: TransactionRecord,
    /// The metadata once the record publishes.
    pub(super) meta: Arc<FoldMeta>,
    pub(super) cut: Cut,
}

impl PreparedAppend {
    pub fn position(&self) -> u64 { self.position }
    pub fn record(&self) -> &TransactionRecord { &self.record }
    pub fn into_record(self) -> TransactionRecord { self.record }
    /// The cut the record publishes at: its own position, or its terminal slot for a timed write.
    pub fn cut(&self) -> Cut { self.cut }

    /// Call only after the original append durably acknowledges under this writer.
    pub fn after_original_ack(&self, clock_upper: Timestamp, terminal_position: u64) -> Option<TransactionRecord> {
        let TransactionRecord::Tx(tx) = &self.record else { return None; };
        let before = tx.before?;
        let original = self.position;
        if clock_upper < before && tx.receipt.system_time < before
            && terminal_position == tx.receipt.basis.position()
        {
            Some(TransactionRecord::Settle { tx: original })
        } else {
            Some(TransactionRecord::Refuse { tx: original })
        }
    }
}

#[derive(Clone)]
pub(super) struct Pending {
    pub(super) position: u64,
    pub(super) tx: ResolvedTransact,
}

/// The one erase receipt waiting for durable key retirement.
#[derive(Clone)]
pub(super) struct PendingErasure {
    pub(super) key: TxKey,
    pub(super) receipt: StoredReceipt,
}

/// What [`TransactState::apply_staged`] hands the writer: the reply, and the rows to absorb.
pub struct Applied {
    pub receipt: Option<Receipt>,
    pub effects: Vec<Effect>,
    pub staged: Option<Arc<StagedWrite>>,
}

/// State folded from a single stream. A caller resolves at its fresh committed prefix.
#[derive(Clone)]
pub struct TransactState {
    head: HeadState,
    memory: Arc<MemoryBudget>,
    pub(super) pending: Option<Pending>,
    pub(super) pending_erasure: Option<PendingErasure>,
    /// The notice the latest erase folded here owes, which its writer writes before it rotates.
    owed_notice: Option<OwedNotice>,
    /// How long an adapter receipt answers a retry, before the readable history window caps it.
    adapter_receipt_retention: std::time::Duration,
}

#[derive(Clone, Copy)]
pub(crate) enum Settlement {
    Ready,
    AwaitingTerminal,
}

impl Settlement {
    pub(crate) fn require_ready(self) -> Result<()> {
        match self {
            Self::Ready => Ok(()),
            Self::AwaitingTerminal => Err(pending_error()),
        }
    }
}

/// A decision's view of the state it decides at: the (speculative) head and the reads fetched for it.
pub(crate) struct View<'a> {
    pub(crate) head: &'a HeadState,
    pub(crate) cut: Cut,
    pub(crate) reads: &'a Reads<'a>,
    pub(crate) settlement: Settlement,
}

impl View<'_> {
    pub(crate) fn meta(&self) -> &FoldMeta { &self.head.meta }

    pub(crate) fn receipt(&self, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<StoredReceipt>> {
        self.receipt_at(Place::Home, namespace, key)
    }

    /// The stored receipt under `(namespace, key)` at `anchor`.
    pub(crate) fn receipt_at(&self, anchor: Place, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<StoredReceipt>> {
        self.reads.receipt_at(anchor, namespace, key)?.map(|bytes| StoredReceipt::decode(&bytes)).transpose()
    }

    /// The cut of an applied basis of this database id, from `rtdb$batches`.
    pub(crate) fn exact(&self, basis: Basis) -> Result<Cut> {
        exact(self.reads, self.cut, basis)
    }

    /// The ordered store at the decision's cut.
    pub(crate) fn store(&self) -> StoreView<'_> { self.reads.store(self.meta(), self.cut) }

    /// The ordered store at an older applied basis. The head's read set serves it: a store row
    /// records its written basis, so the view drops what was written after `basis`.
    pub(crate) fn store_at(&self, basis: Basis) -> Result<StoreView<'_>> {
        Ok(self.reads.store(self.meta(), self.exact(basis)?))
    }
}

pub(crate) fn exact(reads: &Reads<'_>, head: Cut, basis: Basis) -> Result<Cut> {
    if basis.database_id() != head.basis.database_id() || basis.position() > head.basis.position() {
        return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-basis", "The basis is not an applied cut of this history"));
    }
    if basis == head.basis { return Ok(head); }
    let position = basis.position();
    let system_time = match reads.batch_time(position)? {
        Some(recorded) => recorded,
        None if position == 0 => Timestamp::MIN,
        None => {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb/unknown-basis",
                "No retained batch time establishes the requested cut",
            ));
        }
    };
    Ok(Cut { basis, system_time })
}

/// Reads of rows by the rules every guard and constraint uses: before a decision, at [`View`];
/// during one, at [`Candidate`] with its own writes on top.
pub(crate) trait Rows {
    fn meta(&self) -> &FoldMeta;
    fn reads(&self) -> &Reads<'_>;
    fn head(&self) -> Cut;
    /// Every version of one entity, newest first, in the table's current generation.
    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>>;
    /// Every entity of a table, for whole-table predicates.
    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>>;
    /// Entities in `range` visible at `at`, counted beyond `range.n` only as far as needed.
    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64>;

    fn row(&self, table: &TableRef, id: &EntityId, at: Timestamp) -> Result<Option<Version>> {
        Ok(visible(&self.history(table, id)?, at).cloned())
    }

    fn count_at_most(&self, range: &CountRange, default_at: Timestamp) -> Result<bool> {
        let index = self.meta().table(&range.table).and_then(|table| table.indexes.get(&range.index)).cloned()
            .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-index", "Count guard names an unknown index"))?;
        range.check(&index)?;
        let at = range.valid_at.unwrap_or(default_at);
        Ok(self.count(range, &index, at)? <= range.n)
    }
}

/// Drops the versions a table drop superseded: they predate the table's current generation.
pub(crate) fn current_generation(meta: &FoldMeta, table: &TableRef, history: Vec<Version>) -> Vec<Version> {
    let generation = meta.table(table).map_or(0, |definition| definition.generation);
    if generation == 0 { return history; }
    history.into_iter()
        .filter(|version| version.cells.is_none() || version.written().is_some_and(|basis| basis.position() >= generation))
        .collect()
}

impl Rows for View<'_> {
    fn meta(&self) -> &FoldMeta { &self.head.meta }
    fn reads(&self) -> &Reads<'_> { self.reads }
    fn head(&self) -> Cut { self.cut }

    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> {
        Ok(current_generation(self.meta(), table, self.reads.history(table, id)?))
    }

    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        Ok(self.reads.table(table)?.into_iter()
            .map(|(id, history)| (id, current_generation(self.meta(), table, history))).collect())
    }

    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64> {
        self.reads.count(db_writer::count_key(range, index, at))
    }
}

impl TransactState {
    pub fn new(head: HeadState, memory: Arc<MemoryBudget>) -> Self {
        Self {
            head, memory, pending: None, pending_erasure: None, owed_notice: None,
            adapter_receipt_retention: super::ADAPTER_RECEIPT_RETENTION,
        }
    }

    /// This state, keeping adapter receipts for `retention` instead of [`super::ADAPTER_RECEIPT_RETENTION`].
    pub fn with_adapter_receipt_retention(mut self, retention: std::time::Duration) -> Self {
        self.adapter_receipt_retention = retention;
        self
    }

    pub fn adapter_receipt_retention(&self) -> std::time::Duration { self.adapter_receipt_retention }

    pub fn head(&self) -> &HeadState { &self.head }

    pub(super) fn settlement(&self) -> Settlement {
        match self.pending {
            Some(_) => Settlement::AwaitingTerminal,
            None => Settlement::Ready,
        }
    }

    /// Raises the store history floor in the head's fold metadata, as a `StorePurgeReclaim` record does; the cut is unchanged.
    pub fn reclaim_store_history(&mut self, keep_from: u64) -> Result<()> {
        self.fold_control(FoldMetaEffect::ReclaimStoreHistory { keep_from })
    }

    /// Folds the effect of a control record, which no transaction carries, into the head's metadata; the cut is unchanged.
    pub fn fold_control(&mut self, effect: FoldMetaEffect) -> Result<()> {
        let meta = self.head.meta.apply(effect)?;
        self.head = HeadState { meta: Arc::new(meta), ..self.head.clone() };
        Ok(())
    }

    pub fn fold_place(&mut self, effect: FoldMetaEffect, own: rtdb_format::log_record::shard::ShardId) -> Result<()> {
        use rtdb_format::log_record::shard::ShardId;

        let meta = Arc::new(self.head.meta.apply(effect)?);
        let head = HeadState { meta, ..self.head.clone() };
        // The retiring giver still supplies its root to the merge.
        self.head = if own == ShardId::HOME || !head.meta.shard_placement().ranges_of(own).is_empty() {
            head.census_for_shard(own)?
        } else {
            head
        };
        Ok(())
    }

    /// Folds the metadata effect of home's global record on a shard other than home (SHARD-v1 V6), stamped at `time`,
    /// the system time home's record took ([`rtdb_fold_persisted::meta::FoldMeta::apply_global`]).
    pub fn fold_global(&mut self, effect: FoldMetaEffect, time: Timestamp, commit_ts: Timestamp) -> Result<()> {
        let mut meta = self.head.meta.apply_global(effect.clone(), time)?;
        if let FoldMetaEffect::RevokeCustodyGroup { group } = effect {
            meta.census_fold_mut().advance_moment_time(commit_ts);
            meta.census_fold_mut().revoke_custody_group(group)?;
        }
        self.head = HeadState { meta: Arc::new(meta), ..self.head.clone() };
        Ok(())
    }

    /// Folds the placement classes `tx`, home's global record, declares into the head's table catalog (SHARD-v1 V6,
    /// §7), as a shard other than home applies it; the cut is unchanged. Answers whether it declared any.
    pub fn fold_declared_placements(&mut self, tx: &super::ResolvedTransact) -> Result<bool> {
        let placements = tx.declared_placements();
        if placements.is_empty() { return Ok(false); }
        self.head = self.head.with_declared_placements(&placements)?;
        Ok(true)
    }

    /// The last applied cut.
    pub fn cut(&self) -> Cut { head_cut(&self.head) }

    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    /// Adopts the writer's head once it has absorbed or flushed what this state applied. The
    /// head must be at exactly the applied cut: only its representation may change.
    pub fn rebase(&mut self, head: HeadState) -> Result<()> {
        if head_cut(&head) != self.cut() { return Err(invalid_record()); }
        self.head = head.keeping_successors_of(&self.head);
        Ok(())
    }

    pub fn pending_effects(&self) -> Option<&[Effect]> {
        self.pending.as_ref().map(|pending| pending.tx.effects())
    }

    pub fn pending_receipt_namespace(&self) -> Option<[u8; 32]> {
        self.pending.as_ref().and_then(|pending| pending.tx.receipt_namespace())
    }

    /// The keys a first resolve round of `request` reads. Rounds that depend on earlier reads
    /// (derives, closure folds) ask for the rest through [`Resolved::NeedReads`]. A scoped
    /// request passes its authority: its receipt lives in the admitted namespace.
    pub fn read_keys(&self, request: &Transact, authority: Option<ScopedTransact<'_>>) -> BTreeSet<ReadKey> {
        read_keys(&self.head.meta, &self.head.snapshot, request, authority)
    }

    pub fn resolve(
        &self, request: &Transact, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier,
    ) -> Result<Resolved> {
        self.resolve_with(request, reads, position, now, features, claims, None)
    }

    /// The driver binds claims and receipt coordinates to the admitted scope.
    #[allow(clippy::too_many_arguments)]
    pub fn resolve_scoped(
        &self, request: &Transact, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, authority: ScopedTransact<'_>,
    ) -> Result<Resolved> {
        self.resolve_with(request, reads, position, now, features, claims, Some(authority))
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_with(
        &self, request: &Transact, reads: &ReadSet, position: u64, now: Timestamp, features: &[&str],
        claims: &dyn ClaimVerifier, authority: Option<ScopedTransact<'_>>,
    ) -> Result<Resolved> {
        let input = Input { request, position, time: None, commit_ts: None, now, features, claims, authority, workload: None, funding: None,
            timed_store: None, derive_work_capacity: MAX_ORDERED_DERIVE_WORK };
        resolve(&self.head, self.settlement(), &self.memory, self.adapter_receipt_retention, reads, input)
    }

    /// The deadline the pending timed write must be witnessed before, when it is the one at version `original`.
    pub fn pending_before(&self, original: u64) -> Option<Timestamp> {
        self.pending.as_ref().filter(|pending| pending.position == original).and_then(|pending| pending.tx.before)
    }

    /// A writer recovering the prefix orders refusal before admitting another write.
    pub fn recover_pending(&self) -> Option<TransactionRecord> {
        self.pending.as_ref().map(|pending| TransactionRecord::Refuse { tx: pending.position })
    }

    pub fn apply(&mut self, position: u64, record: TransactionRecord) -> Result<Option<Receipt>> {
        self.apply_staged(position, record).map(|applied| applied.receipt)
    }

    /// Folds one committed record. A published record's staged write is applied to this state's
    /// head and returned for the writer's live index.
    pub fn apply_staged(&mut self, position: u64, record: TransactionRecord) -> Result<Applied> {
        let none = || Applied { receipt: None, effects: Vec::new(), staged: None };
        match record {
            TransactionRecord::Tx(tx) => {
                self.check_record(position, &tx)?;
                if tx.before.is_some() {
                    self.pending = Some(Pending { position, tx });
                    return Ok(none());
                }
                self.publish(tx.receipt.clone(), &tx, tx.effects.clone())
            }
            TransactionRecord::Settle { tx: original } => {
                let pending = self.pending.as_ref().ok_or_else(invalid_record)?;
                if !publication::settles(pending.position, original, position, pending.tx.receipt.basis.position(),
                    pending.tx.receipt.system_time.0, pending.tx.before.map(|cutoff| cutoff.0)) {
                    return Err(invalid_record());
                }
                let tx = pending.tx.clone();
                let applied = self.publish(tx.receipt.clone(), &tx, tx.effects.clone())?;
                self.pending = None;
                Ok(applied)
            }
            TransactionRecord::Refuse { tx: original } => {
                let pending = self.pending.as_ref().filter(|pending| publication::refuses(pending.position, original, position))
                    .ok_or_else(invalid_record)?;
                let tx = pending.tx.clone();
                let receipt = refused_terminal(&tx.receipt, position);
                let applied = self.publish(receipt, &tx, Vec::new())?;
                self.pending = None;
                Ok(applied)
            }
        }
    }

    /// The checks a record must pass at the committed position. A follower holds no read set,
    /// so a check that needs prior rows or receipts is the leader's, made when it resolved.
    fn check_record(&self, position: u64, tx: &ResolvedTransact) -> Result<()> {
        let receipt = &tx.receipt;
        if receipt.decision_clock.is_some() || tx.timed_store.is_some() { tx.validate_admission()?; }
        if receipt.outcome == Outcome::StoreDenied {
            let canonical = tx.request.as_ref().ok_or_else(invalid_record)?;
            let request = canonical.decode().map_err(|_| invalid_record())?;
            if tx.before.is_some() || tx.timed_store.is_some() || receipt.decision_clock.is_some()
                || tx.effects.is_empty() || request.key != receipt.key
                || request.store_append().is_none_or(|append| append.alternative.is_none())
            {
                return Err(invalid_record());
            }
        }
        if matches!(&receipt.outcome, Outcome::Refused { error } if error.code == STORE_CLOSED_BY_OWN_ERASURE)
            && !tx.request.as_ref().is_some_and(CanonicalRequest::is_store_close)
        {
            return Err(invalid_record());
        }
        let expected = publication::receipt_position(position, tx.before.is_some());
        let head = self.cut();
        let booking = match receipt.decision_clock {
            Some(offer) if offer.is_appointment() => offer.appointment_address().is_some(),
            Some(offer) => offer.booked() || offer.original().database_id() == head.basis.database_id(),
            None => true,
        };
        if self.pending.is_some() || position <= head.basis.position()
            || Some(receipt.basis.position()) != expected
            || receipt.basis.database_id() != head.basis.database_id()
            || receipt.system_time == Timestamp::MAX
            || tx.commit_ts == Timestamp::MAX
            || tx.commit_ts < self.head.meta.census_fold().moment_time()
            || (head.basis.position() > 0 && receipt.system_time <= head.system_time)
            || receipt.replayed || validate_key(&receipt.key).is_err()
            || !booking
            || (matches!(&receipt.outcome, Outcome::Refused { .. }) && !tx.effects.is_empty())
            || matches!(receipt.erasure, Some(Erasure::Armed { .. }))
            || (receipt.erasure == Some(Erasure::Pending)
                && (self.pending_erasure.is_some() || !tx.effects.iter().any(Effect::is_erase)))
        {
            return Err(invalid_record());
        }
        super::adapter_resolve::check_record(tx, head)?;
        check_store_binding(&self.head.meta, tx)
    }

    /// The writer's own decision, acknowledged: the same fold as [`Self::apply`] of its record,
    /// reusing the write the decision staged instead of staging it again.
    pub(super) fn adopt(&mut self, tx: &ResolvedTransact, write: Arc<StagedWrite>, meta: Arc<FoldMeta>, cut: Cut) -> Result<Receipt> {
        let position = cut.basis.position();
        self.check_record(position, tx)?;
        if tx.before.is_some() || cut != (Cut { basis: tx.receipt.basis, system_time: tx.receipt.system_time }) {
            return Err(invalid_record());
        }
        check_publication(&self.head.meta, self.cut(), &tx.receipt, tx, &tx.effects)?;
        let (taints, owed) = taints(&meta, &tx.effects, &write, position)?;
        self.head = HeadState {
            snapshot: self.head.snapshot.with_applied(&write)?,
            catalog: Arc::clone(&self.head.catalog),
            meta,
        };
        self.taint(taints, owed)?;
        if tx.receipt.erasure == Some(Erasure::Pending) {
            self.pending_erasure = Some(PendingErasure {
                key: TxKey { namespace: tx.receipt_namespace, key: tx.receipt.key.clone() },
                receipt: StoredReceipt::of(tx.receipt.clone(), tx),
            });
        }
        Ok(tx.receipt.clone())
    }

    fn publish(&mut self, receipt: Receipt, tx: &ResolvedTransact, effects: Vec<Effect>) -> Result<Applied> {
        check_publication(&self.head.meta, self.cut(), &receipt, tx, &effects)?;
        let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
        let stored = StoredReceipt::of(receipt.clone(), tx);
        // A shard taking over places writes the receipt row only when its anchor place is among them (SHARD-v1 §9).
        let row = if tx.receipt_elsewhere() { None } else { Some(stored.row(tx.receipt_namespace)?) };
        let Staged { write, meta } = stage(&self.head, cut, tx.commit_ts, &with_store_reading(&receipt, &effects), row, &self.memory, tx.adapter_frame.as_deref())?;
        let (taints, owed) = taints(&meta, &effects, &write, cut.basis.position())?;
        self.head = HeadState {
            snapshot: self.head.snapshot.with_applied(&write)?,
            catalog: Arc::clone(&self.head.catalog),
            meta,
        };
        self.taint(taints, owed)?;
        if receipt.erasure == Some(Erasure::Pending) && !tx.receipt_elsewhere() {
            self.pending_erasure = Some(PendingErasure {
                key: TxKey { namespace: tx.receipt_namespace, key: receipt.key.clone() }, receipt: stored,
            });
        }
        Ok(Applied { receipt: Some(receipt), effects, staged: Some(write) })
    }
}

impl TransactState {
    fn taint(&mut self, taints: Vec<(rtdb_value::coord::Version, CatalogEvent)>, owed: Option<OwedNotice>) -> Result<()> {
        for (at, event) in taints {
            // A root cut while this erase was acknowledged folds its taint already: the cut's `RootPublish` follows it.
            if let CatalogEvent::Erase(taint) = &event
                && self.head.catalog.last_erase(taint.table()).is_some_and(|erase| erase >= at)
            {
                continue;
            }
            if matches!(event, CatalogEvent::Revoke(_)) && self.head.catalog.at() > at { continue; }
            self.head = self.head.step(at, &event)?;
        }
        if owed.is_some() { self.owed_notice = owed; }
        Ok(())
    }

    /// The notice the latest erase folded here owes, until a later erase replaces it.
    pub fn owed_notice(&self) -> Option<&OwedNotice> { self.owed_notice.as_ref() }
}

/// The catalog taints a record leaves at `position`, under which files admitted before it are rewritten through the
/// merge (DEC-E8), with the notice its erase owes: every table it erases rows of and, for a custody group it revokes, the
/// revocation, which taints each file whose custody index may hold the group's protected rows, whose clear columns the
/// revocation does not destroy. `after` is the fold metadata the record leaves and `write` the rows it stages, whose
/// erase events name the subjects with the ordinals the fold orders them by.
fn taints(
    after: &FoldMeta, effects: &[Effect], write: &StagedWrite, position: u64,
) -> Result<(Vec<(rtdb_value::coord::Version, CatalogEvent)>, Option<OwedNotice>)> {
    let at = rtdb_value::coord::Version(position);
    let erased = write.erases()?;
    let scoped = effects.iter().filter_map(|effect| match effect {
        Effect::EraseScope { table } => Some(table.clone()),
        _ => None,
    }).collect();
    let (mut taints, owed) = Taint::erased(at, after.head().system_time, erased);
    let owed = OwedNotice::with_scoped(owed, at, after.head().system_time, scoped);
    for effect in effects {
        if let Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group }) = effect {
            taints.extend(Revocation::of(after, *group, at)?);
        }
    }
    Ok((taints.into_iter().map(|event| (at, event)).collect(), owed))
}

/// A record that writes Store state is bound to the Store request it carries, and no other record writes
/// receiver-owned address state. None of this reads a prior row, so a follower checks it as the leader did.
pub(super) fn check_store_binding(meta: &FoldMeta, tx: &ResolvedTransact) -> Result<()> {
    let canonical = tx.request.as_ref();
    if canonical.is_some_and(address_close::scan::is_scan) {
        return Ok(());
    }
    if tx.receipt_namespace == Some(address_close::scan::receipt_namespace()) {
        return Err(invalid_record());
    }
    let store = tx.receipt.store_reading.is_some()
        || canonical.is_some_and(|request| request.is_store_close() || request.is_epoch_seed());
    if !store {
        return if address_close::has_owned_effects(&tx.effects) || address_close::has_protected_append_effects(&tx.effects)
            || address_close::changes_owned_store_table(meta, &tx.effects)
        {
            Err(invalid_record())
        } else {
            Ok(())
        };
    }
    let canonical = canonical.ok_or_else(invalid_record)?;
    let request = canonical.decode().map_err(|_| invalid_record())?;
    let fingerprint = match tx.timed_store {
        Some(timing) => timing.fingerprint(canonical),
        None => Sha256::digest(canonical.as_bytes()).into(),
    };
    if request.store_append().is_none() || request.key != tx.receipt.key || fingerprint != tx.fingerprint
        || tx.before != tx.timed_store.map(|timing| timing.before) || tx.receipt_namespace.is_some() || tx.workload.is_some()
        || tx.workload_digest.is_some()
        || tx.receipt.erasure.is_some() || tx.receipt.decision_clock.is_some()
    {
        return Err(invalid_record());
    }
    Ok(())
}

/// A store append records its raw clock sample as fold metadata, ahead of its row effects.
pub(super) fn with_store_reading(receipt: &Receipt, effects: &[Effect]) -> Vec<Effect> {
    receipt.store_reading.map(Effect::StoreReading)
        .into_iter().chain(effects.iter().cloned()).collect()
}

/// The refusal of a funded original whose terminal found it durable too late to spend its offer.

pub(super) fn refused_terminal(original: &Receipt, position: u64) -> Receipt {
    let mut receipt = original.clone();
    receipt.basis = Basis::new(receipt.basis.database_id(), position);
    receipt.erasure = None;
    if !matches!(receipt.outcome, Outcome::Refused { .. }) {
        receipt.outcome = Outcome::Refused {
            error: if receipt.decision_clock.is_some() {
                Anomaly::new(AnomalyCategory::Conflict, LATE_DURABILITY,
                    "Signed time cannot place the funded original's durability within its log cutoff")
            } else {
                Anomaly::new(AnomalyCategory::Conflict, "rtdb/timed-transaction-refused",
                    "The original transaction lacks timely durable acknowledgement")
            },
        };
    }
    receipt
}

/// The bindings between a record's receipt and the metadata effects only a dedicated command may carry.
fn check_publication(meta: &FoldMeta, head: Cut, receipt: &Receipt, tx: &ResolvedTransact, effects: &[Effect]) -> Result<()> {
    let namespace = tx.receipt_namespace;
    let workload = tx.workload;
    if matches!(receipt.outcome, Outcome::StoreWriterClosed { .. })
        && !matches!(effects, [Effect::Meta(FoldMetaEffect::StoreWriterFence { .. } | FoldMetaEffect::StoreWriterHandoff { .. })])
    {
        return Err(invalid_record());
    }
    for effect in effects {
        let Effect::Meta(effect) = effect else { continue; };
        match effect {
            FoldMetaEffect::StoreWriterFence { database_id, fence } => {
                if namespace != Some(store_writer::receipt_namespace())
                    || receipt.key != Transact::set_store_writer(*database_id, *fence).key
                    || fence.writer.is_some() || workload.is_some()
                    || receipt.erasure.is_some() || receipt.decision_clock.is_some() || receipt.store_reading.is_some()
                    || tx.timed_store.is_some()
                    || receipt.outcome != store_writer::close_outcome(meta, head, fence.epoch)
                {
                    return Err(invalid_record());
                }
            }
            FoldMetaEffect::StoreWriterHandoff { database_id, handoff } => {
                let fence = meta.prepare_store_writer_handoff(*database_id, *handoff)?;
                if namespace != Some(store_writer::receipt_namespace())
                    || receipt.key != Transact::handoff_store_writer(*database_id, *handoff).key
                    || workload.is_some() || receipt.erasure.is_some() || receipt.decision_clock.is_some()
                    || receipt.store_reading.is_some() || tx.timed_store.is_some()
                    || receipt.outcome != store_writer::close_outcome(meta, head, fence.epoch)
                {
                    return Err(invalid_record());
                }
            }
            FoldMetaEffect::ClaimStoreWriter { database_id, fence, attempt } => {
                if namespace != Some(store_writer::receipt_namespace())
                    || receipt.key != Transact::claim_store_writer(*database_id, *fence, *attempt).key
                    || receipt.outcome != Outcome::Then || workload.is_some() || *attempt == [0; 16]
                {
                    return Err(invalid_record());
                }
            }
            FoldMetaEffect::ReclaimStoreHistory { .. } | FoldMetaEffect::SetHistoryWindow { .. }
            | FoldMetaEffect::ForkMaterialized { .. } | FoldMetaEffect::Pin { .. } | FoldMetaEffect::ReleasePin { .. }
            | FoldMetaEffect::Witnessed { .. } | FoldMetaEffect::PlaceShard { .. } | FoldMetaEffect::PrepareShard { .. }
            | FoldMetaEffect::StreamShard { .. } | FoldMetaEffect::LeaseVersions { .. } => return Err(invalid_record()),
            FoldMetaEffect::BindSource { .. } | FoldMetaEffect::UnbindSource => {
                if namespace != Some(crate::request::receipt_namespace()) || receipt.outcome != Outcome::Then
                    || workload.is_some()
                {
                    return Err(invalid_record());
                }
            }
            FoldMetaEffect::AdvanceSource { bound_at, end, .. } => {
                if namespace != Some(crate::request::receipt_namespace()) || receipt.outcome != Outcome::Then
                    || workload.is_some() || receipt.key != crate::request::ingest_key(*bound_at, end)
                {
                    return Err(invalid_record());
                }
            }
            FoldMetaEffect::ActivateCustodyOccurrence { occurrence, .. }
            | FoldMetaEffect::ActivateDerivedCustodyOccurrence { occurrence, .. } => {
                if namespace.is_some() && !matches!(workload, Some(WorkloadFamily::CustodyWrite | WorkloadFamily::OriginalFamilyWrite))
                    || !occurrence.receipt_key.is_empty() && occurrence.receipt_key != receipt.key
                {
                    return Err(invalid_record());
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// Everything one resolve takes besides the state it reads.
#[derive(Clone, Copy)]
pub(crate) struct Input<'a> {
    pub(crate) request: &'a Transact,
    pub(crate) position: u64,
    /// The time the grant of `position` assigned, which the decision takes as its own; `None` where no grant assigned
    /// one, and the decision assigns its time after the head's.
    pub(crate) time: Option<super::pipeline::GrantedTime>,
    /// The keeper-witnessed commit time recorded for the batch.
    pub(crate) commit_ts: Option<Timestamp>,
    pub(crate) now: Timestamp,
    pub(crate) features: &'a [&'a str],
    pub(crate) claims: &'a dyn ClaimVerifier,
    pub(crate) authority: Option<ScopedTransact<'a>>,
    pub(crate) workload: Option<&'a workload::Admission>,
    pub(crate) funding: Option<FundingInput>,
    pub(crate) timed_store: Option<TimedStoreEvidence>,
    pub(crate) derive_work_capacity: u64,
}

/// Resolves `input.request` at `head`, through `set`. A decision that missed a read reports every
/// key it missed instead of its outcome, whatever that outcome would have been.
pub(super) fn resolve(
    head: &HeadState, settlement: Settlement, memory: &Arc<MemoryBudget>, adapter_receipt_retention: std::time::Duration, set: &ReadSet,
    input: Input<'_>,
) -> Result<Resolved> {
    prepare(head, settlement, memory, set, |view| {
        super::decide::decide_request(view, input, adapter_receipt_retention)
    })
}

pub(crate) fn prepare(
    head: &HeadState, settlement: Settlement, memory: &Arc<MemoryBudget>, set: &ReadSet,
    decide: impl FnOnce(&View<'_>) -> Result<super::decide::Decision>,
) -> Result<Resolved> {
    let reads = Reads::new(set, head);
    let view = View { head, cut: head_cut(head), reads: &reads, settlement };
    let result = decide(&view);
    let misses = reads.misses();
    if !misses.is_empty() || matches!(&result, Err(error) if error.code == NEED_READS) {
        return Ok(Resolved::NeedReads(misses));
    }
    match result? {
        super::decide::Decision::Answer(receipt) => Ok(Resolved::Answered(receipt)),
        super::decide::Decision::Append { position, tx, cut } => {
            let stored = StoredReceipt::of(tx.receipt.clone(), &tx);
            let row = stored.row(tx.receipt_namespace)?;
            let Staged { write, meta } = stage(head, cut, tx.commit_ts, &with_store_reading(&tx.receipt, &tx.effects), Some(row), memory, tx.adapter_frame.as_deref())?;
            let record = TransactionRecord::Tx(tx);
            Ok(Resolved::Decided(PreparedAppend { position, record, meta, cut }, write))
        }
    }
}

/// The keys every decision of `request` reads before it can say anything: its receipt, the rows
/// its guards and writes name, and the tables its whole-table predicates scan.
/// A written row of a placed table is read at the place its locality value gives it (SHARD-v1 §7); one whose locality
/// value the request does not name is left to the decision, which refuses it or asks for the read it keyed.
pub(super) fn read_keys(
    meta: &FoldMeta, snapshot: &rtdb_fold_persisted::snapshot::Snapshot, request: &Transact, authority: Option<ScopedTransact<'_>>,
) -> BTreeSet<ReadKey> {
    let lineage_keys = snapshot.lineage_keys();
    let point = |table: &TableRef, id: &EntityId| point(lineage_keys, table, id);
    let rows = |table: &TableRef| rtdb_keys::lineage::RowIids::new(lineage_keys.table(table), snapshot.placement(table).clone());
    let written = |table: &TableRef, id: &EntityId, locality: Option<&EntityId>| {
        rows(table).of(id, locality).map(|iid| ReadKey::Point { table: table.clone(), iid })
    };
    let mut keys = BTreeSet::new();
    let namespace = request.receipt_namespace(authority.map(|authority| authority.receipt_namespace));
    keys.insert(ReceiptRow::read_key_at(request.anchor, namespace, &request.key));
    keys.extend(funding::appointment::address_read_key(request));
    for guard in request.requires.iter().chain(&request.guards) {
        match guard {
            Guard::Version { table, id, .. } => { keys.insert(point(table, id)); }
            Guard::CountAtMost { range, .. } => {
                if let (Some(at), Some(index)) = (range.valid_at, count_index(meta, range)) {
                    keys.insert(db_writer::count_key(range, index, at));
                }
            }
            Guard::Unwritten { range, .. } => {
                keys.insert(ReadKey::Range { table: store_table(), lo: range.start.clone(), hi: range.end.clone().unwrap_or_default() });
            }
            Guard::Unchanged(_) => {}
            _ => {}
        }
    }
    for op in request.ops.iter().chain(&request.otherwise) {
        match op {
            Op::Put { table, rows: put, .. } => {
                let column = rows(table).locality_column().map(str::to_owned);
                keys.extend(put.iter().filter_map(|row| {
                    let locality = column.as_deref().and_then(|column| match row.cells.get(column) {
                        Some(Cell::Value(value)) => value.owned_entity_id().ok(),
                        _ => None,
                    });
                    written(table, &row.id, locality.as_ref())
                }));
                constrained(meta, table, &mut keys);
            }
            Op::Delete { table, ids, .. } | Op::Erase { table, ids, .. } => {
                keys.extend(ids.iter().filter_map(|id| written(table, id, None)));
                constrained(meta, table, &mut keys);
            }
            Op::ErasePlaced { table, rows: erased, .. } | Op::DeletePlaced { table, rows: erased, .. } => {
                keys.extend(erased.iter().filter_map(|row| written(table, &row.id, Some(&row.locality))));
                constrained(meta, table, &mut keys);
            }
            Op::EraseIids { table, iids } => {
                if *table == store_table() || meta.table(table).is_some_and(|definition| !definition.grouped_constraints.is_empty()) {
                    keys.extend(iids.iter().map(|iid| ReadKey::Point { table: table.clone(), iid: *iid }));
                }
                constrained(meta, table, &mut keys);
            }
            Op::PlaceCustodyRow { table, row, .. } => { keys.insert(point(table, &row.id)); }
            Op::LandCustodyBranch { placements, .. } => {
                keys.extend(placements.iter().map(|placement| point(&placement.table, &placement.row.id)));
            }
            Op::Declare {
                table,
                change: Declaration::Schema(_)
                    | Declaration::Index(_)
                    | Declaration::RankedIndex { .. }
                    | Declaration::DropIndex(_)
                    | Declaration::Visibility(_)
                    | Declaration::Place(_),
            } => {
                keys.insert(whole_table(table));
            }
            Op::ScopedHold(ScopedHoldCommand::Retain(hold)) => {
                keys.insert(point(&hold.publication.table, &hold.publication.id));
            }
            Op::Store(append) | Op::StoreAddressCloses { append, .. } | Op::StoreCloses { append, .. }
            | Op::StoreReadmissionEpochs { append, .. } => {
                keys.extend(append.writes.iter().map(|write| store_point(lineage_keys, &write.key)));
                keys.extend(append.bounds.iter().map(|bound| store_point(lineage_keys, &bound.key)));
            }
            Op::Adapter { submit, .. } => {
                super::adapter_resolve::read_keys(lineage_keys, submit, &mut keys);
                for table in submit.keys().map(|key| &key.table).collect::<BTreeSet<_>>() {
                    constrained(meta, table, &mut keys);
                }
            }
            _ => {}
        }
    }
    keys
}

pub(crate) fn source_read_keys(
    head: &HeadState, step: &crate::request::SourceStep, retry: &crate::request::SourceRetry,
) -> BTreeSet<ReadKey> {
    use crate::external_source::SourceWrite;

    let key = retry.key();
    let mut keys = BTreeSet::from([TransactState::receipt_read_key(&key.key, key.namespace)]);
    for row in step.rows() {
        let (table, id, cells) = match row {
            SourceWrite::Put { table, id, doc, .. } => (table, id, Some(doc)),
            SourceWrite::Delete { table, id, .. } => (table, id, None),
        };
        if let Ok(iid) = head.snapshot.row_iid(table, id, cells) {
            keys.insert(ReadKey::Point { table: table.clone(), iid });
        }
        constrained(&head.meta, table, &mut keys);
    }
    keys
}

pub(crate) fn erasure_read_keys(
    head: &HeadState, request: &crate::request::ErasureRequest,
) -> BTreeSet<ReadKey> {
    use crate::request::EraseForm;

    let lineage_keys = head.snapshot.lineage_keys();
    let rows = |table: &TableRef| {
        rtdb_keys::lineage::RowIids::new(lineage_keys.table(table), head.snapshot.placement(table).clone())
    };
    let mut keys = BTreeSet::from([TransactState::receipt_read_key(&request.key, None)]);
    match &request.form {
        EraseForm::Entities { table, ids } => {
            keys.extend(ids.iter().filter_map(|id| {
                rows(table).of(id, None).map(|iid| ReadKey::Point { table: table.clone(), iid })
            }));
            constrained(&head.meta, table, &mut keys);
        }
        EraseForm::Placed { table, rows: placed } => {
            keys.extend(placed.iter().filter_map(|row| {
                rows(table)
                    .of(&row.id, Some(&row.locality))
                    .map(|iid| ReadKey::Point { table: table.clone(), iid })
            }));
            constrained(&head.meta, table, &mut keys);
        }
        EraseForm::Iids { table, iids } => {
            if *table == store_table()
                || head.meta.table(table).is_some_and(|definition| !definition.grouped_constraints.is_empty())
            {
                keys.extend(iids.iter().map(|iid| ReadKey::Point { table: table.clone(), iid: *iid }));
            }
            constrained(&head.meta, table, &mut keys);
        }
        EraseForm::Scope { .. } => {}
    }
    keys
}

/// A range constraint is a count; a grouped one is the fold's own count, read from the metadata.
fn constrained(meta: &FoldMeta, table: &TableRef, keys: &mut BTreeSet<ReadKey>) {
    let Some(definition) = meta.table(table) else { return; };
    for range in definition.constraints.values() {
        if let (Some(at), Some(index)) = (range.valid_at, count_index(meta, range)) {
            keys.insert(db_writer::count_key(range, index, at));
        }
    }
}

fn count_index<'m>(meta: &'m FoldMeta, range: &CountRange) -> Option<&'m IndexDefinition> {
    meta.table(&range.table)?.indexes.get(&range.index)
}
