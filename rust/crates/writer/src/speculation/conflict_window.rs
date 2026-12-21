//! Pure, sans-IO sliding conflict window for speculative transaction resolution.
//!
//! Passive Object: owns only the bounded window of recent [`WrittenDecision`] footprints,
//! the active deciding-key set, and the speculative generation liveness token.
//! Holds no `TransactState`, no `HeadState`, and performs no async I/O.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Weak};

use rtdb_catalog::Admission;
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_core::temporal::time_map::receipts_table;
use rtdb_fold_persisted::live::{StagedWrite, TableWrite};
use rtdb_fold_persisted::persisted::{FootprintIndex, ReadFootprint, ReadSet};
use rtdb_tx::ledger::TxKey;
use rtdb_value::coord::{SpeculativeGeneration, TimedCut as Cut};
use rtdb_value::error::Result;
use rtdb_value::id::{Iid, Place, TableRef};

/// Bounds the suffix a caller can bring forward while keeping decisions available across their acknowledgements.
pub(crate) const KEPT_DECISIONS: usize = 2048;
pub(crate) const KEPT_DECISION_BYTES: u64 = 32 * 1024 * 1024;

/// Which speculative head a [`super::DecisionSnapshot`] was taken of: the head's generation, which every change other than a
/// staged decision or its acknowledgement ends, and the position its cut ends at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotMark {
    pub(crate) generation: SpeculativeGeneration,
    pub(crate) position: u64,
}

/// One decided write retained in the sliding conflict window across acknowledgement boundaries.
pub(crate) struct WrittenDecision {
    pub(crate) footprint: ReadFootprint,
    pub(crate) write: Arc<StagedWrite>,
    pub(crate) bytes: u64,
}

/// Narrow read-only premises for judging whether a pre-resolved candidate stays valid across
/// the retained conflict window `(mark.position, predecessor.basis.position()]`.
pub(crate) struct WindowPremise<'a> {
    pub(crate) mark: SnapshotMark,
    pub(crate) predecessor: Cut,
    pub(crate) identity: &'a TxKey,
    pub(crate) anchor: Place,
    pub(crate) candidate_tables: &'a BTreeMap<TableRef, TableWrite>,
}

/// Outcome of judging a pre-resolved candidate against the retained conflict window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WindowVerdict {
    /// No read in the candidate's read set was touched by intervening decisions.
    Clean,
    /// Only the candidate's own receipt row was conservatively marked stale by advancing time;
    /// no intervening write touched its receipt iid, so its visibility instant may advance in memory.
    AdvanceReceipt,
    /// Generation ended, history gap or eviction, deciding-key collision, non-home write, or read conflict.
    Conflict,
}

/// Storage-free, sans-IO state machine tracking the bounded sliding conflict window,
/// uncommitted deciding keys, and speculative generation liveness.
pub(crate) struct ConflictWindow {
    /// Keys decided but not yet durable.
    deciding: BTreeSet<TxKey>,
    /// Ends with every change to the head other than a staged decision or its acknowledgement.
    generation: SpeculativeGeneration,
    live: Arc<()>,
    /// What the latest decisions wrote, in position order, across both sides of the acknowledgement boundary.
    written: VecDeque<WrittenDecision>,
    written_bytes: u64,
    footprint_index: FootprintIndex,
    max_decisions: usize,
    max_bytes: u64,
}

impl ConflictWindow {
    pub(crate) fn new(incarnation: [u8; 16]) -> Self {
        Self::with_bounds(incarnation, KEPT_DECISIONS, KEPT_DECISION_BYTES)
    }

    fn with_bounds(incarnation: [u8; 16], max_decisions: usize, max_bytes: u64) -> Self {
        Self {
            deciding: BTreeSet::new(),
            generation: SpeculativeGeneration {
                incarnation,
                generation: 0,
            },
            live: Arc::new(()),
            written: VecDeque::new(),
            written_bytes: 0,
            footprint_index: FootprintIndex::default(),
            max_decisions,
            max_bytes,
        }
    }

    pub(crate) fn footprint_index(&self) -> &FootprintIndex {
        &self.footprint_index
    }

    pub(crate) fn has_retained_range(&self, mark: SnapshotMark, through: u64) -> bool {
        self.retained_range(mark, through).is_some()
    }

    pub(crate) fn generation(&self) -> SpeculativeGeneration {
        self.generation
    }

    /// Weak liveness token bound to the current generation; drops to zero strong references on [`Self::next_generation`].
    pub(crate) fn live_token(&self) -> Weak<()> {
        Arc::downgrade(&self.live)
    }

    /// Ends every snapshot taken so far and clears the sliding footprint window.
    /// Does not retire in-flight `deciding` keys, which remain tracked until acknowledged or withdrawn.
    pub(crate) fn next_generation(&mut self) {
        self.generation.generation = self.generation.generation.checked_add(1).expect("speculative generation exhausted");
        self.live = Arc::new(());
        self.written.clear();
        self.written_bytes = 0;
        self.footprint_index.clear();
    }

    pub(crate) fn is_deciding(&self, key: &TxKey) -> bool {
        self.deciding.contains(key)
    }

    pub(crate) fn mark_deciding(&mut self, key: TxKey) {
        self.deciding.insert(key);
    }

    pub(crate) fn retire_deciding(&mut self, key: &TxKey) -> bool {
        self.deciding.remove(key)
    }

    /// Appends a decided write to the sliding window and evicts oldest entries exceeding count or byte bounds.
    pub(crate) fn record_written(&mut self, footprint: ReadFootprint, write: Arc<StagedWrite>) {
        let bytes = write.retained_batch_bytes();
        self.footprint_index.record(&footprint, &write);
        self.written_bytes = self.written_bytes.saturating_add(bytes);
        self.written.push_back(WrittenDecision { footprint, write, bytes });
        while !self.written.is_empty() && (self.written.len() > self.max_decisions || self.written_bytes > self.max_bytes) {
            let removed = self.written.pop_front().expect("checked non-empty");
            self.written_bytes = self.written_bytes.saturating_sub(removed.bytes);
        }
        if let Some(oldest) = self.written.front() {
            self.footprint_index.prune_before(oldest.footprint.position());
        }
    }

    /// Staged positions increase strictly, but reservations can leave gaps.
    /// Locate the requested end first, then check every position in `(mark.position, through]`.
    pub(crate) fn retained_range(
        &self,
        mark: SnapshotMark,
        through: u64,
    ) -> Option<std::collections::vec_deque::Iter<'_, WrittenDecision>> {
        if mark.generation != self.generation {
            return None;
        }
        let count = usize::try_from(through.checked_sub(mark.position)?).ok()?;
        let end = if self.written.back().is_some_and(|entry| entry.footprint.position() > through) {
            self.written.partition_point(|entry| entry.footprint.position() <= through)
        } else {
            self.written.len()
        };
        let start = end.checked_sub(count)?;
        let history = self.written.range(start..end);
        let positions = history.clone().map(|entry| entry.footprint.position());
        if !positions.eq((mark.position..through).map(|previous| previous + 1)) {
            return None;
        }
        Some(history)
    }

    /// Returns the footprints and staged writes covering the contiguous interval `(mark.position, through]`.
    pub(crate) fn retained_interval(
        &self,
        mark: SnapshotMark,
        through: u64,
    ) -> Option<(Vec<&ReadFootprint>, Vec<&StagedWrite>)> {
        let history = self.retained_range(mark, through)?;
        Some(history.map(|entry| (&entry.footprint, entry.write.as_ref())).unzip())
    }

    /// Advance receipt evidence only through the durable part of the retained decision history.
    /// A snapshot can include staged positions beyond either end of this interval.
    pub(crate) fn advance_receipts_through(
        &self,
        generation: SpeculativeGeneration,
        cut: Cut,
        masks: &LineageErasures,
        mut reads: ReadSet,
        admission: &mut Admission,
    ) -> Result<Option<ReadSet>> {
        let position = reads.cut().basis.position();
        let through = cut.basis.position();
        if position >= through {
            return Ok(None);
        }
        let Some((written, staged)) = self.retained_interval(SnapshotMark { generation, position }, through) else {
            return Ok(None);
        };
        let touched = reads.touched(position, &written);
        if !reads.bring_forward(touched, &staged, cut, masks, admission)?.is_empty() {
            return Ok(None);
        }
        reads.rebase(cut, ReadSet::empty(cut)).map(Some)
    }

    /// Whether any decision in `history` wrote a non-home placement to any table in `candidate_tables`.
    fn has_non_home_write<'a>(
        history: impl IntoIterator<Item = &'a WrittenDecision>,
        candidate_tables: &BTreeMap<TableRef, TableWrite>,
    ) -> bool {
        history.into_iter().any(|decision| {
            candidate_tables.keys().any(|table| {
                decision.write.tables().get(table).is_some_and(|written| !written.placement().is_home())
            })
        })
    }

    /// Whether any decision in `history` wrote `receipt_iid` (or a whole-table receipt write) to `receipts_table`.
    fn has_receipt_iid_conflict<'a>(
        history: impl IntoIterator<Item = &'a WrittenDecision>,
        table: &TableRef,
        receipt_iid: Iid,
    ) -> bool {
        history.into_iter().any(|decision| {
            decision.write.tables().get(table).is_some_and(|ledger| {
                ledger.batch().is_none_or(|batch| batch.headers().iter().any(|event| event.iid == receipt_iid))
            })
        })
    }

    /// Pure read-only conflict check for a pre-resolved candidate against `(premise.mark.position, premise.predecessor]`.
    pub(crate) fn judge_window(&self, premise: &WindowPremise<'_>, reads: &ReadSet) -> Result<WindowVerdict> {
        let Some(history) = self.retained_range(premise.mark, premise.predecessor.basis.position()) else {
            return Ok(WindowVerdict::Conflict);
        };
        if history.len() == 0 && reads.cut() != premise.predecessor {
            return Ok(WindowVerdict::Conflict);
        }
        if self.footprint_index.has_non_home_after(premise.mark.position)
            && Self::has_non_home_write(history.clone(), premise.candidate_tables)
        {
            return Ok(WindowVerdict::Conflict);
        }
        if self.is_deciding(premise.identity) {
            return Ok(WindowVerdict::Conflict);
        }

        // A receipt is conservatively stale even if no write changed its iid. Exclude
        // physical conflicts first, then let the caller advance only its visibility instant in memory.
        match reads.only_receipt_touched_indexed(
            premise.mark.position,
            &self.footprint_index,
            history.clone().map(|decision| &decision.footprint),
            premise.anchor,
            premise.identity.namespace,
            premise.identity.key.as_bytes(),
        ) {
            None => Ok(WindowVerdict::Conflict),
            Some(false) => Ok(WindowVerdict::Clean),
            Some(true) => {
                let table = receipts_table();
                let Some(batch) = premise.candidate_tables.get(&table).and_then(|write| write.batch()) else {
                    return Ok(WindowVerdict::Conflict);
                };
                let iid = batch.header(0)?.iid;
                if self.footprint_index.receipt_iid_touched_after(iid, premise.mark.position)
                    && Self::has_receipt_iid_conflict(history, &table, iid)
                {
                    return Ok(WindowVerdict::Conflict);
                }
                Ok(WindowVerdict::AdvanceReceipt)
            }
        }
    }

    /// Validates the conflict window for `premise` and advances an untouched receipt in `reads` if required.
    /// Returns `true` iff the candidate may proceed to order rebinding.
    pub(crate) fn admit_conflict_window(&self, premise: &WindowPremise<'_>, reads: &mut ReadSet) -> Result<bool> {
        match self.judge_window(premise, reads)? {
            WindowVerdict::Conflict => Ok(false),
            WindowVerdict::Clean => Ok(true),
            WindowVerdict::AdvanceReceipt => Ok(reads.advance_untouched_receipt(
                premise.anchor,
                premise.identity.namespace,
                premise.identity.key.as_bytes(),
                premise.predecessor,
            )),
        }
    }

    #[cfg(test)]
    pub(crate) fn deciding_len(&self) -> usize {
        self.deciding.len()
    }

    #[cfg(test)]
    pub(crate) fn written_len(&self) -> usize {
        self.written.len()
    }

    #[cfg(test)]
    pub(crate) fn written_bytes(&self) -> u64 {
        self.written_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_core::temporal::time_map::anchored_receipt_id;
    use rtdb_fold_persisted::{
        catalog::PageCache,
        head::HeadState,
        history::DbHead,
        live::IndexBatch,
        persisted::{ReadKey, prefetch},
    };
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{
        coord::{Cut as Basis, SpaceId},
        id::{EntityId, PlacementClass},
        ordered::StructFields,
        position::{TransactionKey, TxId},
        retry_identity::RetryIdentity,
        time::{EventPosition, Interval},
        timestamp::Timestamp,
        value::Value,
    };

    fn docs_table() -> TableRef {
        TableRef::new("public", "docs")
    }

    fn cut_at(position: u64) -> Cut {
        Cut {
            basis: Basis::new([1; 16], position),
            system_time: Timestamp(position as i64),
        }
    }

    fn row_iid(table: &TableRef, id: i64) -> Iid {
        rtdb_keys::memory::lineage_keys().table(table).of(&EntityId::Integer(id))
    }

    fn receipt_iid(anchor: Place, namespace: Option<[u8; 32]>, key: &RetryIdentity) -> Iid {
        rtdb_keys::memory::lineage_keys()
            .table(&receipts_table())
            .at(anchor, &anchored_receipt_id(anchor, namespace, key.as_bytes()))
    }

    fn tx_key(namespace: Option<[u8; 32]>, byte: u8) -> TxKey {
        TxKey {
            namespace,
            key: RetryIdentity::perpetual([byte; 16]).unwrap(),
        }
    }

    fn put_event(table: &TableRef, pos: u64, row_id: i64) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(pos as i64), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: row_iid(table, row_id),
            system_from: Timestamp(pos as i64),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(row_id))])),
            recency: None,
        }
    }

    fn receipt_event(pos: u64, iid: Iid, marker: u8) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(pos as i64), ordinal: 1 }),
            origin: None,
            entity_key: None,
            iid,
            system_from: Timestamp(pos as i64),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![b'r', marker]))])),
            recency: None,
        }
    }

    fn staged_row_write(
        memory: &Arc<MemoryBudget>,
        table: &TableRef,
        pos: u64,
        row_id: i64,
        placement: PlacementClass,
        receipt: Option<(Iid, u8)>,
    ) -> (ReadFootprint, Arc<StagedWrite>) {
        let batch = IndexBatch::copy_events(&[put_event(table, pos, row_id)], &StructFields::new(), memory).unwrap();
        let mut tables = BTreeMap::from([(
            table.clone(),
            TableWrite::new(StructFields::new(), Some(batch)).with_placement(placement),
        )]);
        if let Some((iid, marker)) = receipt {
            let receipt_batch = IndexBatch::copy_events(&[receipt_event(pos, iid, marker)], &StructFields::new(), memory).unwrap();
            tables.insert(receipts_table(), TableWrite::new(StructFields::new(), Some(receipt_batch)));
        }
        let tx = TransactionKey { tx_id: TxId(pos as i64), system_time: Timestamp(pos as i64) };
        let predecessor = (pos > 1).then(|| TransactionKey {
            tx_id: TxId((pos - 1) as i64),
            system_time: Timestamp((pos - 1) as i64),
        });
        let write = Arc::new(StagedWrite::new(tx, predecessor, tables).unwrap());
        let footprint = ReadFootprint::of(pos, &write).unwrap();
        (footprint, write)
    }

    async fn prefetch_empty_head(keys: &BTreeSet<ReadKey>) -> (Cut, ReadSet) {
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 20);
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([1; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let buffers = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
        let mut admission = Admission::read(&memory).unwrap();
        let cut = head.cut();
        let reads = prefetch(&head, &buffers, keys, cut, &mut admission).await.unwrap();
        (cut, reads)
    }

    #[tokio::test]
    async fn read_footprint_conflict_and_non_conflict_in_window() {
        let memory = MemoryBudget::new(1 << 22);
        let table = docs_table();
        let keys = BTreeSet::from([ReadKey::Point { table: table.clone(), iid: row_iid(&table, 1) }]);
        let (base_cut, mut reads) = prefetch_empty_head(&keys).await;

        let mut window = ConflictWindow::new([1; 16]);
        let mark = SnapshotMark { generation: window.generation(), position: base_cut.basis.position() };
        let identity = tx_key(None, 10);
        let (_, candidate_write) = staged_row_write(&memory, &table, 10, 99, PlacementClass::Home, None);

        // Intervening write at position 1 touches row 2 (disjoint from read row 1).
        let (fp1, w1) = staged_row_write(&memory, &table, 1, 2, PlacementClass::Home, None);
        window.record_written(fp1, w1);

        let premise_at_1 = WindowPremise {
            mark,
            predecessor: cut_at(1),
            identity: &identity,
            anchor: Place::Home,
            candidate_tables: candidate_write.tables(),
        };
        assert_eq!(window.judge_window(&premise_at_1, &reads).unwrap(), WindowVerdict::Clean);
        assert!(window.admit_conflict_window(&premise_at_1, &mut reads).unwrap());

        let (_, mut empty_range) = prefetch_empty_head(&BTreeSet::from([
            ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() },
        ])).await;
        assert_eq!(window.judge_window(&premise_at_1, &empty_range).unwrap(), WindowVerdict::Conflict);
        assert!(!window.admit_conflict_window(&premise_at_1, &mut empty_range).unwrap());

        // Intervening write at position 2 touches row 1 (direct ReadFootprint point conflict).
        let (fp2, w2) = staged_row_write(&memory, &table, 2, 1, PlacementClass::Home, None);
        window.record_written(fp2, w2);

        let premise_at_2 = WindowPremise {
            mark,
            predecessor: cut_at(2),
            identity: &identity,
            anchor: Place::Home,
            candidate_tables: candidate_write.tables(),
        };
        assert_eq!(window.judge_window(&premise_at_2, &reads).unwrap(), WindowVerdict::Conflict);
        assert!(!window.admit_conflict_window(&premise_at_2, &mut reads).unwrap());

        // Non-home placement write on the candidate's table conflicts even on a disjoint row.
        let mut placed_window = ConflictWindow::new([1; 16]);
        let placed_mark = SnapshotMark { generation: placed_window.generation(), position: base_cut.basis.position() };
        let (fp_placed, w_placed) = staged_row_write(
            &memory,
            &table,
            1,
            2,
            PlacementClass::PlaceBy { column: "tenant".into() },
            None,
        );
        placed_window.record_written(fp_placed, w_placed);
        let placed_premise = WindowPremise {
            mark: placed_mark,
            predecessor: cut_at(1),
            identity: &identity,
            anchor: Place::Home,
            candidate_tables: candidate_write.tables(),
        };
        assert_eq!(placed_window.judge_window(&placed_premise, &reads).unwrap(), WindowVerdict::Conflict);
    }

    #[test]
    fn kept_decisions_count_and_bytes_eviction() {
        let memory = MemoryBudget::new(1 << 24);
        let table = docs_table();

        // Count eviction at KEPT_DECISIONS (256).
        let mut count_window = ConflictWindow::new([1; 16]);
        let count_gen = count_window.generation();
        let total = (KEPT_DECISIONS + 1) as u64;
        for pos in 1..=total {
            let (fp, write) = staged_row_write(&memory, &table, pos, pos as i64, PlacementClass::Home, None);
            count_window.record_written(fp, write);
        }
        assert_eq!(count_window.written_len(), KEPT_DECISIONS);
        assert!(count_window.retained_range(SnapshotMark { generation: count_gen, position: 0 }, total).is_none());
        let retained = count_window.retained_range(SnapshotMark { generation: count_gen, position: 1 }, total).unwrap();
        assert_eq!(retained.len(), KEPT_DECISIONS);

        // Byte eviction bounded by max_bytes (mirrors KEPT_DECISION_BYTES).
        let (sample_fp, sample_write) = staged_row_write(&memory, &table, 1, 1, PlacementClass::Home, None);
        let single_bytes = sample_write.retained_batch_bytes();
        assert!(single_bytes > 0);
        let mut byte_window = ConflictWindow::with_bounds([1; 16], KEPT_DECISIONS, single_bytes * 2);
        let byte_gen = byte_window.generation();
        byte_window.record_written(sample_fp, sample_write);
        let (fp2, w2) = staged_row_write(&memory, &table, 2, 2, PlacementClass::Home, None);
        byte_window.record_written(fp2, w2);
        assert_eq!(byte_window.written_len(), 2);
        assert_eq!(byte_window.written_bytes(), single_bytes * 2);

        let (fp3, w3) = staged_row_write(&memory, &table, 3, 3, PlacementClass::Home, None);
        byte_window.record_written(fp3, w3);
        assert_eq!(byte_window.written_len(), 2);
        assert_eq!(byte_window.written_bytes(), single_bytes * 2);
        assert!(byte_window.retained_range(SnapshotMark { generation: byte_gen, position: 0 }, 3).is_none());
        let retained = byte_window.retained_range(SnapshotMark { generation: byte_gen, position: 1 }, 3).unwrap();
        assert_eq!(retained.len(), 2);

        // An oversized write exceeding max_bytes evicts the whole window without panicking.
        let mut tiny_window = ConflictWindow::with_bounds([1; 16], KEPT_DECISIONS, single_bytes - 1);
        let (fp_big, w_big) = staged_row_write(&memory, &table, 1, 1, PlacementClass::Home, None);
        tiny_window.record_written(fp_big, w_big);
        assert_eq!(tiny_window.written_len(), 0);
        assert_eq!(tiny_window.written_bytes(), 0);
    }

    #[test]
    fn deciding_key_lifecycle_and_conflict_rejection() {
        let mut window = ConflictWindow::new([1; 16]);
        let unnamespaced = tx_key(None, 5);
        let scoped = tx_key(Some([7; 32]), 5);

        assert!(!window.is_deciding(&unnamespaced));
        assert_eq!(window.deciding_len(), 0);

        window.mark_deciding(unnamespaced.clone());
        assert!(window.is_deciding(&unnamespaced));
        assert!(!window.is_deciding(&scoped), "namespaces isolate retry identities");
        assert_eq!(window.deciding_len(), 1);

        let cut0 = cut_at(0);
        let empty_tables = BTreeMap::new();
        let reads = ReadSet::empty(cut0);
        let mark = SnapshotMark { generation: window.generation(), position: 0 };

        let blocked = WindowPremise {
            mark,
            predecessor: cut0,
            identity: &unnamespaced,
            anchor: Place::Home,
            candidate_tables: &empty_tables,
        };
        assert_eq!(window.judge_window(&blocked, &reads).unwrap(), WindowVerdict::Conflict);

        let sibling = WindowPremise {
            mark,
            predecessor: cut0,
            identity: &scoped,
            anchor: Place::Home,
            candidate_tables: &empty_tables,
        };
        assert_eq!(window.judge_window(&sibling, &reads).unwrap(), WindowVerdict::Clean);

        // Generation invalidation preserves deciding keys until explicitly retired.
        window.next_generation();
        assert!(window.is_deciding(&unnamespaced));

        assert!(window.retire_deciding(&unnamespaced));
        assert!(!window.retire_deciding(&unnamespaced));
        assert!(!window.is_deciding(&unnamespaced));
        assert_eq!(window.deciding_len(), 0);

        let after_retire = WindowPremise {
            mark: SnapshotMark { generation: window.generation(), position: 0 },
            predecessor: cut0,
            identity: &unnamespaced,
            anchor: Place::Home,
            candidate_tables: &empty_tables,
        };
        assert_eq!(window.judge_window(&after_retire, &reads).unwrap(), WindowVerdict::Clean);
    }

    #[test]
    fn generation_invalidation_clears_window_and_drops_liveness() {
        let memory = MemoryBudget::new(1 << 22);
        let table = docs_table();
        let mut window = ConflictWindow::new([1; 16]);
        let gen0 = window.generation();
        let token0 = window.live_token();
        assert_eq!(token0.strong_count(), 1);

        let (fp1, w1) = staged_row_write(&memory, &table, 1, 1, PlacementClass::Home, None);
        let (fp3, w3) = staged_row_write(&memory, &table, 3, 3, PlacementClass::Home, None);
        window.record_written(fp1, w1);
        window.record_written(fp3, w3);

        // Contiguous prefix through 1 succeeds; gap at position 2 rejects through 3.
        assert_eq!(window.retained_range(SnapshotMark { generation: gen0, position: 0 }, 1).unwrap().len(), 1);
        assert!(window.retained_range(SnapshotMark { generation: gen0, position: 0 }, 3).is_none());

        window.next_generation();
        assert_eq!(token0.strong_count(), 0);
        let gen1 = window.generation();
        assert_eq!(gen1.incarnation, gen0.incarnation);
        assert_eq!(gen1.generation, gen0.generation + 1);
        assert_eq!(window.written_len(), 0);
        assert_eq!(window.written_bytes(), 0);
        assert!(window.retained_range(SnapshotMark { generation: gen0, position: 0 }, 1).is_none());

        let replacement = ConflictWindow::new([2; 16]);
        assert_ne!(replacement.generation().incarnation, gen0.incarnation);
        assert_eq!(replacement.generation().generation, 0);
    }

    #[tokio::test]
    async fn only_receipt_touched_advances_untouched_receipt_and_rejects_receipt_iid_conflict() {
        let memory = MemoryBudget::new(1 << 22);
        let table = docs_table();
        let identity_a = tx_key(None, 11);
        let identity_b = tx_key(None, 22);
        let iid_a = receipt_iid(Place::Home, identity_a.namespace, &identity_a.key);
        let iid_b = receipt_iid(Place::Home, identity_b.namespace, &identity_b.key);

        let keys = BTreeSet::from([
            ReadKey::Point { table: table.clone(), iid: row_iid(&table, 1) },
            ReadKey::Receipt {
                anchor: Place::Home,
                namespace: identity_a.namespace,
                key: identity_a.key.as_bytes().to_vec(),
            },
        ]);
        let (base_cut, base_reads) = prefetch_empty_head(&keys).await;

        let (_, candidate_a) = staged_row_write(&memory, &table, 10, 50, PlacementClass::Home, Some((iid_a, 10)));

        let mut window = ConflictWindow::new([1; 16]);
        let mark = SnapshotMark { generation: window.generation(), position: base_cut.basis.position() };

        // Position 1: disjoint row put + receipt for identity_b (different receipt iid).
        let (fp1, w1) = staged_row_write(&memory, &table, 1, 2, PlacementClass::Home, Some((iid_b, 1)));
        window.record_written(fp1, w1);

        let premise_at_1 = WindowPremise {
            mark,
            predecessor: cut_at(1),
            identity: &identity_a,
            anchor: Place::Home,
            candidate_tables: candidate_a.tables(),
        };
        assert_eq!(window.judge_window(&premise_at_1, &base_reads).unwrap(), WindowVerdict::AdvanceReceipt);
        let mut admitted_reads = base_reads.clone();
        assert!(window.admit_conflict_window(&premise_at_1, &mut admitted_reads).unwrap());
        assert!(admitted_reads.receipt(Place::Home, identity_a.namespace.as_ref(), identity_a.key.as_bytes()).unwrap().is_none());

        // Position 2: intervening write touches identity_a's own receipt iid -> conflict.
        let (fp2, w2) = staged_row_write(&memory, &table, 2, 3, PlacementClass::Home, Some((iid_a, 2)));
        window.record_written(fp2, w2);

        let premise_at_2 = WindowPremise {
            mark,
            predecessor: cut_at(2),
            identity: &identity_a,
            anchor: Place::Home,
            candidate_tables: candidate_a.tables(),
        };
        assert_eq!(window.judge_window(&premise_at_2, &base_reads).unwrap(), WindowVerdict::Conflict);
        let mut conflicted_reads = base_reads.clone();
        assert!(!window.admit_conflict_window(&premise_at_2, &mut conflicted_reads).unwrap());

        // A separate window where position 1 touches the read point row(1) alongside a disjoint receipt -> conflict.
        let mut point_conflict_window = ConflictWindow::new([1; 16]);
        let point_mark = SnapshotMark {
            generation: point_conflict_window.generation(),
            position: base_cut.basis.position(),
        };
        let (fp_hit, w_hit) = staged_row_write(&memory, &table, 1, 1, PlacementClass::Home, Some((iid_b, 1)));
        point_conflict_window.record_written(fp_hit, w_hit);
        let point_premise = WindowPremise {
            mark: point_mark,
            predecessor: cut_at(1),
            identity: &identity_a,
            anchor: Place::Home,
            candidate_tables: candidate_a.tables(),
        };
        assert_eq!(point_conflict_window.judge_window(&point_premise, &base_reads).unwrap(), WindowVerdict::Conflict);
    }
}
