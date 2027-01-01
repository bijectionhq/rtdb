//! Passive bound-ordered k-way merge across captured partitions and declined exact reads
//! (Pass K §2, §3 Q2, K-15m, K-15d).
//!
//! `BoundMerge` holds at least one ordered head (from answering partitions' covered owners and live state)
//! alongside the exact [`PartitionScan`]s of any declined partitions, under one bounded prefetch width
//! ([`MAX_IN_FLIGHT`]).
//!
//! Obligations:
//! 1. **Exact-first / bound dominance:** while any declined partition's exact read is unexhausted,
//!    `remaining()` returns `None` and the merge drains exact reads first. Once all exact reads have
//!    drained, `remaining()` returns the best (most competitive in `direction`) [`OrderBound`] across
//!    every remaining ordered head, dominating every row not yet emitted.
//! 2. **Non-empty ordered heads:** constructing `BoundMerge` with zero ordered heads is refused; when
//!    every partition declines, the scan selects `ScanParts::Union` instead.
//! 3. **IID-at-most-once across partitions:** discharged by partition-share disjointness
//!    (`PartitionShare`).

#[path = "bound_merge_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_merge_step;

use std::{cmp::Ordering, collections::VecDeque, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::ColumnBatch;
use rtdb_storage_encoding::order::OrderBound;
use {
    rtdb_value::error::Result,
    rtdb_scalar::truth::Order,
    rtdb_storage_encoding::order::Direction,
};

use crate::{PartitionScan, ScanEvaluator, bound_tie::{Head, Turn, turn}, invalid};
use bound_merge_step::{
    bounds_order, has_ordered_head, head_of, is_before, is_drained, leading_head, reads_exact, stated_bound,
};

/// Maximum number of heads (ordered heads and exact reads alike) prefetched concurrently (K-15m, K-15d).
pub const MAX_IN_FLIGHT: usize = 8;

/// One ordered head inside [`BoundMerge`]: emits resolved batches in bound order and reports the
/// sound [`OrderBound`] dominating every row this head has not yet emitted.
#[async_trait]
pub trait OrderedHeadSource: Send {
    /// Advances this head and yields the next resolved batch, or `None` when exhausted.
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>>;

    /// The bound dominating every row not yet emitted by this head, or `None` if unknown before
    /// its first read (or once exhausted).
    fn remaining(&self) -> Option<OrderBound>;

    /// Whether this head has permanently finished emitting rows.
    fn is_exhausted(&self) -> bool;
}

/// Passive bound-ordered merge across answering partitions' ordered heads and declined partitions' exact reads.
pub struct BoundMerge<W: ScanEvaluator> {
    ordered: Vec<Box<dyn OrderedHeadSource>>,
    exact: VecDeque<PartitionScan<W>>,
    direction: Direction,
    memory: Arc<MemoryBudget>,
    max_in_flight: usize,
}

impl<W: ScanEvaluator> BoundMerge<W> {
    /// Creates a `BoundMerge` with at least one ordered head and any number of declined exact reads.
    ///
    /// Refuses an empty `ordered` list so an ordered claim where every partition declined has only
    /// one representation (`ScanParts::Union`).
    pub fn new(
        ordered: Vec<Box<dyn OrderedHeadSource>>,
        exact: VecDeque<PartitionScan<W>>,
        direction: Direction,
        memory: Arc<MemoryBudget>,
    ) -> Result<Self> {
        if !has_ordered_head(ordered.len()) {
            return Err(invalid(crate::errors::BOUND_MERGE_EMPTY,
                "BoundMerge requires at least one ordered head; use ScanParts::Union when all partitions decline",
            ));
        }
        Ok(Self {
            ordered,
            exact,
            direction,
            memory,
            max_in_flight: MAX_IN_FLIGHT,
        })
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    pub fn is_empty(&self) -> bool {
        is_drained(self.exact.len(), self.ordered.iter().any(|head| !head.is_exhausted()))
    }

    /// Every ordered head and what is read next.
    fn turn(&self) -> (Turn, Vec<Head<OrderBound>>) {
        let heads: Vec<_> = self.ordered.iter().map(|head| head_of(head.is_exhausted(), head.remaining())).collect();
        let precedes = |left: &OrderBound, right: &OrderBound| is_before(bound_order(self.direction, left, right));
        (turn(reads_exact(self.exact.len()), &heads, precedes), heads)
    }

    /// The bound dominating every row not yet emitted by this merge:
    /// - `None` while any declined partition's exact read is still unexhausted,
    /// - `None` if any unexhausted ordered head has not yet established a bound,
    /// - `Some(best)` where `best` precedes (or equals) every unexhausted ordered head's bound in `direction`.
    pub fn remaining(&self) -> Option<OrderBound> {
        let (turn, heads) = self.turn();
        stated_bound(heads.into_iter().nth(leading_head(turn)?))
    }

    pub async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            let batch = match self.turn().0 {
                Turn::Exact => self.read_exact().await?,
                Turn::Unread(head) | Turn::First(head) => {
                    let source = self.ordered.get_mut(head).ok_or_else(|| {
                        invalid(crate::errors::BOUND_MERGE_EMPTY, "The selected ordered scan head is absent")
                    })?;
                    source.next_batch().await?
                }
                Turn::Done => return Ok(None),
            };
            if batch.is_some() { return Ok(batch); }
        }
    }

    async fn read_exact(&mut self) -> Result<Option<ColumnBatch>> {
        let batch = match self.exact.front_mut() {
            Some(partition) => partition.next_batch().await?,
            None => None,
        };
        if bound_merge_step::retire_exact(&batch) { self.exact.pop_front(); }
        Ok(batch)
    }
}

/// Compares two [`OrderBound`]s in `direction`: `Ordering::Less` means `left` is more competitive
/// (sorts earlier in the top-k order) than `right`.
///
/// When keys tie, an unspecified IID (`None`, meaning any IID at that key) is treated as more
/// competitive than any concrete `Some(iid)`, so the bound of a merge is never too tight.
pub fn compare_bounds(direction: Direction, left: &OrderBound, right: &OrderBound) -> Ordering {
    bound_order(direction, left, right).into()
}

fn bound_order(direction: Direction, left: &OrderBound, right: &OrderBound) -> Order {
    let [left_iid, right_iid] = [left, right].map(|bound| bound.iid.map(|iid| u128::from_be_bytes(iid.0)));
    bounds_order(direction.compare_key(&left.key, &right.key).into(), direction.descending, left_iid, right_iid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_columnar::Column;
    use rtdb_storage_encoding::id::Iid;
    use rtdb_storage_encoding::{order::OrderKey, value::Value};

    struct StubHead {
        batches: VecDeque<(ColumnBatch, Option<OrderBound>)>,
        current_bound: Option<OrderBound>,
        exhausted: bool,
    }

    impl StubHead {
        fn new(items: Vec<(i64, Option<OrderBound>)>, initial: Option<OrderBound>, memory: &Arc<MemoryBudget>) -> Self {
            let batches = items
                .into_iter()
                .map(|(v, next_bound)| {
                    let (column, charge) = rtdb_columnar::pack_evaluated_column(&[Value::I64(v)], memory).unwrap();
                    let batch = ColumnBatch::settled(vec![column], 1, charge).unwrap();
                    (batch, next_bound)
                })
                .collect();
            Self { batches, current_bound: initial, exhausted: false }
        }
    }

    #[async_trait]
    impl OrderedHeadSource for StubHead {
        async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
            match self.batches.pop_front() {
                Some((batch, next)) => {
                    self.current_bound = next;
                    if self.batches.is_empty() {
                        self.exhausted = true;
                        self.current_bound = None;
                    }
                    Ok(Some(batch))
                }
                None => {
                    self.exhausted = true;
                    self.current_bound = None;
                    Ok(None)
                }
            }
        }

        fn remaining(&self) -> Option<OrderBound> {
            (!self.exhausted).then(|| self.current_bound.clone()).flatten()
        }

        fn is_exhausted(&self) -> bool {
            self.exhausted
        }
    }

    #[derive(Clone)]
    struct DummyNarrowing;
    struct DummyProbe;
    impl crate::IidProbe for DummyProbe {
        fn matches(&mut self, _: Iid) -> bool { true }
    }
    impl crate::PartitionNarrowing for DummyNarrowing {
        fn path_matches(&self, _: &[rtdb_plan::Field], _: Iid, _: Iid, _: bool) -> bool { true }
        fn page_matches(
            &self,
            _: &[rtdb_plan::Field],
            _: &rtdb_format::metadata::LeafStatistics<'_>,
            _: rtdb_storage_encoding::id::StatsSeed,
            _: &Arc<MemoryBudget>,
        ) -> Result<bool> {
            Ok(true)
        }
        fn sorted_iid_probe(&self, _: &[rtdb_plan::Field], _: bool, _: Iid) -> Option<impl crate::IidProbe> {
            Option::<DummyProbe>::None
        }
    }
    struct DummyFilter(rtdb_plan::Schema);
    impl crate::PartitionFilter for DummyFilter {
        fn schema(&self) -> &rtdb_plan::Schema { &self.0 }
        fn text_predicate(&self) -> Option<&crate::TextPredicate> { None }
    }
    #[derive(Clone)]
    struct DummyEval(Arc<MemoryBudget>);
    impl rtdb_columnar::BatchWork for DummyEval {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }
    #[async_trait]
    impl ScanEvaluator for DummyEval {
        type Narrowing = DummyNarrowing;
        type Filter = DummyFilter;
        fn zone(&self) -> rtdb_storage_encoding::zone::ZoneId { rtdb_storage_encoding::zone::ZoneId::utc() }
        async fn evaluate_constant(&self, _: &rtdb_plan::Expr) -> Result<Value> { Ok(Value::Null) }
        async fn select_filter(&self, _: &Self::Filter, _: &ColumnBatch) -> Result<rtdb_columnar::PredicateSelection> {
            unreachable!()
        }
        fn cancellation(&self) -> Option<[&tokio_util::sync::CancellationToken; 2]> { None }
    }

    #[test]
    fn bound_merge_refuses_zero_ordered_heads() {
        let memory = MemoryBudget::new(1 << 16);
        let result = BoundMerge::<DummyEval>::new(Vec::new(), VecDeque::new(), Direction::ASC_NULLS_LAST, memory);
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn bound_merge_advances_best_bound_and_maintains_dominance_in_asc_and_desc() {
        let memory = MemoryBudget::new(1 << 20);
        let asc = Direction::ASC_NULLS_LAST;
        let b = |v: i64, iid: Option<u8>| OrderBound::new(OrderKey::Int(i128::from(v)), iid.map(|x| Iid([x; 16])), asc);

        let h1 = Box::new(StubHead::new(vec![(10, Some(b(30, None))), (30, None)], Some(b(10, None)), &memory));
        let h2 = Box::new(StubHead::new(vec![(20, Some(b(25, None))), (25, None)], Some(b(20, None)), &memory));
        let mut merge = BoundMerge::<DummyEval>::new(vec![h1, h2], VecDeque::new(), asc, Arc::clone(&memory)).unwrap();

        assert_eq!(merge.remaining(), Some(b(10, None)));
        let mut emitted = Vec::new();
        while let Some(batch) = merge.next_batch().await.unwrap() {
            let val = match batch.columns[0].value(0).unwrap() { Value::I64(n) => n, other => panic!("{other:?}") };
            emitted.push(val);
            if let Some(rem) = merge.remaining() {
                // Remaining bound must not exceed any future value.
                assert!(asc.compare_key(&rem.key, &OrderKey::Int(30)).is_le());
            }
        }
        assert_eq!(emitted, [10, 20, 25, 30]);
        assert_eq!(merge.remaining(), None);

        let desc = Direction::DESC_NULLS_LAST;
        let db = |v: i64| OrderBound::new(OrderKey::Int(i128::from(v)), None, desc);
        let d1 = Box::new(StubHead::new(vec![(100, Some(db(50))), (50, None)], Some(db(100)), &memory));
        let d2 = Box::new(StubHead::new(vec![(80, None)], Some(db(80)), &memory));
        let mut dmerge = BoundMerge::<DummyEval>::new(vec![d1, d2], VecDeque::new(), desc, memory).unwrap();
        assert_eq!(dmerge.remaining(), Some(db(100)));
        let mut desc_out = Vec::new();
        while let Some(batch) = dmerge.next_batch().await.unwrap() {
            let Value::I64(n) = batch.columns[0].value(0).unwrap() else { panic!() };
            desc_out.push(n);
        }
        assert_eq!(desc_out, [100, 80, 50]);
    }

    #[test]
    fn compare_bounds_treats_unspecified_iid_as_more_competitive_on_key_tie() {
        let dir = Direction::ASC_NULLS_LAST;
        let open = OrderBound::new(OrderKey::Int(5), None, dir);
        let pinned = OrderBound::new(OrderKey::Int(5), Some(Iid([1; 16])), dir);
        assert_eq!(compare_bounds(dir, &open, &pinned), Ordering::Less);
        assert_eq!(compare_bounds(dir, &pinned, &open), Ordering::Greater);
    }
}
