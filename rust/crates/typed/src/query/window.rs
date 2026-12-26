//! Passive partitioned window execution (`deduplicate` and competition `rank`)
//! over admitted relational tuples.
//!
//! Window semantics for admitted relational tuples:
//! - **Partition equality & ordering:** exact relation-IR value equality via
//!   [`compare_values`] with `NULLS LAST` (all `Null` partition keys group
//!   together and sort after non-nulls; cross-scale decimals compare equal;
//!   `Float64` follows binary64 total order `-0 < +0 < +inf < NaN`; text follows
//!   Unicode scalar value order).
//! - **Intra-partition ordering & tie-breaking (`ties: complete_row`):** sorts by
//!   declared `order` terms with `NULLS LAST` in **both** ascending and descending
//!   directions, breaking ties by every column of the window's input row sorted
//!   lexicographically by logical column name, ascending, `NULLS LAST`. When two
//!   rows are `compare_values`-equal yet differ in raw decimal representation
//!   (e.g. `12.5` vs `12.50`), selects the canonically smallest raw representation
//!   deterministically independent of scan order.
//!   An order term refuses a value whose type has no order (a struct, a list, a vector, a point, a geometry). A partition
//!   key admits it, since a partition asks only for equality. So does a tie-break, which has to be fixed and says nothing
//!   of the values.
//! - **Competition `RANK()` & `deduplicate`:** distinct complete rows `(row_i, copies_i)`
//!   within each partition receive 1-based `Int64` rank `1 + sum_{j < i} copies_j`.
//!   `Rank { per_partition_limit: Some(k) }` keeps every copy of every distinct row
//!   with `rank <= k` and evicts dominated rows immediately in `O(k)` state per
//!   partition. `Deduplicate` retains at most 1 canonical representative per partition
//!   (`O(1)` state per partition) and emits `copies = 1`.
//! - **Memory admission:** every partition key, order key, and complete row charges
//!   [`Admission`] with checked arithmetic **before** allocation, releases freed
//!   bytes immediately on replacement or eviction, and releases 100% of operator
//!   bytes on bound refusal or abort.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recharge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
pub(super) use window_step::window_page_size_valid;

use super::{
    equijoin::Fold,
    resumable::SeekColumn,
    tuple_expr::{NoOrder, ScalarError, ScalarExpr, compare_values, compare_written, in_order},
    whole_answer,
};
use crate::{
    errors::{INVALID_PREDICATE, SCALAR_OVERFLOW},
    model::Value,
    ordered_merge::keyset::{absent_last, componentwise},
    planning::{
        PhysicalStrategy, PlanChoice, PlanDomain, PlanReceipt, RejectedCandidate, RejectionReason,
        SelectionBasis,
    },
    read::Admission,
    workspace::{checked_add_bytes, entry_bytes},
};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    mem::size_of,
};

/// Maximum partition expressions one partitioned window may declare.
pub const MAX_WINDOW_PARTITIONS: usize = 8;

/// Maximum intra-partition ordering terms one partitioned window may declare.
pub const MAX_WINDOW_ORDERS: usize = 16;

fn invalid(detail: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_PREDICATE, detail)
}

fn overflow(detail: &'static str) -> Anomaly {
    Anomaly::from_code(SCALAR_OVERFLOW, detail)
}

fn checked_values_bytes(values: &[Value]) -> Result<u64> {
    let mut bytes = size_of::<Vec<Value>>() as u64;
    for value in values {
        bytes = checked_add_bytes(bytes, value.held_bytes() as u64)?;
    }
    Ok(bytes)
}

fn checked_ordered_values_bytes(values: &[OrderedValue]) -> Result<u64> {
    let mut bytes = size_of::<Vec<OrderedValue>>() as u64;
    for value in values {
        let extra = size_of::<OrderedValue>().saturating_sub(size_of::<Value>()) as u64;
        bytes = checked_add_bytes(bytes, value.value().held_bytes() as u64)?;
        bytes = checked_add_bytes(bytes, extra)?;
    }
    Ok(bytes)
}

fn checked_ordered_as_values_bytes(values: &[OrderedValue]) -> Result<u64> {
    let mut bytes = size_of::<Vec<Value>>() as u64;
    for value in values {
        bytes = checked_add_bytes(bytes, value.value().held_bytes() as u64)?;
    }
    Ok(bytes)
}

/// Relation-IR value comparison placing `Null` strictly after every non-null
/// value in **both** ascending and descending directions.
///
/// Non-null pairs delegate exclusively to [`compare_values`] (cross-scale
/// decimal equality, binary64 total order `-0 < +0 < +inf < NaN`, UTF-8 order).
pub fn window_nulls_last(a: &Value, b: &Value, descending: bool) -> Ordering {
    absent_last(a.is_null(), b.is_null(), || if descending { compare_values(b, a) } else { compare_values(a, b) })
}

/// Compare two equal-length keys componentwise in ascending `NULLS LAST` order
/// using [`window_nulls_last`].
pub fn compare_window_keys(a: &[Value], b: &[Value]) -> Ordering {
    componentwise(a, b, |left, right| window_nulls_last(left, right, false))
}

/// Deterministic raw tie-break for `compare_values`-equal values that differ
/// only in wire/decimal representation (for example `Decimal(12.5)` vs
/// `Decimal(12.50)`), ensuring canonical representative selection never depends
/// on physical scan order.
fn compare_raw_representation(a: &[Value], b: &[Value]) -> Ordering {
    componentwise(a, b, compare_written)
}

/// Window operation (`ties: complete_row`).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowOp {
    /// Emit exactly one canonical representative (`copies = 1`) per non-empty partition.
    Deduplicate,
    /// Compute 1-based competition `RANK()` within each partition (`ties: complete_row`).
    /// When `per_partition_limit` is `Some(k)` (`k >= 1`), retain every copy of every
    /// distinct complete row with `rank <= k`.
    Rank { per_partition_limit: Option<u32> },
}

/// One intra-partition ordering term of a partitioned window.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowOrder<C> {
    pub expr: ScalarExpr<C>,
    pub descending: bool,
}

/// Complete specification of a partitioned window evaluation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WindowSpec<C> {
    /// Partition key expressions (`0..=MAX_WINDOW_PARTITIONS`). Empty means one global partition.
    pub partition: Vec<ScalarExpr<C>>,
    /// Intra-partition ordering expressions (`0..=MAX_WINDOW_ORDERS`).
    pub order: Vec<WindowOrder<C>>,
    /// Logical column names of the window's input row in wire/output order.
    /// Complete-row tie-breaking sorts column indices lexicographically by logical name
    /// (ascending, `NULLS LAST`), guaranteeing projection-timing independence from wire order.
    pub output_names: Vec<String>,
    pub op: WindowOp,
    /// Maximum total emitted rows (sum of `copies` across all surviving entries). Must be `>= 1`.
    pub max_output_rows: usize,
}

impl<C> WindowSpec<C> {
    /// Validate arity caps, scalar expressions, column names, and positive row bounds.
    pub fn check(&self) -> Result<()> {
        let rank_limit = match self.op {
            WindowOp::Rank { per_partition_limit } => per_partition_limit,
            WindowOp::Deduplicate => None,
        };
        match window_step::window_spec_verdict(
            self.partition.len(), self.order.len(), self.output_names.len(),
            self.max_output_rows, rank_limit, MAX_WINDOW_PARTITIONS, MAX_WINDOW_ORDERS,
        ) {
            window_step::WindowSpecVerdict::Valid => {}
            window_step::WindowSpecVerdict::TooManyPartitions => {
                return Err(invalid("A partitioned window names at most 8 partition keys"));
            }
            window_step::WindowSpecVerdict::TooManyOrders => {
                return Err(invalid("A partitioned window names at most 16 order terms"));
            }
            window_step::WindowSpecVerdict::EmptyOutputNames => {
                return Err(invalid("A partitioned window requires at least one input column"));
            }
            window_step::WindowSpecVerdict::ZeroMaxOutputRows => {
                return Err(invalid("A partitioned window requires a positive output row bound"));
            }
            window_step::WindowSpecVerdict::ZeroRankLimit => {
                return Err(invalid("A partitioned rank limit must be at least 1"));
            }
        }
        self.check_names_and_exprs()
    }

    fn check_names_and_exprs(&self) -> Result<()> {
        let mut seen = BTreeSet::new();
        for name in &self.output_names {
            if name.is_empty() || !seen.insert(name.as_str()) {
                return Err(invalid("Window input column names must be non-empty and unique"));
            }
        }
        for expr in &self.partition {
            expr.check().map_err(ScalarError::into_anomaly)?;
        }
        for term in &self.order {
            term.expr.check().map_err(ScalarError::into_anomaly)?;
        }
        Ok(())
    }

    fn tie_break_order(&self) -> Vec<usize> {
        let mut indices: Vec<usize> = (0..self.output_names.len()).collect();
        indices.sort_by_key(|&at| self.output_names.get(at));
        indices
    }
}

/// Partition key ordered componentwise under [`compare_window_keys`] (`NULLS LAST`).
#[derive(Clone, Debug)]
struct PartitionKey(Vec<Value>);

impl PartialEq for PartitionKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for PartitionKey {}

impl PartialOrd for PartitionKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for PartitionKey {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_window_keys(&self.0, &other.0)
    }
}

/// One intra-partition order value tagged with its direction so [`RankKey`]
/// implements [`Ord`] without duplicating direction metadata per entry.
#[derive(Clone, Debug)]
enum OrderedValue {
    Asc(Value),
    Desc(Value),
}

impl OrderedValue {
    fn new(value: Value, descending: bool) -> Self {
        if descending { Self::Desc(value) } else { Self::Asc(value) }
    }

    fn value(&self) -> &Value {
        match self {
            Self::Asc(value) | Self::Desc(value) => value,
        }
    }

    fn into_value(self) -> Value {
        match self {
            Self::Asc(value) | Self::Desc(value) => value,
        }
    }

    fn is_descending(&self) -> bool {
        matches!(self, Self::Desc(_))
    }
}

impl PartialEq for OrderedValue {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for OrderedValue {}

impl PartialOrd for OrderedValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedValue {
    fn cmp(&self, other: &Self) -> Ordering {
        window_nulls_last(self.value(), other.value(), self.is_descending())
    }
}

/// Intra-partition sort key: declared `order` values followed by the complete
/// input row already permuted into lexicographical column-name order
/// (`tie_break_order`), avoiding duplicate storage of row values.
#[derive(Clone, Debug)]
struct RankKey {
    order: Vec<OrderedValue>,
    tie_row: Vec<Value>,
}

impl RankKey {
    fn checked_bytes(&self) -> Result<u64> {
        let base = size_of::<Self>() as u64;
        let order_bytes = checked_ordered_values_bytes(&self.order)?;
        let row_bytes = checked_values_bytes(&self.tie_row)?;
        checked_add_bytes(checked_add_bytes(base, order_bytes)?, row_bytes)
    }
}

impl PartialEq for RankKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for RankKey {}

impl PartialOrd for RankKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.order
            .iter()
            .zip(&other.order)
            .map(|(a, b)| a.cmp(b))
            .find(|ordering| ordering.is_ne())
            .unwrap_or_else(|| {
                self.order
                    .len()
                    .cmp(&other.order.len())
                    .then_with(|| compare_window_keys(&self.tie_row, &other.tie_row))
            })
    }
}

#[derive(Clone, Debug)]
struct RankedSlot {
    copies: u64,
    entry_bytes: u64,
}

#[derive(Debug)]
enum PartitionBucket {
    /// At most one canonical representative for `WindowOp::Deduplicate`.
    Deduplicate { best: RankKey, best_bytes: u64 },
    /// Ordered distinct complete rows for `WindowOp::Rank`, with exact running
    /// multiplicity sum across all currently kept entries in this partition.
    Rank { entries: BTreeMap<RankKey, RankedSlot>, kept_copies: u64 },
}

/// One finished distinct output entry emitted by [`PartitionWindow`] / [`WindowedRows`].
#[derive(Clone, Debug, PartialEq)]
pub struct WindowEntry {
    /// Partition key values in declared partition order.
    pub partition_key: Vec<Value>,
    /// Intra-partition order values in declared order-term order.
    pub order_key: Vec<Value>,
    /// Output row column values in `spec.output_names` order.
    pub row: Vec<Value>,
    /// Exact multiplicity (`1` for `Deduplicate`; `>= 1` for `Rank`).
    pub copies: u64,
    /// 1-based competition rank within `partition_key` (`1` for `Deduplicate`).
    pub rank: i64,
}

impl WindowEntry {
    /// Canonical keyset position uniquely identifying this entry inside [`WindowedRows`].
    pub fn cursor(&self) -> WindowCursor {
        WindowCursor {
            partition_key: self.partition_key.clone(),
            order_key: self.order_key.clone(),
            row: self.row.clone(),
        }
    }

    /// Exact checked in-memory byte footprint of this entry.
    pub fn checked_bytes(&self) -> Result<u64> {
        let base = size_of::<Self>() as u64;
        let p = checked_values_bytes(&self.partition_key)?;
        let o = checked_values_bytes(&self.order_key)?;
        let r = checked_values_bytes(&self.row)?;
        checked_add_bytes(checked_add_bytes(checked_add_bytes(base, p)?, o)?, r)
    }
}

/// Canonical keyset position uniquely identifying one emitted [`WindowEntry`]
/// even when multiple distinct rows share the same intra-partition order values.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WindowCursor {
    pub partition_key: Vec<Value>,
    pub order_key: Vec<Value>,
    pub row: Vec<Value>,
}

/// One borrowed page slice of [`WindowedRows`].
#[derive(Clone, Debug, PartialEq)]
pub struct WindowSlice<'a> {
    pub entries: &'a [WindowEntry],
    /// Keyset cursor of the last emitted entry while later entries remain.
    pub resume: Option<WindowCursor>,
}

/// Immutable, validated, canonically ordered result of folding one partition
/// or all partitions through [`PartitionWindow`].
///
/// Order: `partition_key` asc (`NULLS LAST`), then `window.order` (`NULLS LAST`
/// in both directions), then complete input row in lexicographical logical
/// column-name order asc (`NULLS LAST`).
#[derive(Clone, Debug, PartialEq)]
pub struct WindowedRows {
    entries: Vec<WindowEntry>,
    partition_arity: usize,
    order_descending: Vec<bool>,
    tie_break_order: Vec<usize>,
    total_rows: u64,
    retained_bytes: u64,
}

impl WindowedRows {
    pub fn entries(&self) -> &[WindowEntry] {
        &self.entries
    }

    pub fn into_entries(self) -> Vec<WindowEntry> {
        self.entries
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Exact total logical rows (`sum(entry.copies)`) represented by this answer.
    pub fn total_rows(&self) -> u64 {
        self.total_rows
    }

    /// Exact checked heap footprint of this immutable answer, for [`Admission`] accounting.
    pub fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    #[allow(clippy::indexing_slicing, reason = "`page` checked the width of the cursor, and every entry has the width of the order.")]
    fn compare_entry_to_cursor(&self, entry: &WindowEntry, cursor: &WindowCursor) -> Ordering {
        compare_window_keys(&entry.partition_key, &cursor.partition_key)
            .then_with(|| {
                entry
                    .order_key
                    .iter()
                    .zip(&cursor.order_key)
                    .zip(&self.order_descending)
                    .map(|((a, b), &desc)| window_nulls_last(a, b, desc))
                    .find(|ordering| ordering.is_ne())
                    .unwrap_or_else(|| entry.order_key.len().cmp(&cursor.order_key.len()))
            })
            .then_with(|| {
                self.tie_break_order
                    .iter()
                    .map(|&idx| window_nulls_last(&entry.row[idx], &cursor.row[idx], false))
                    .find(|ordering| ordering.is_ne())
                    .unwrap_or(Ordering::Equal)
            })
    }

    /// Slice up to `size` distinct entries strictly after `after` (or from the
    /// start when `after` is `None`). An `after` cursor absent from the ordered
    /// entries refuses cleanly as a stale continuation.
    #[allow(clippy::indexing_slicing, reason = "positioned_page proves the range and the cursor index in bounds.")]
    pub fn page(&self, after: Option<&WindowCursor>, size: usize) -> Result<WindowSlice<'_>> {
        if !window_page_size_valid(size) {
            return Err(invalid("A window page holds at least one entry"));
        }
        let from = self.page_position(after);
        let (start, end, cursor) = whole_answer::positioned_page(self.entries.len(), from, size)
            .ok_or_else(|| invalid("Stale window continuation"))?;
        let entries = &self.entries[start..end];
        let resume = cursor.map(|at| self.entries[at].cursor());
        Ok(WindowSlice { entries, resume })
    }

    fn page_position(&self, after: Option<&WindowCursor>) -> whole_answer::Position {
        use whole_answer::Position;
        let Some(cursor) = after else { return Position::First; };
        if !window_step::window_cursor_widths_match(
            cursor.partition_key.len(), self.partition_arity,
            cursor.order_key.len(), self.order_descending.len(),
            cursor.row.len(), self.tie_break_order.len(),
        ) {
            return Position::After(None);
        }
        let found = self.entries.binary_search_by(|entry| self.compare_entry_to_cursor(entry, cursor));
        Position::After(found.ok())
    }
}

/// Bounded stateful operator executing partitioned `Deduplicate`, bounded
/// `Rank { per_partition_limit: Some(k) }`, or full `Rank { per_partition_limit: None }`
/// over admitted tuples.
///
/// Every allocation charges [`Admission`] via checked arithmetic **before**
/// storing data, immediately releases bytes freed by representative replacement
/// or rank-`k` eviction, and leaves zero leaked charges on refusal, abort, or reset.
#[derive(Debug)]
pub struct PartitionWindow<C> {
    spec: WindowSpec<C>,
    tie_break_order: Vec<usize>,
    partitions: BTreeMap<PartitionKey, PartitionBucket>,
    /// Running total rows for monotonic unbounded `Rank` bound checks.
    unbounded_total_rows: u64,
    /// Exact bytes currently charged to the caller's [`Admission`].
    held: u64,
}

impl<C> PartitionWindow<C> {
    pub fn new(spec: WindowSpec<C>) -> Result<Self> {
        spec.check()?;
        let tie_break_order = spec.tie_break_order();
        Ok(Self {
            spec,
            tie_break_order,
            partitions: BTreeMap::new(),
            unbounded_total_rows: 0,
            held: 0,
        })
    }

    pub fn spec(&self) -> &WindowSpec<C> {
        &self.spec
    }

    /// Bytes currently charged by this operator to [`Admission`].
    pub fn held_bytes(&self) -> u64 {
        self.held
    }

    /// Distinct partitions currently held in memory.
    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    /// Release all retained partition state and return 100% of charged bytes
    /// to `admission` so this operator can be reused for the next streamed partition.
    pub fn reset(&mut self, admission: &mut impl Admission) {
        self.partitions.clear();
        self.unbounded_total_rows = 0;
        let held = self.held;
        self.held = 0;
        if held > 0 {
            admission.release(held);
        }
    }

    /// Explicitly abort and release 100% of held bytes on `admission`.
    pub fn abort(mut self, admission: &mut impl Admission) {
        self.reset(admission);
    }

    fn charge_delta(&mut self, admission: &mut impl Admission, delta: u64) -> Result<()> {
        if delta > 0 {
            let next = checked_add_bytes(self.held, delta)?;
            admission.charge(delta)?;
            self.held = next;
        }
        Ok(())
    }

    fn release_delta(&mut self, admission: &mut impl Admission, delta: u64) {
        let (actual, next_held) = window_step::window_release_clamped(delta, self.held);
        if actual > 0 {
            self.held = next_held;
            admission.release(actual);
        }
    }

    /// Fold one admitted input row (with multiplicity `copies`, where `copies == 0`
    /// is a no-op) into its partition.
    ///
    /// Returns `Ok(Fold::OverBound)` without charging past the bound whenever the
    /// final emitted row count is provably guaranteed to exceed `spec.max_output_rows`.
    /// Returns `Err` on scalar evaluation failure or [`Admission`] exhaustion without
    /// leaking any failed byte charge.
    pub fn push<F>(
        &mut self,
        row_values: Vec<Value>,
        copies: u64,
        eval_scalar: F,
        admission: &mut impl Admission,
    ) -> Result<Fold<()>>
    where
        F: Fn(&ScalarExpr<C>) -> std::result::Result<Value, ScalarError>,
    {
        if !window_step::window_input_row_width_valid(row_values.len(), self.spec.output_names.len()) {
            return Err(invalid("Window input row does not match declared column width"));
        }
        if copies == 0 {
            return Ok(Fold::Folded(()));
        }
        let (partition_key, order_values) = self.eval_row_keys(&eval_scalar)?;
        let tie_row = permute_tie_row(row_values, &self.tie_break_order)?;
        let rank_key = RankKey { order: order_values, tie_row };
        match self.spec.op {
            WindowOp::Deduplicate => self.push_deduplicate(partition_key, rank_key, admission),
            WindowOp::Rank { per_partition_limit } => {
                self.push_rank(partition_key, rank_key, copies, per_partition_limit, admission)
            },
        }
    }

    fn eval_row_keys<F>(&self, eval_scalar: &F) -> Result<(PartitionKey, Vec<OrderedValue>)>
    where
        F: Fn(&ScalarExpr<C>) -> std::result::Result<Value, ScalarError>,
    {
        let mut partition_values = Vec::with_capacity(self.spec.partition.len());
        for expr in &self.spec.partition {
            partition_values.push(eval_scalar(expr).map_err(ScalarError::into_anomaly)?);
        }
        let mut order_values = Vec::with_capacity(self.spec.order.len());
        for term in &self.spec.order {
            let value = eval_scalar(&term.expr).map_err(ScalarError::into_anomaly)?;
            in_order(&value).map_err(NoOrder::into_anomaly)?;
            order_values.push(OrderedValue::new(value, term.descending));
        }
        Ok((PartitionKey(partition_values), order_values))
    }

    fn push_deduplicate(
        &mut self,
        partition_key: PartitionKey,
        rank_key: RankKey,
        admission: &mut impl Admission,
    ) -> Result<Fold<()>> {
        if self.partitions.contains_key(&partition_key) {
            return self.update_deduplicate_partition(&partition_key, rank_key, admission);
        }
        // New partition: each non-empty partition emits exactly 1 row.
        if window_step::window_partition_limit_reached(self.partitions.len(), self.spec.max_output_rows) {
            return Ok(Fold::OverBound);
        }
        let best_bytes = rank_key.checked_bytes()?;
        let total_charge = partition_charge_bytes(&partition_key, best_bytes)?;
        self.charge_delta(admission, total_charge)?;
        self.partitions.insert(
            partition_key,
            PartitionBucket::Deduplicate { best: rank_key, best_bytes },
        );
        Ok(Fold::Folded(()))
    }

    fn update_deduplicate_partition(
        &mut self,
        partition_key: &PartitionKey,
        rank_key: RankKey,
        admission: &mut impl Admission,
    ) -> Result<Fold<()>> {
        let Some(PartitionBucket::Deduplicate { best, best_bytes }) = self.partitions.get_mut(partition_key) else {
            return Err(invalid("Corrupt partition bucket variant"));
        };
        if !should_replace_deduplicate(&rank_key, best) {
            return Ok(Fold::Folded(()));
        }
        let new_bytes = rank_key.checked_bytes()?;
        let recharge::Recharge { charged, released } = recharge::recharge(*best_bytes, new_bytes);
        if charged > 0 {
            let next_held = checked_add_bytes(self.held, charged)?;
            admission.charge(charged)?;
            self.held = next_held;
        }
        *best = rank_key;
        *best_bytes = new_bytes;
        self.release_delta(admission, released);
        Ok(Fold::Folded(()))
    }

    fn push_rank(
        &mut self,
        partition_key: PartitionKey,
        rank_key: RankKey,
        copies: u64,
        per_partition_limit: Option<u32>,
        admission: &mut impl Admission,
    ) -> Result<Fold<()>> {
        // For unbounded Rank, total emitted rows grows monotonically on every push.
        if per_partition_limit.is_none() {
            match window_step::window_row_total_step(self.unbounded_total_rows, copies, self.spec.max_output_rows) {
                window_step::RowTotalOutcome::WithinBound(_) => {}
                window_step::RowTotalOutcome::OverBound => return Ok(Fold::OverBound),
                window_step::RowTotalOutcome::Overflow => return Err(overflow("Window output row count overflowed")),
            }
        }
        if !self.partitions.contains_key(&partition_key) {
            return self.insert_new_rank_partition(partition_key, rank_key, copies, per_partition_limit, admission);
        }
        self.update_existing_rank_partition(&partition_key, rank_key, copies, per_partition_limit, admission)
    }

    fn insert_new_rank_partition(
        &mut self,
        partition_key: PartitionKey,
        rank_key: RankKey,
        copies: u64,
        per_partition_limit: Option<u32>,
        admission: &mut impl Admission,
    ) -> Result<Fold<()>> {
        if window_step::window_partition_limit_reached(self.partitions.len(), self.spec.max_output_rows) {
            return Ok(Fold::OverBound);
        }
        let slot_bytes = rank_slot_bytes(&rank_key)?;
        let total_charge = partition_charge_bytes(&partition_key, slot_bytes)?;
        self.charge_delta(admission, total_charge)?;
        let mut entries = BTreeMap::new();
        entries.insert(rank_key, RankedSlot { copies, entry_bytes: slot_bytes });
        self.partitions.insert(partition_key, PartitionBucket::Rank { entries, kept_copies: copies });
        if per_partition_limit.is_none() {
            self.unbounded_total_rows += copies;
        }
        Ok(Fold::Folded(()))
    }

    fn update_existing_rank_partition(
        &mut self,
        partition_key: &PartitionKey,
        rank_key: RankKey,
        copies: u64,
        per_partition_limit: Option<u32>,
        admission: &mut impl Admission,
    ) -> Result<Fold<()>> {
        let Some(PartitionBucket::Rank { entries, kept_copies }) = self.partitions.get_mut(partition_key) else {
            return Err(invalid("Corrupt partition bucket variant"));
        };
        if rank_key_is_dominated(*kept_copies, per_partition_limit, entries, &rank_key) {
            return Ok(Fold::Folded(()));
        }
        let mut freed_bytes = if entries.contains_key(&rank_key) {
            update_matching_rank_entry(entries, kept_copies, rank_key, copies, &mut self.held, admission)?
        } else {
            insert_distinct_rank_entry(entries, kept_copies, rank_key, copies, &mut self.held, admission)?
        };
        freed_bytes = freed_bytes.saturating_add(evict_dominated_rank_entries(entries, kept_copies, per_partition_limit));
        if per_partition_limit.is_none() {
            self.unbounded_total_rows += copies;
        }
        if freed_bytes > 0 {
            self.release_delta(admission, freed_bytes);
        }
        Ok(Fold::Folded(()))
    }

    /// Finalize all partitions in canonical total order, verify `total_rows <= max_output_rows`,
    /// and settle `admission` to exact `windowed.retained_bytes()`.
    ///
    /// On `Fold::OverBound` or any refusal, releases 100% of bytes held by this operator.
    pub fn finish(mut self, admission: &mut impl Admission) -> Result<Fold<WindowedRows>> {
        let (total_rows, entry_count) = match self.validate_finish_totals() {
            Ok(Fold::Folded(counts)) => counts,
            Ok(Fold::OverBound) => { self.reset(admission); return Ok(Fold::OverBound); }
            Err(err) => { self.reset(admission); return Err(err); }
        };
        let order_descending: Vec<bool> = self.spec.order.iter().map(|t| t.descending).collect();
        let final_bytes = match self.compute_finish_bytes(entry_count, &order_descending) {
            Ok(bytes) => bytes,
            Err(err) => { self.reset(admission); return Err(err); }
        };
        let (to_charge, _) = window_step::window_finish_settlement(self.held, final_bytes);
        if let Err(err) = self.charge_delta(admission, to_charge) {
            self.reset(admission);
            return Err(err);
        }
        let entries = self.emit_window_entries(entry_count)?;
        let (_, to_release) = window_step::window_finish_settlement(self.held, final_bytes);
        self.release_delta(admission, to_release);
        Ok(Fold::Folded(WindowedRows {
            entries,
            partition_arity: self.spec.partition.len(),
            order_descending,
            tie_break_order: self.tie_break_order,
            total_rows,
            retained_bytes: final_bytes,
        }))
    }

    fn validate_finish_totals(&self) -> Result<Fold<(u64, usize)>> {
        let mut total_rows = 0u64;
        let mut entry_count = 0usize;
        for bucket in self.partitions.values() {
            let add_rows = match bucket {
                PartitionBucket::Deduplicate { .. } => { entry_count += 1; 1u64 }
                PartitionBucket::Rank { entries, kept_copies } => { entry_count += entries.len(); *kept_copies }
            };
            match window_step::window_row_total_step(total_rows, add_rows, self.spec.max_output_rows) {
                window_step::RowTotalOutcome::WithinBound(next) => total_rows = next,
                window_step::RowTotalOutcome::OverBound => return Ok(Fold::OverBound),
                window_step::RowTotalOutcome::Overflow => return Err(overflow("Window output row count overflowed")),
            }
        }
        if !window_step::window_total_fits_i64(total_rows) {
            return Err(overflow("Competition rank overflowed Int64"));
        }
        Ok(Fold::Folded((total_rows, entry_count)))
    }

    fn compute_finish_bytes(&self, entry_count: usize, order_descending: &[bool]) -> Result<u64> {
        let mut final_bytes = finish_header_bytes(entry_count, order_descending.len(), self.tie_break_order.len())?;
        for (partition_key, bucket) in &self.partitions {
            let p_bytes = checked_values_bytes(&partition_key.0)?;
            final_bytes = checked_add_bytes(final_bytes, bucket_finish_bytes(bucket, p_bytes)?)?;
        }
        Ok(final_bytes)
    }

    fn emit_window_entries(&mut self, entry_count: usize) -> Result<Vec<WindowEntry>> {
        let width = self.spec.output_names.len();
        let mut out = Vec::with_capacity(entry_count);
        for (partition_key, bucket) in std::mem::take(&mut self.partitions) {
            match bucket {
                PartitionBucket::Deduplicate { best, .. } => {
                    let row = unpermute_row(best.tie_row, &self.tie_break_order, width);
                    let order_key = best.order.into_iter().map(OrderedValue::into_value).collect();
                    out.push(WindowEntry { partition_key: partition_key.0, order_key, row, copies: 1, rank: 1 });
                }
                PartitionBucket::Rank { entries, .. } => {
                    emit_rank_partition_entries(partition_key.0, entries, &self.tie_break_order, width, &mut out)?;
                }
            }
        }
        Ok(out)
    }
}

fn permute_tie_row(row_values: Vec<Value>, tie_break_order: &[usize]) -> Result<Vec<Value>> {
    let mut slots: Vec<Option<Value>> = row_values.into_iter().map(Some).collect();
    let mut tie_row = Vec::with_capacity(tie_break_order.len());
    for &idx in tie_break_order {
        tie_row.push(slots.get_mut(idx).and_then(Option::take)
            .ok_or_else(|| invalid("Window input row does not match declared column width"))?);
    }
    Ok(tie_row)
}

fn should_replace_deduplicate(incoming: &RankKey, best: &RankKey) -> bool {
    match incoming.cmp(best) {
        Ordering::Less => true,
        Ordering::Equal => compare_raw_representation(&incoming.tie_row, &best.tie_row) == Ordering::Less,
        Ordering::Greater => false,
    }
}

fn partition_charge_bytes(partition_key: &PartitionKey, payload_bytes: u64) -> Result<u64> {
    let partition_bytes = checked_add_bytes(
        entry_bytes::<PartitionKey, PartitionBucket>() as u64,
        checked_values_bytes(&partition_key.0)?,
    )?;
    checked_add_bytes(partition_bytes, payload_bytes)
}

fn rank_slot_bytes(rank_key: &RankKey) -> Result<u64> {
    checked_add_bytes(entry_bytes::<RankKey, RankedSlot>() as u64, rank_key.checked_bytes()?)
}

fn rank_key_is_dominated(
    kept_copies: u64,
    per_partition_limit: Option<u32>,
    entries: &BTreeMap<RankKey, RankedSlot>,
    rank_key: &RankKey,
) -> bool {
    whole_answer::full(kept_copies, per_partition_limit)
        && entries.last_key_value().is_some_and(|(last_key, _)| rank_key.cmp(last_key) == Ordering::Greater)
}

fn update_matching_rank_entry(
    entries: &mut BTreeMap<RankKey, RankedSlot>,
    kept_copies: &mut u64,
    rank_key: RankKey,
    copies: u64,
    held: &mut u64,
    admission: &mut impl Admission,
) -> Result<u64> {
    let Some((existing_key, existing_slot)) = entries.get_key_value(&rank_key) else {
        return Err(invalid("Corrupt rank partition lookup"));
    };
    let next_copies = window_step::window_checked_add_copies(existing_slot.copies, copies)
        .ok_or_else(|| overflow("Window peer multiplicity overflowed"))?;
    let next_kept = window_step::window_checked_add_copies(*kept_copies, copies)
        .ok_or_else(|| overflow("Window partition row count overflowed"))?;
    let prefer_incoming = compare_raw_representation(&rank_key.tie_row, &existing_key.tie_row) == Ordering::Less;
    let old_slot_bytes = existing_slot.entry_bytes;
    let freed = if prefer_incoming {
        replace_canonical_rank_entry(entries, rank_key, next_copies, old_slot_bytes, held, admission)?
    } else {
        if let Some(slot) = entries.get_mut(&rank_key) { slot.copies = next_copies; }
        0
    };
    *kept_copies = next_kept;
    Ok(freed)
}

fn replace_canonical_rank_entry(
    entries: &mut BTreeMap<RankKey, RankedSlot>,
    rank_key: RankKey,
    next_copies: u64,
    old_slot_bytes: u64,
    held: &mut u64,
    admission: &mut impl Admission,
) -> Result<u64> {
    let new_slot_bytes = rank_slot_bytes(&rank_key)?;
    let recharge::Recharge { charged, released } = recharge::recharge(old_slot_bytes, new_slot_bytes);
    if charged > 0 {
        let next_held = checked_add_bytes(*held, charged)?;
        admission.charge(charged)?;
        *held = next_held;
    }
    entries.remove(&rank_key);
    entries.insert(rank_key, RankedSlot { copies: next_copies, entry_bytes: new_slot_bytes });
    Ok(released)
}

fn insert_distinct_rank_entry(
    entries: &mut BTreeMap<RankKey, RankedSlot>,
    kept_copies: &mut u64,
    rank_key: RankKey,
    copies: u64,
    held: &mut u64,
    admission: &mut impl Admission,
) -> Result<u64> {
    let next_kept = window_step::window_checked_add_copies(*kept_copies, copies)
        .ok_or_else(|| overflow("Window partition row count overflowed"))?;
    let slot_bytes = rank_slot_bytes(&rank_key)?;
    let next_held = checked_add_bytes(*held, slot_bytes)?;
    admission.charge(slot_bytes)?;
    *held = next_held;
    entries.insert(rank_key, RankedSlot { copies, entry_bytes: slot_bytes });
    *kept_copies = next_kept;
    Ok(0)
}

fn evict_dominated_rank_entries(
    entries: &mut BTreeMap<RankKey, RankedSlot>,
    kept_copies: &mut u64,
    per_partition_limit: Option<u32>,
) -> u64 {
    let mut freed = 0u64;
    while let Some(last) = entries.last_entry()
        && whole_answer::last_is_past(*kept_copies, last.get().copies, per_partition_limit)
    {
        let evicted = last.remove();
        *kept_copies -= evicted.copies;
        freed = freed.saturating_add(evicted.entry_bytes);
    }
    freed
}

fn finish_header_bytes(entry_count: usize, order_len: usize, tie_len: usize) -> Result<u64> {
    if entry_count == 0 {
        return Ok(0);
    }
    let meta = checked_add_bytes((order_len * size_of::<bool>()) as u64, (tie_len * size_of::<usize>()) as u64)?;
    checked_add_bytes(size_of::<WindowedRows>() as u64, meta)
}

fn bucket_finish_bytes(bucket: &PartitionBucket, p_bytes: u64) -> Result<u64> {
    match bucket {
        PartitionBucket::Deduplicate { best, .. } => entry_finish_bytes(best, p_bytes),
        PartitionBucket::Rank { entries, .. } => {
            let mut sum = 0u64;
            for key in entries.keys() {
                sum = checked_add_bytes(sum, entry_finish_bytes(key, p_bytes)?)?;
            }
            Ok(sum)
        }
    }
}

fn entry_finish_bytes(key: &RankKey, p_bytes: u64) -> Result<u64> {
    let row_bytes = checked_values_bytes(&key.tie_row)?;
    let ord_bytes = checked_ordered_as_values_bytes(&key.order)?;
    checked_add_bytes(
        checked_add_bytes(size_of::<WindowEntry>() as u64, p_bytes)?,
        checked_add_bytes(ord_bytes, row_bytes)?,
    )
}

fn emit_rank_partition_entries(
    partition_key: Vec<Value>,
    entries: BTreeMap<RankKey, RankedSlot>,
    tie_break_order: &[usize],
    width: usize,
    out: &mut Vec<WindowEntry>,
) -> Result<()> {
    let mut seen_in_partition = 0u64;
    let total_in_partition = entries.len();
    let mut pk = Some(partition_key);
    for (idx, (key, slot)) in entries.into_iter().enumerate() {
        let (rank, seen) = whole_answer::ranked(seen_in_partition, slot.copies)
            .ok_or_else(|| overflow("Competition rank overflowed Int64"))?;
        seen_in_partition = seen;
        let row = unpermute_row(key.tie_row, tie_break_order, width);
        let order_key = key.order.into_iter().map(OrderedValue::into_value).collect();
        let entry_pk = take_or_clone_pk(&mut pk, idx, total_in_partition);
        out.push(WindowEntry { partition_key: entry_pk, order_key, row, copies: slot.copies, rank });
    }
    Ok(())
}

fn take_or_clone_pk(pk: &mut Option<Vec<Value>>, idx: usize, total: usize) -> Vec<Value> {
    if window_step::window_is_last_partition_entry(idx, total) {
        pk.take().unwrap_or_default()
    } else {
        pk.as_ref().cloned().unwrap_or_default()
    }
}

#[allow(clippy::indexing_slicing, reason = "The order is a permutation of the columns, and `width` is their count.")]
fn unpermute_row(tie_row: Vec<Value>, tie_break_order: &[usize], width: usize) -> Vec<Value> {
    let mut row = vec![Value::Null; width];
    for (&out_idx, value) in tie_break_order.iter().zip(tie_row) {
        row[out_idx] = value;
    }
    row
}

/// Declarative inputs for choosing between partition-streaming index walks,
/// bounded per-partition top-k/deduplicate folding, and full materialized sorting.
#[derive(Clone, Copy, Debug)]
pub struct WindowSeekInputs<'a> {
    /// Leading free base index column(s) after fixed equality prefix.
    pub index_fields: &'a [SeekColumn],
    /// Direct raw column name on base relation 0 if `partition[0]` is a bare base
    /// column reference; `None` if `partition` is empty, computed, or from a joined/intermediate side.
    pub lead_partition_field: Option<&'a str>,
    pub op: WindowOp,
    pub has_any_of: bool,
    pub lead_excludes_null: bool,
    /// True iff caller semantics require checking `total_rows <= limit` before returning page 1.
    pub require_eager_bound_check: bool,
    /// True iff any post-join predicate, window partition/order/output expression,
    /// or join key / ON predicate can raise a runtime scalar error on a later
    /// partition, requiring a complete fold before emitting page 1.
    pub has_fallible_eval: bool,
    /// True iff query algebra admits stateless ordered seeking (`can_use_ordered_seek().is_ok()`).
    pub ordered_seek_allowed: bool,
}

/// Physical execution strategy selected for a partitioned window.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WindowSeekPlan {
    /// Stream base relation 0 partition by partition over its leading free index
    /// column `field`, resetting [`PartitionWindow`] at every partition boundary
    /// (`SeekPhase::NonNull` then `SeekPhase::Null` when `null_phase_after`).
    StreamingIndex { field: String, null_phase_after: bool },
    /// Fold all partitions using bounded per-partition state (`Deduplicate` O(1)
    /// per partition, or `Rank { per_partition_limit: Some(k) }` O(k) per partition).
    TopKPerPartition,
    /// Fold all partitions with full bounded materialization (`Rank { per_partition_limit: None }`).
    MaterializedSort,
}

/// Choose the physical strategy for a partitioned window purely from declarations,
/// returning both the chosen [`WindowSeekPlan`] and its closed disclosure-safe
/// [`PlanReceipt`] under [`PlanDomain::Window`].
pub fn plan_window_with_receipt(inputs: WindowSeekInputs<'_>) -> PlanChoice<WindowSeekPlan> {
    let (fallback_plan, fallback_strategy) = window_fallback_strategy(inputs.op);
    let lead = inputs.index_fields.first();
    let decision = window_step::window_seek_decision(
        inputs.ordered_seek_allowed,
        inputs.lead_partition_field.is_some(),
        inputs.has_any_of,
        inputs.has_fallible_eval,
        inputs.require_eager_bound_check,
        lead.is_some(),
        lead.is_some_and(|col| col.order_preserving),
        lead.zip(inputs.lead_partition_field).is_some_and(|(col, name)| col.field == name),
        lead.is_some_and(|col| col.nullable),
        inputs.lead_excludes_null,
    );
    build_window_plan_choice(decision, lead, fallback_plan, fallback_strategy)
}

fn window_fallback_strategy(op: WindowOp) -> (WindowSeekPlan, PhysicalStrategy) {
    let is_dedup = matches!(op, WindowOp::Deduplicate);
    let has_limit = matches!(op, WindowOp::Rank { per_partition_limit: Some(_) });
    match window_step::window_fallback_kind(is_dedup, has_limit) {
        window_step::WindowFallbackKind::TopKPerPartition => {
            (WindowSeekPlan::TopKPerPartition, PhysicalStrategy::WindowTopKPerPartition)
        }
        window_step::WindowFallbackKind::MaterializedSort => {
            (WindowSeekPlan::MaterializedSort, PhysicalStrategy::WindowMaterializedSort)
        }
    }
}

fn build_window_plan_choice(
    decision: window_step::WindowSeekDecision,
    lead: Option<&SeekColumn>,
    fallback_plan: WindowSeekPlan,
    fallback_strategy: PhysicalStrategy,
) -> PlanChoice<WindowSeekPlan> {
    if let (window_step::WindowSeekDecision::StreamingIndex { null_phase_after }, Some(lead)) = (decision, lead) {
        return PlanChoice {
            plan: WindowSeekPlan::StreamingIndex { field: lead.field.clone(), null_phase_after },
            receipt: PlanReceipt::with_rejected(
                PlanDomain::Window,
                PhysicalStrategy::WindowStreamingIndex,
                SelectionBasis::DeclarativePreference,
                [RejectedCandidate::new(fallback_strategy, RejectionReason::HigherEstimatedCost)],
            ),
        };
    }
    PlanChoice {
        plan: fallback_plan,
        receipt: PlanReceipt::with_rejected(
            PlanDomain::Window,
            fallback_strategy,
            SelectionBasis::OnlyLegalCandidate,
            [RejectedCandidate::new(PhysicalStrategy::WindowStreamingIndex, window_rejection_reason(decision))],
        ),
    }
}

fn window_rejection_reason(decision: window_step::WindowSeekDecision) -> RejectionReason {
    match decision {
        window_step::WindowSeekDecision::RejectDisclosure => RejectionReason::DisallowedByDisclosure,
        window_step::WindowSeekDecision::RejectShape => RejectionReason::UnsupportedShape,
        window_step::WindowSeekDecision::RejectFallible => RejectionReason::OverflowRequiresCompleteFold,
        window_step::WindowSeekDecision::RejectEagerBound => RejectionReason::EagerBoundCheckRequired,
        window_step::WindowSeekDecision::RejectOrder => RejectionReason::OrderNotSatisfied,
        window_step::WindowSeekDecision::RejectMissingIndex
        | window_step::WindowSeekDecision::StreamingIndex { .. } => RejectionReason::MissingIndex,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        model::F64,
        query::tuple_expr::ScalarOp,
        workspace::Workspace,
    };
    use rtdb_value::error::{BusyKind, Kind};

    fn col(index: usize) -> ScalarExpr<usize> {
        ScalarExpr::Column(index)
    }

    fn lit(value: Value) -> ScalarExpr<usize> {
        ScalarExpr::Literal(value)
    }

    fn apply(op: ScalarOp, args: Vec<ScalarExpr<usize>>) -> ScalarExpr<usize> {
        ScalarExpr::Apply { op, args }
    }

    fn text(s: &str) -> Value {
        Value::Utf8(s.to_owned())
    }

    fn fold_rows(
        spec: WindowSpec<usize>,
        rows: Vec<(Vec<Value>, u64)>,
        workspace: &mut Workspace,
    ) -> Result<Fold<WindowedRows>> {
        let mut op = PartitionWindow::new(spec)?;
        for (row, copies) in rows {
            let eval_ref = row.clone();
            let eval = |expr: &ScalarExpr<usize>| expr.eval(&|idx: &usize| &eval_ref[*idx]);
            match op.push(row, copies, eval, workspace)? {
                Fold::Folded(()) => {},
                Fold::OverBound => {
                    op.abort(workspace);
                    return Ok(Fold::OverBound);
                },
            }
        }
        op.finish(workspace)
    }

    #[test]
    fn a_struct_makes_a_partition_and_breaks_a_tie_but_orders_no_rank() {
        let shown = |n| Value::Struct([("n".to_string(), Value::Int64(n))].into());
        let spec = |partition, order| WindowSpec {
            partition: vec![col(partition)],
            order: vec![WindowOrder { expr: col(order), descending: false }],
            output_names: vec!["s".into(), "n".into()],
            op: WindowOp::Rank { per_partition_limit: None },
            max_output_rows: 8,
        };
        let rows = || vec![(vec![shown(2), Value::Int64(1)], 1), (vec![shown(1), Value::Int64(1)], 1), (vec![shown(1), Value::Int64(0)], 1)];
        for partition in [0, 1] {
            let told = fold_rows(spec(partition, 1), rows(), &mut Workspace::default());
            assert!(matches!(told, Ok(Fold::Folded(_))));
        }
        let refused = fold_rows(spec(1, 0), rows(), &mut Workspace::default()).unwrap_err().to_string();
        assert!(refused.contains("a struct has no order"), "{refused}");
    }

    #[test]
    fn rank_peers_matches_conformance_vector_and_complete_row_ties() {
        // Mirrors `rank-peers.json`: (red, 1), (red, 1), (red, 2), (red, null) -> ranks 1, 1, 3, 4.
        let spec = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["team".into(), "score".into()],
            op: WindowOp::Rank { per_partition_limit: None },
            max_output_rows: 16,
        };
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(done) = fold_rows(
            spec,
            vec![
                (vec![text("red"), Value::Null], 1),
                (vec![text("red"), Value::Int64(1)], 1),
                (vec![text("red"), Value::Int64(2)], 1),
                (vec![text("red"), Value::Int64(1)], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(done.total_rows(), 4);
        assert_eq!(done.entries().len(), 3);
        assert_eq!(done.entries()[0].row, vec![text("red"), Value::Int64(1)]);
        assert_eq!((done.entries()[0].copies, done.entries()[0].rank), (2, 1));
        assert_eq!(done.entries()[1].row, vec![text("red"), Value::Int64(2)]);
        assert_eq!((done.entries()[1].copies, done.entries()[1].rank), (1, 3));
        assert_eq!(done.entries()[2].row, vec![text("red"), Value::Null]);
        assert_eq!((done.entries()[2].copies, done.entries()[2].rank), (1, 4));
        ws.release(done.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn rank_top_k_preserves_peers_at_boundary_and_evicts_dominated_rows() {
        // Partition "red": two identical copies of (red, 1) get rank 1 (both kept for k=1 and k=2);
        // (red, 2) gets rank 3 (evicted when k=2!).
        // Distinct rows tying on score break ties by complete row (`id` asc): ranks 1, 2, NOT both 1.
        let spec_peers = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["team".into(), "score".into()],
            op: WindowOp::Rank { per_partition_limit: Some(2) },
            max_output_rows: 16,
        };
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(done) = fold_rows(
            spec_peers,
            vec![
                (vec![text("red"), Value::Int64(5)], 1),
                (vec![text("red"), Value::Int64(2)], 1),
                (vec![text("red"), Value::Int64(1)], 1),
                (vec![text("red"), Value::Int64(1)], 1),
                (vec![text("red"), Value::Int64(3)], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(done.total_rows(), 2);
        assert_eq!(done.entries().len(), 1);
        assert_eq!((done.entries()[0].copies, done.entries()[0].rank), (2, 1));
        ws.release(done.retained_bytes());
        assert_eq!(ws.charged(), 0);

        // Distinct complete rows tying on `score` break ties by lexicographical column name (`id`).
        // Notice `output_names` puts `score` before `id` — tie-break MUST still order by `id` asc!
        let spec_tie = WindowSpec {
            partition: vec![col(1)],
            order: vec![WindowOrder { expr: col(0), descending: true }],
            output_names: vec!["score".into(), "team".into(), "id".into()],
            op: WindowOp::Rank { per_partition_limit: Some(2) },
            max_output_rows: 16,
        };
        let Fold::Folded(tied) = fold_rows(
            spec_tie,
            vec![
                (vec![Value::Int64(10), text("red"), text("c")], 1),
                (vec![Value::Int64(10), text("red"), text("a")], 1),
                (vec![Value::Int64(10), text("red"), text("b")], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(tied.entries().len(), 2);
        assert_eq!((&tied.entries()[0].row[2], tied.entries()[0].rank), (&text("a"), 1));
        assert_eq!((&tied.entries()[1].row[2], tied.entries()[1].rank), (&text("b"), 2));
        ws.release(tied.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn nulls_last_in_both_directions_and_null_partition_keys_group_together() {
        let make_spec = |descending: bool| WindowSpec {
            partition: vec![col(0), col(1)],
            order: vec![WindowOrder { expr: col(2), descending }],
            output_names: vec!["p1".into(), "p2".into(), "score".into(), "id".into()],
            op: WindowOp::Rank { per_partition_limit: None },
            max_output_rows: 32,
        };
        let input = vec![
            (vec![Value::Null, text("a"), Value::Null, text("n1")], 1),
            (vec![Value::Null, text("a"), Value::Int64(1), text("n2")], 1),
            (vec![Value::Null, text("a"), Value::Int64(2), text("n3")], 1),
            (vec![Value::Null, Value::Null, Value::Int64(9), text("nn")], 1),
            (vec![text("x"), text("a"), Value::Int64(5), text("x1")], 1),
        ];
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(asc) = fold_rows(make_spec(false), input.clone(), &mut ws).unwrap() else {
            panic!("expected Folded");
        };
        // Partition ("x","a") first (non-null), then (Null,"a"), then (Null,Null) last.
        let ids_asc: Vec<(&Value, i64)> =
            asc.entries().iter().map(|e| (&e.row[3], e.rank)).collect();
        assert_eq!(
            ids_asc,
            vec![
                (&text("x1"), 1),
                (&text("n2"), 1),
                (&text("n3"), 2),
                (&text("n1"), 3), // NULLS LAST in ascending
                (&text("nn"), 1),
            ]
        );
        ws.release(asc.retained_bytes());

        let Fold::Folded(desc) = fold_rows(make_spec(true), input, &mut ws).unwrap() else {
            panic!("expected Folded");
        };
        let ids_desc: Vec<(&Value, i64)> =
            desc.entries().iter().map(|e| (&e.row[3], e.rank)).collect();
        assert_eq!(
            ids_desc,
            vec![
                (&text("x1"), 1),
                (&text("n3"), 1),
                (&text("n2"), 2),
                (&text("n1"), 3), // NULLS LAST in descending too!
                (&text("nn"), 1),
            ]
        );
        ws.release(desc.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn cross_scale_decimals_group_together_and_select_scan_order_independent_representative() {
        let d_short = Value::Decimal { scale: 1, unscaled: 125 }; // 12.5
        let d_wide = Value::Decimal { scale: 2, unscaled: 1250 }; // 12.50
        let spec = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["bucket".into(), "amount".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 16,
        };
        let mut ws = Workspace::new(1 << 20);
        // Forward order: wide then short
        let Fold::Folded(fwd) = fold_rows(
            spec.clone(),
            vec![
                (vec![d_wide.clone(), d_wide.clone()], 1),
                (vec![d_short.clone(), d_short.clone()], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        // Reverse order: short then wide
        let Fold::Folded(rev) = fold_rows(
            spec,
            vec![
                (vec![d_short.clone(), d_short.clone()], 1),
                (vec![d_wide.clone(), d_wide.clone()], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        // Exactly 1 partition, 1 copy, identical canonical representative regardless of scan order!
        assert_eq!(fwd.entries().len(), 1);
        assert_eq!(rev.entries().len(), 1);
        assert_eq!(fwd.entries()[0].copies, 1);
        assert_eq!(fwd.entries()[0].row, rev.entries()[0].row);
        assert_eq!(fwd.entries()[0].row[1], d_short);
        ws.release(fwd.retained_bytes());
        ws.release(rev.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn binary64_total_order_and_supplementary_unicode_match_ir_rules() {
        let spec_float = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["team".into(), "score".into(), "id".into()],
            op: WindowOp::Rank { per_partition_limit: None },
            max_output_rows: 16,
        };
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(asc) = fold_rows(
            spec_float,
            vec![
                (vec![text("r"), Value::Float64(F64(f64::NAN)), text("nan")], 1),
                (vec![text("r"), Value::Null, text("null")], 1),
                (vec![text("r"), Value::Float64(F64(0.0)), text("+0")], 1),
                (vec![text("r"), Value::Float64(F64(f64::INFINITY)), text("+inf")], 1),
                (vec![text("r"), Value::Float64(F64(-0.0)), text("-0")], 1),
                (vec![text("r"), Value::Float64(F64(-1.0)), text("-1")], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        let ids: Vec<&Value> = asc.entries().iter().map(|e| &e.row[2]).collect();
        assert_eq!(
            ids,
            vec![&text("-1"), &text("-0"), &text("+0"), &text("+inf"), &text("nan"), &text("null")]
        );
        ws.release(asc.retained_bytes());

        // -0.0 and +0.0 are distinct partition keys; both NaNs share one partition.
        let spec_part = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["key".into(), "id".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 16,
        };
        let Fold::Folded(parts) = fold_rows(
            spec_part,
            vec![
                (vec![Value::Float64(F64(-0.0)), text("neg")], 1),
                (vec![Value::Float64(F64(0.0)), text("pos")], 1),
                (vec![Value::Float64(F64(f64::NAN)), text("n2")], 1),
                (vec![Value::Float64(F64(f64::NAN)), text("n1")], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(parts.entries().len(), 3);
        assert_eq!(parts.entries()[0].row[1], text("neg"));
        assert_eq!(parts.entries()[1].row[1], text("pos"));
        assert_eq!(parts.entries()[2].row[1], text("n1"));
        ws.release(parts.retained_bytes());

        // Unicode supplementary plane codepoint order: \u{10000} > \u{e000}.
        let prefix = "\u{10000}";
        let spec_uni = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["team".into(), "id".into()],
            op: WindowOp::Rank { per_partition_limit: Some(2) },
            max_output_rows: 16,
        };
        let Fold::Folded(uni) = fold_rows(
            spec_uni,
            vec![
                (vec![text("red"), text(&format!("{prefix}\u{10000}"))], 1),
                (vec![text("red"), text(prefix)], 1),
                (vec![text("red"), text(&format!("{prefix}\u{e000}"))], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(uni.entries()[0].row[1], text(prefix));
        assert_eq!(uni.entries()[1].row[1], text(&format!("{prefix}\u{e000}")));
        ws.release(uni.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn computed_partition_and_order_expressions_and_scalar_overflow_release_budget() {
        // Computed partition: coalesce(team, "none"); computed order: price * qty desc.
        let spec = WindowSpec {
            partition: vec![apply(ScalarOp::Coalesce, vec![col(0), lit(text("none"))])],
            order: vec![WindowOrder {
                expr: apply(ScalarOp::Multiply, vec![col(1), col(2)]),
                descending: true,
            }],
            output_names: vec!["team".into(), "price".into(), "qty".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 16,
        };
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(done) = fold_rows(
            spec.clone(),
            vec![
                (vec![Value::Null, Value::Int64(10), Value::Int64(2)], 1),
                (vec![text("none"), Value::Int64(5), Value::Int64(10)], 1),
                (vec![text("red"), Value::Int64(7), Value::Int64(3)], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(done.entries().len(), 2);
        // Partition "none" picks (none, 5, 10) -> product 50 over (Null, 10, 2) -> product 20.
        assert_eq!(done.entries()[0].row, vec![text("none"), Value::Int64(5), Value::Int64(10)]);
        assert_eq!(done.entries()[1].row, vec![text("red"), Value::Int64(7), Value::Int64(3)]);
        ws.release(done.retained_bytes());
        assert_eq!(ws.charged(), 0);

        // Adverse: overflow on second row refuses SCALAR_OVERFLOW and releases prior partition bytes on abort.
        let mut op = PartitionWindow::new(spec).unwrap();
        let ok_row = vec![text("red"), Value::Int64(2), Value::Int64(3)];
        let r1 = ok_row.clone();
        op.push(ok_row, 1, |e| e.eval(&|i| &r1[*i]), &mut ws).unwrap();
        assert!(ws.charged() > 0);
        let bad_row = vec![text("blue"), Value::Int64(i64::MAX), Value::Int64(2)];
        let r2 = bad_row.clone();
        let err = op.push(bad_row, 1, |e| e.eval(&|i| &r2[*i]), &mut ws).unwrap_err();
        assert_eq!(err.code, SCALAR_OVERFLOW);
        op.abort(&mut ws);
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn skewed_partition_deduplicate_and_top_k_stay_bounded_while_unbounded_refuses_cleanly() {
        // 500 rows in ONE skewed partition under a tight 4 KB budget:
        // Deduplicate keeps O(1) state and succeeds; bounded top-2 keeps O(2) state and succeeds;
        // unbounded Rank refuses ResourceExhausted cleanly with zero leak.
        let skewed: Vec<(Vec<Value>, u64)> = (0..500i64)
            .map(|i| (vec![text("skew"), Value::Int64(500 - i), text(&format!("payload-{i:04}-xxxxxxxx"))], 1))
            .collect();

        let spec_dedup = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["p".into(), "k".into(), "v".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 1000,
        };
        let mut tight = Workspace::new(4096);
        let Fold::Folded(dedup) = fold_rows(spec_dedup, skewed.clone(), &mut tight).unwrap() else {
            panic!("expected deduplicate to succeed in O(1) memory");
        };
        assert_eq!(dedup.entries().len(), 1);
        assert_eq!(dedup.entries()[0].row[1], Value::Int64(1));
        tight.release(dedup.retained_bytes());
        assert_eq!(tight.charged(), 0);

        let spec_top2 = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["p".into(), "k".into(), "v".into()],
            op: WindowOp::Rank { per_partition_limit: Some(2) },
            max_output_rows: 1000,
        };
        let Fold::Folded(top2) = fold_rows(spec_top2, skewed.clone(), &mut tight).unwrap() else {
            panic!("expected top-2 per partition to succeed in O(k) memory");
        };
        assert_eq!(top2.entries().len(), 2);
        assert_eq!(top2.entries()[0].row[1], Value::Int64(1));
        assert_eq!(top2.entries()[1].row[1], Value::Int64(2));
        tight.release(top2.retained_bytes());
        assert_eq!(tight.charged(), 0);

        // Unbounded Rank over the same 500 rows under 4 KB budget MUST refuse ResourceExhausted.
        let spec_all = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["p".into(), "k".into(), "v".into()],
            op: WindowOp::Rank { per_partition_limit: None },
            max_output_rows: 1000,
        };
        let mut op = PartitionWindow::new(spec_all).unwrap();
        let mut refused = None;
        for (row, copies) in skewed {
            let r = row.clone();
            if let Err(err) = op.push(row, copies, |e| e.eval(&|i| &r[*i]), &mut tight) {
                refused = Some(err);
                break;
            }
        }
        let err = refused.expect("expected ResourceExhausted on skewed unbounded rank");
        assert!(err.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        op.abort(&mut tight);
        assert_eq!(tight.charged(), 0);
    }

    #[test]
    fn bounded_rank_eviction_does_not_spuriously_trigger_over_bound() {
        // max_output_rows = 2, per_partition_limit = 2.
        // First push (red, 10) with copies = 5 (temporarily 5 > 2!), then push (red, 1) with copies = 2
        // which evicts (red, 10) completely so final output is 2 <= 2!
        let spec = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["team".into(), "score".into()],
            op: WindowOp::Rank { per_partition_limit: Some(2) },
            max_output_rows: 2,
        };
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(done) = fold_rows(
            spec,
            vec![
                (vec![text("red"), Value::Int64(10)], 5),
                (vec![text("red"), Value::Int64(1)], 2),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("eviction should settle total_rows to 2 <= max_output_rows");
        };
        assert_eq!(done.total_rows(), 2);
        assert_eq!(done.entries()[0].row[1], Value::Int64(1));
        ws.release(done.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn keyset_pagination_handles_ties_across_page_boundaries_and_refuses_stale_cursor() {
        let spec = WindowSpec {
            partition: vec![col(0)],
            order: vec![WindowOrder { expr: col(1), descending: false }],
            output_names: vec!["team".into(), "score".into(), "id".into()],
            op: WindowOp::Rank { per_partition_limit: None },
            max_output_rows: 32,
        };
        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(done) = fold_rows(
            spec,
            vec![
                (vec![text("a"), Value::Int64(10), text("id-2")], 1),
                (vec![text("a"), Value::Int64(10), text("id-1")], 1),
                (vec![text("a"), Value::Int64(10), text("id-3")], 1),
                (vec![text("b"), Value::Int64(1), text("id-4")], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };

        // Page with size = 1 right through the middle of the 3-way tied `score = 10` run!
        let mut collected = Vec::new();
        let mut cursor = None;
        loop {
            let slice = done.page(cursor.as_ref(), 1).unwrap();
            collected.extend(slice.entries.iter().map(|e| (e.row[2].clone(), e.rank)));
            match slice.resume {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        assert_eq!(
            collected,
            vec![
                (text("id-1"), 1),
                (text("id-2"), 2),
                (text("id-3"), 3),
                (text("id-4"), 1),
            ]
        );

        // Stale / absent cursor refuses cleanly.
        let bogus = WindowCursor {
            partition_key: vec![text("a")],
            order_key: vec![Value::Int64(10)],
            row: vec![text("a"), Value::Int64(10), text("missing")],
        };
        assert!(done.page(Some(&bogus), 2).is_err());
        ws.release(done.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }

    #[test]
    fn plan_window_selects_streaming_top_k_or_materialized_with_honest_receipts() {
        let idx = [SeekColumn { field: "team".into(), order_preserving: true, nullable: true }];

        // Aligned nullable base index -> StreamingIndex with null_phase_after = true.
        let streaming = plan_window_with_receipt(WindowSeekInputs {
            index_fields: &idx,
            lead_partition_field: Some("team"),
            op: WindowOp::Deduplicate,
            has_any_of: false,
            lead_excludes_null: false,
            require_eager_bound_check: false,
            has_fallible_eval: false,
            ordered_seek_allowed: true,
        });
        assert_eq!(
            streaming.plan,
            WindowSeekPlan::StreamingIndex { field: "team".into(), null_phase_after: true }
        );
        assert_eq!(streaming.receipt.domain, PlanDomain::Window);
        assert_eq!(streaming.receipt.chosen, PhysicalStrategy::WindowStreamingIndex);
        assert_eq!(streaming.receipt.rejected.len(), 1);
        assert_eq!(streaming.receipt.rejected[0].strategy, PhysicalStrategy::WindowTopKPerPartition);

        // Computed partition key (lead_partition_field = None) -> TopKPerPartition.
        let computed = plan_window_with_receipt(WindowSeekInputs {
            index_fields: &idx,
            lead_partition_field: None,
            op: WindowOp::Rank { per_partition_limit: Some(3) },
            has_any_of: false,
            lead_excludes_null: false,
            require_eager_bound_check: false,
            has_fallible_eval: false,
            ordered_seek_allowed: true,
        });
        assert_eq!(computed.plan, WindowSeekPlan::TopKPerPartition);
        assert_eq!(computed.receipt.chosen, PhysicalStrategy::WindowTopKPerPartition);
        assert_eq!(computed.receipt.rejected[0].reason, RejectionReason::UnsupportedShape);

        // Fallible predicate or expression requires complete fold before emitting page 1.
        let fallible = plan_window_with_receipt(WindowSeekInputs {
            index_fields: &idx,
            lead_partition_field: Some("team"),
            op: WindowOp::Deduplicate,
            has_any_of: false,
            lead_excludes_null: false,
            require_eager_bound_check: false,
            has_fallible_eval: true,
            ordered_seek_allowed: true,
        });
        assert_eq!(fallible.plan, WindowSeekPlan::TopKPerPartition);
        assert_eq!(fallible.receipt.chosen, PhysicalStrategy::WindowTopKPerPartition);
        assert_eq!(fallible.receipt.rejected[0].reason, RejectionReason::OverflowRequiresCompleteFold);

        // Disclosure blocks ordered seek on unbounded Rank -> MaterializedSort.
        let protected = plan_window_with_receipt(WindowSeekInputs {
            index_fields: &idx,
            lead_partition_field: Some("team"),
            op: WindowOp::Rank { per_partition_limit: None },
            has_any_of: false,
            lead_excludes_null: false,
            require_eager_bound_check: false,
            has_fallible_eval: false,
            ordered_seek_allowed: false,
        });
        assert_eq!(protected.plan, WindowSeekPlan::MaterializedSort);
        assert_eq!(protected.receipt.chosen, PhysicalStrategy::WindowMaterializedSort);
        assert_eq!(protected.receipt.rejected[0].reason, RejectionReason::DisallowedByDisclosure);
    }

    #[test]
    fn empty_input_and_global_unpartitioned_window_charge_and_order_cleanly() {
        let spec = WindowSpec {
            partition: vec![],
            order: vec![WindowOrder { expr: col(1), descending: true }],
            output_names: vec!["id".into(), "score".into()],
            op: WindowOp::Deduplicate,
            max_output_rows: 8,
        };
        let mut zero_ws = Workspace::new(0);
        let Fold::Folded(empty) = fold_rows(spec.clone(), vec![], &mut zero_ws).unwrap() else {
            panic!("empty input should fold with zero bytes");
        };
        assert!(empty.is_empty());
        assert_eq!(empty.total_rows(), 0);
        assert_eq!(empty.retained_bytes(), 0);
        assert_eq!(zero_ws.charged(), 0);

        let mut ws = Workspace::new(1 << 20);
        let Fold::Folded(global) = fold_rows(
            spec,
            vec![
                (vec![text("a"), Value::Int64(5)], 2),
                (vec![text("b"), Value::Int64(9)], 3),
                (vec![text("c"), Value::Null], 1),
            ],
            &mut ws,
        )
        .unwrap() else {
            panic!("expected Folded");
        };
        assert_eq!(global.entries().len(), 1);
        assert_eq!(global.entries()[0].row, vec![text("b"), Value::Int64(9)]);
        assert_eq!((global.entries()[0].copies, global.entries()[0].rank), (1, 1));
        ws.release(global.retained_bytes());
        assert_eq!(ws.charged(), 0);
    }
}
