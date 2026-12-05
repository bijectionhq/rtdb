use rtdb_query_columnar::gather::{GatherCustody, gather_rows};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, VecDeque},
    mem::size_of,
    sync::Arc,
};

use async_trait::async_trait;
use std::{future::Future, pin::Pin};
use rtdb_types::MemoryReservation;
use rtdb_plan::{BinaryOp, Expr, PhysicalNode, PhysicalOperator, ScanAccess, Schema, SortExpr, StoredAccess, TableScan, WindowExpr, WindowFunction};
use rtdb_types::{AnomalyKind, LogicalType, ObjectSort, Result, ScalarType, Value};

use super::{INPUT_ORDER_REUSED, WindowPartitions, WindowPlan, window_size};
use rtdb_query_columnar::keys::KeyWork;
use crate::{invalid, sort::SortOptions};
use rtdb_query_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, ordinal_column_by, poll_nested_batch};
use rtdb_query_columnar::{ScalarColumn, ScalarKey};

pub struct RowNumberLimit {
    count: usize,
    order: NumericOrder,
}

impl RowNumberLimit {
    pub fn bind(window: &impl WindowPlan, predicate: &Expr, options: SortOptions) -> Result<Option<Self>> {
        let PhysicalOperator::Window { partition_by, order_by, expressions, .. } = window.physical().operator() else {
            return Ok(None);
        };
        let [WindowExpr { field, function: WindowFunction::RowNumber }] = expressions.as_slice() else { return Ok(None); };
        let Expr::Binary { op, left, right } = predicate else { return Ok(None); };
        let bound = match (op, left.as_ref(), right.as_ref()) {
            (BinaryOp::LtEq, Expr::Column { id, .. }, Expr::Literal(Value::I64(count)))
            | (BinaryOp::GtEq, Expr::Literal(Value::I64(count)), Expr::Column { id, .. }) if *id == field.id => Some(*count),
            (BinaryOp::Lt, Expr::Column { id, .. }, Expr::Literal(Value::I64(count)))
            | (BinaryOp::Gt, Expr::Literal(Value::I64(count)), Expr::Column { id, .. }) if *id == field.id => count.checked_sub(1),
            _ => None,
        };
        let Some(bound) = bound else { return Ok(None); };
        let Ok(count) = usize::try_from(bound) else { return Ok(None); };
        if partition_by.is_empty() || count == 0 || count > options.top_k_rows
            || options.algorithm != ObjectSort::TimSort
            || options.memory_bytes < 256
        {
            return Ok(None);
        }
        let input = window.child(0)?;
        let Some(order) = NumericOrder::bind(input.schema(), order_by) else { return Ok(None); };
        Ok(replayable(input.physical()).then_some(Self { count, order }))
    }
}

#[derive(Clone, Copy)]
enum NumericOrder {
    Single([NumericOrderColumn; 1]),
    Pair([NumericOrderColumn; 2]),
}

impl NumericOrder {
    fn bind(schema: &Schema, order: &[SortExpr]) -> Option<Self> {
        let bind = |key| NumericOrderColumn::bind(schema, key);
        match order {
            [first] => Some(Self::Single([bind(first)?])),
            [first, second] => Some(Self::Pair([bind(first)?, bind(second)?])),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
struct NumericOrderColumn {
    position: usize,
    float: bool,
    descending: bool,
    nulls_first: bool,
}

type NumericKey = (bool, u64);

impl NumericOrderColumn {
    fn bind(schema: &Schema, order: &SortExpr) -> Option<Self> {
        let Expr::Column { id, .. } = &order.expr else { return None; };
        let position = schema.position(*id)?;
        let float = match rtdb_query_columnar::nonnull(&schema.fields()[position].data_type) {
            LogicalType::Scalar(ScalarType::F32 | ScalarType::F64) => true,
            LogicalType::Scalar(ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64) => false,
            _ => return None,
        };
        Some(Self { position, float, descending: order.descending, nulls_first: order.nulls_first })
    }

    fn bind_batch(self, batch: &ColumnBatch) -> NumericKeyReader<'_> {
        let column = &batch.columns[self.position];
        let flat = match column {
            Column::Arrow { array, field, logical } => {
                let inferred = logical.is_none().then(|| rtdb_columnar::from_field(field).ok()).flatten();
                ScalarColumn::bind(array.as_ref(), field, logical.as_ref().or(inferred.as_ref()))
            }
            _ => None,
        };
        NumericKeyReader { order: self, column, flat }
    }

    fn key(self, value: ScalarKey<'_>) -> Option<NumericKey> {
        const SIGN: u64 = 1 << 63;
        let value = match value {
            ScalarKey::Null => return Some((!self.nulls_first, 0)),
            ScalarKey::Signed(value) if !self.float => (value as u64) ^ SIGN,
            ScalarKey::Float(value) if self.float => {
                let bits = value.to_bits();
                if value.is_nan() { u64::MAX } else if bits & SIGN == 0 { bits ^ SIGN } else { !bits }
            }
            _ => return None,
        };
        Some((self.nulls_first, if self.descending { !value } else { value }))
    }
}

struct NumericKeyReader<'a> {
    order: NumericOrderColumn,
    column: &'a Column,
    flat: Option<ScalarColumn<'a>>,
}

impl NumericKeyReader<'_> {
    fn key(&self, row: usize) -> Option<NumericKey> {
        let value = match (self.flat, self.column) {
            (Some(flat), _) => flat.read(row),
            (_, Column::Values(values)) => ScalarKey::from_value(&values[row])?,
            (_, column) => column.arrow_cell(row).and_then(ScalarKey::read)?,
        };
        self.order.key(value)
    }
}

fn row_key<const N: usize>(readers: &[NumericKeyReader<'_>; N], row: usize) -> Option<[NumericKey; N]> {
    let mut keys = [(false, 0); N];
    for (key, reader) in keys.iter_mut().zip(readers) {
        *key = reader.key(row)?;
    }
    Some(keys)
}

fn replayable(mut input: &PhysicalNode) -> bool {
    loop {
        match input.operator() {
            PhysicalOperator::Rename { expressions, .. }
            | PhysicalOperator::Project { expressions }
            | PhysicalOperator::Extend { expressions }
                if expressions.iter().all(|expression| matches!(expression.expr, Expr::Column { .. })) => input = &input.children()[0],
            PhysicalOperator::Scan {
                scan,
                access: ScanAccess::Stored(StoredAccess::Direct(TableScan::Adaptive | TableScan::Points)),
            } => return scan.predicates.is_empty()
                && scan.valid_time.expressions().into_iter().chain(scan.system_time.expressions())
                    .all(|expr| matches!(expr, Expr::Literal(_))),
            PhysicalOperator::Values { rows } => return literal_rows(rows.iter().flatten()),
            PhysicalOperator::LiteralPages { pages } => return literal_rows(pages.iter().flatten().flatten()),
            PhysicalOperator::ArrowLiteralPages { .. } => return true,
            _ => return false,
        }
    }
}

fn literal_rows<'a>(mut cells: impl Iterator<Item = &'a Expr>) -> bool {
    cells.all(|expr| matches!(expr, Expr::Literal(_)))
}

type ReopenWindow = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = Result<BoxBatchCursor>> + Send>> + Send>;

enum State {
    Pending { input: BoxBatchCursor, partitions: WindowPartitions, reopen: ReopenWindow },
    Selected { batches: VecDeque<ColumnBatch>, _inventory: Arc<MemoryReservation> },
    Ordinary(BoxBatchCursor),
    Finished,
}

pub struct TopKWindow {
    state: State,
    limit: RowNumberLimit,
    positions: Vec<usize>,
    rank_name: String,
    projected: bool,
    context: Arc<dyn KeyWork + Send>,
    options: SortOptions,
}

impl TopKWindow {
    pub fn new(input: BoxBatchCursor, schema: &Schema, partition_by: &[rtdb_plan::ColumnId], rank: &WindowExpr,
        projected: bool, context: Arc<dyn KeyWork + Send>, options: SortOptions, limit: RowNumberLimit, reopen: ReopenWindow,
    ) -> Result<Self> {
        let partitions = WindowPartitions::new(schema, partition_by, context.as_ref())?;
        Ok(Self { state: State::Pending { input, partitions, reopen }, limit, positions: (0..schema.len()).collect(),
            rank_name: rank.field.name.clone(), projected, context, options })
    }

    async fn select<const N: usize>(
        &mut self, mut input: BoxBatchCursor, mut partitions: WindowPartitions, order: [NumericOrderColumn; N],
    ) -> Result<Option<State>> {
        let context = self.context.as_ref();
        let mut groups: Vec<BinaryHeap<Candidate<N>>> = Vec::new();
        let mut inventory = context.memory().reserve(256)?;
        let mut seen = 0usize;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            batch.validate_readable(context)?;
            partitions.validate()?;
            if batch.len == 0 { continue; }
            let next = seen.checked_add(batch.len).filter(|&total| i64::try_from(total).is_ok())
                .ok_or_else(|| invalid("window-count", "Window row number overflow"))?;
            let batch = Arc::new(batch);
            let readers = order.map(|column| column.bind_batch(&batch));
            let mut compatible = true;
            partitions.identify(&batch, self.projected, context, |row, group, first| {
                if !compatible { return Ok(()); }
                let Some(key) = row_key(&readers, row) else {
                    compatible = false;
                    return Ok(());
                };
                if first {
                    debug_assert_eq!(group, groups.len());
                    admit(&mut inventory, 2 * size_of::<BinaryHeap<Candidate<N>>>(), self.options.memory_bytes)?;
                    groups.push(BinaryHeap::new());
                }
                let heap = &mut groups[group];
                let order = (key, seen + row);
                if heap.len() < self.limit.count {
                    if heap.len() == heap.capacity() {
                        let additional = heap.len().max(1).min(self.limit.count - heap.len());
                        let candidate_bytes = size_of::<Candidate<N>>() + size_of::<ColumnBatch>() + 2 * size_of::<usize>();
                        admit(&mut inventory, additional.checked_mul(candidate_bytes).ok_or_else(window_size)?, self.options.memory_bytes)?;
                        heap.reserve_exact(additional);
                    }
                    heap.push(Candidate { order, batch: Arc::clone(&batch), row });
                } else if let Some(mut worst) = heap.peek_mut() {
                    if order < worst.order {
                        *worst = Candidate { order, batch: Arc::clone(&batch), row };
                    }
                }
                Ok(())
            })?;
            if !compatible { return Ok(None); }
            seen = next;
            rtdb_types::runtime::consume_budget().await;
        }
        drop((input, partitions));

        let page_rows = self.options.batch_rows;
        let selected = groups.iter().map(BinaryHeap::len).sum::<usize>();
        let mut rows = groups.into_iter().flat_map(|heap| heap.into_sorted_vec().into_iter().enumerate());
        let capacity = selected.min(page_rows);
        let _scratch = context.memory().reserve(capacity.checked_mul(128).ok_or_else(window_size)?)?;
        let mut page = Vec::with_capacity(capacity);
        let mut output = VecDeque::new();
        let mut output_inventory = context.memory().reserve(256)?;
        loop {
            context.check_cancelled()?;
            page.extend(rows.by_ref().take(page_rows));
            if page.is_empty() { break; }
            let sources = page.iter().map(|(_, candidate)| candidate.batch.as_ref()).collect::<Vec<_>>();
            let picks = page.iter().enumerate().map(|(index, (_, candidate))| (index, candidate.row)).collect::<Vec<_>>();
            let mut batch = gather_rows(&sources, &picks, &self.positions, GatherCustody::Compact, context.memory())?;
            let (rank, reservation) = ordinal_column_by(page.len(), &self.rank_name, context, |row| page[row].0 as i64 + 1)?;
            batch.append_column(rank, reservation, context.memory())?;
            admit(&mut output_inventory, 2 * size_of::<ColumnBatch>(), self.options.memory_bytes)?;
            output.push_back(batch);
            page.clear();
            rtdb_types::runtime::consume_budget().await;
        }
        Ok(Some(State::Selected { batches: output, _inventory: output_inventory }))
    }
}

fn admit(reservation: &mut Arc<MemoryReservation>, bytes: usize, memory_bytes: usize) -> Result<()> {
    let total = reservation.bytes().checked_add(bytes).ok_or_else(window_size)?;
    if total > memory_bytes {
        return Err(rtdb_types::Anomaly::incorrect("rtdb.query/window-top-k-size", "Window top-k exceeds the sort memory limit")
            .with_kind(AnomalyKind::ResourceExhausted));
    }
    Arc::get_mut(reservation).expect("Window top-k owns its inventory").grow_to(total)
}

struct Candidate<const N: usize> {
    order: ([NumericKey; N], usize),
    batch: Arc<ColumnBatch>,
    row: usize,
}

impl<const N: usize> PartialEq for Candidate<N> {
    fn eq(&self, other: &Self) -> bool { self.order == other.order }
}

impl<const N: usize> Eq for Candidate<N> {}

impl<const N: usize> PartialOrd for Candidate<N> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl<const N: usize> Ord for Candidate<N> {
    fn cmp(&self, other: &Self) -> Ordering { self.order.cmp(&other.order) }
}

#[async_trait]
impl BatchCursor for TopKWindow {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        if matches!(self.state, State::Pending { .. }) {
            let State::Pending { input, partitions, reopen } = std::mem::replace(&mut self.state, State::Finished) else { unreachable!() };
            let selected = match self.limit.order {
                NumericOrder::Single(order) => self.select(input, partitions, order).await,
                NumericOrder::Pair(order) => self.select(input, partitions, order).await,
            };
            self.state = match selected {
                Ok(Some(output)) => output,
                Ok(None) => State::Ordinary(reopen().await?),
                Err(error) if error.is(AnomalyKind::ResourceExhausted) => State::Ordinary(reopen().await?),
                Err(error) => return Err(error),
            };
        }
        match &mut self.state {
            State::Selected { batches, .. } => Ok(batches.pop_front()),
            State::Ordinary(window) => poll_nested_batch(window.as_mut()).await,
            State::Finished => Ok(None),
            State::Pending { .. } => unreachable!(),
        }
    }

    fn trace_attributes(&self, span: &mut dyn rtdb_observe::TraceSpan) {
        match &self.state {
            State::Selected { .. } => {
                span.attribute(INPUT_ORDER_REUSED, rtdb_observe::TraceValue::Unsigned(0));
                span.attribute("cursor.window.row_number_limit", rtdb_observe::TraceValue::Unsigned(self.limit.count as u64));
            }
            State::Ordinary(window) => window.trace_attributes(span),
            _ => {}
        }
    }
}
