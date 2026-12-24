use std::{borrow::Cow, collections::BTreeSet, num::NonZeroUsize, sync::Arc};

use arrow_array::{
    Array, BinaryArray, BooleanArray, RecordBatch, TimestampMicrosecondArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use arrow_select::filter::filter_record_batch;
use rtdb_index::projection::VersionId;
use rtdb_value::{
    budget::Budget,
    error::{Anomaly, Result},
    index_key::KeyRange,
    labels::RowAccess,
    place::row_key,
    timestamp::Timestamp,
};

use crate::{
    filter::{Column, Compare, Filter, Keyset, OrderKey, Page, Predicate, masked},
    key_walk::{self, KeyIs, WindowEnd},
    model::{ColumnType, Defined, EXPIRES, FieldType, ID, PLACE, Row, TableDef, UNITS, VALID_FROM, VALID_TO, Value},
    query::{Answer, Projection, Query, Shape, effective_limit},
    recorded_answer::{AnswerErasure, RowEvidence},
    seek,
};

#[cfg(test)]
use super::page_room::most_edits;
use super::{
    AccessPath, AdapterRow, QueryWork, SectionSource,
    after_window::{AfterWindow, after_window},
    page_bytes::PageBytes,
    page_room::{WalkCount, history_cost},
    page_takes, primary_cmp,
};

/// Metadata key tagging columns whose Arrow physical type alone does not name their RTDB typed type.
pub const ARROW_TYPED_KEY: &str = "rtdb.typed";
pub const ARROW_ORIGIN: &str = "_origin";
pub const ARROW_ORIGIN_DATABASE: &str = "_origin_database";
pub const ARROW_SYSTEM_FROM: &str = "_system_from";

/// A zero-copy columnar Arrow row page matching the `rtdb.data.v1` `Rows.arrow_ipc` wire schema:
/// `_id`, `_place`, `_units`, `_valid_from`, `_valid_to`, `_expires`, all declared columns of `TableDef`,
/// `_origin`, and `_origin_database`.
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnarRows {
    pub batch: RecordBatch,
    pub resume: Option<Keyset>,
}

impl ColumnarRows {
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }
}

fn arrow_timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

fn arrow_point_fields() -> Fields {
    Fields::from(vec![
        Field::new("lon", DataType::Float64, false),
        Field::new("lat", DataType::Float64, false),
    ])
}

/// The Arrow data type corresponding to a declared RTDB column type on the `rtdb.data.v1` wire.
pub fn arrow_data_type(ty: &ColumnType) -> DataType {
    match ty {
        ColumnType::Bool => DataType::Boolean,
        ColumnType::Int64 => DataType::Int64,
        ColumnType::Float64 => DataType::Float64,
        ColumnType::Decimal { precision, scale } => DataType::Decimal128(*precision, *scale as i8),
        ColumnType::Utf8 => DataType::Utf8,
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => DataType::Binary,
        ColumnType::Timestamp => arrow_timestamp_type(),
        ColumnType::Vector { dims } => DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, false)),
            i32::from(*dims),
        ),
        ColumnType::Point => DataType::Struct(arrow_point_fields()),
        ColumnType::List(element) => DataType::List(Arc::new(arrow_field("item", element, true))),
        ColumnType::Struct(fields) => DataType::Struct(arrow_struct_fields(fields)),
    }
}

fn arrow_struct_fields(fields: &[FieldType]) -> Fields {
    Fields::from(
        fields
            .iter()
            .map(|f| arrow_field(&f.name, &f.ty, f.nullable))
            .collect::<Vec<_>>(),
    )
}

/// The Arrow `Field` (including `rtdb.typed` metadata for `Id`, `Point` and `Geometry`) for one declared column.
pub fn arrow_field(name: &str, ty: &ColumnType, nullable: bool) -> Field {
    let field = Field::new(name, arrow_data_type(ty), nullable);
    match ty {
        ColumnType::Id => field.with_metadata([(ARROW_TYPED_KEY.to_owned(), "id".to_owned())].into()),
        ColumnType::Point => field.with_metadata([(ARROW_TYPED_KEY.to_owned(), "point".to_owned())].into()),
        ColumnType::Geometry => field.with_metadata([(ARROW_TYPED_KEY.to_owned(), "geometry".to_owned())].into()),
        _ => field,
    }
}

/// Canonical `rtdb.data.v1` `Answer.Rows.arrow_ipc` schema for `def`.
pub fn arrow_read_schema(def: &TableDef) -> Arc<Schema> {
    let mut fields = Vec::with_capacity(6 + def.columns.len() + 2);
    fields.push(Field::new(ID, DataType::Binary, false));
    fields.push(Field::new(PLACE, DataType::Binary, false));
    fields.push(Field::new(
        UNITS,
        DataType::List(Arc::new(Field::new("item", DataType::Binary, false))),
        false,
    ));
    fields.push(Field::new(VALID_FROM, arrow_timestamp_type(), true));
    fields.push(Field::new(VALID_TO, arrow_timestamp_type(), true));
    fields.push(Field::new(EXPIRES, arrow_timestamp_type(), true));
    for column in &def.columns {
        fields.push(arrow_field(&column.name, &column.ty, true));
    }
    fields.push(Field::new(ARROW_ORIGIN, DataType::UInt64, false));
    fields.push(Field::new(ARROW_ORIGIN_DATABASE, DataType::FixedSizeBinary(16), true));
    Arc::new(Schema::new(fields))
}

/// Canonical `rtdb.data.v1` `Answer.Rows.arrow_ipc` schema for `def` with `_system_from` appended
/// when `PrimaryRows.include_system_from` is true.
pub fn arrow_read_schema_with_system_from(def: &TableDef) -> Arc<Schema> {
    let base = arrow_read_schema(def);
    let mut fields = Vec::with_capacity(base.fields().len() + 1);
    fields.extend(base.fields().iter().map(|f| f.as_ref().clone()));
    fields.push(Field::new(ARROW_SYSTEM_FROM, arrow_timestamp_type(), true));
    Arc::new(Schema::new(fields))
}

/// Builds an empty wire-schema `RecordBatch` for `def` (zero rows, full schema).
pub fn empty_columnar_batch(def: &TableDef) -> RecordBatch {
    RecordBatch::new_empty(arrow_read_schema(def))
}

/// Whether `filter` can be evaluated vectorized over a wire-schema `RecordBatch` without falling back to `Row`.
pub fn filter_supports_vectorized(filter: &Filter, def: &TableDef) -> bool {
    match filter {
        Filter::Compare { column, value, .. } => {
            column_supports_scalar_vectorized(column, def)
                && (value.is_null() || value_matches_vectorized_column(column, value, def))
        }
        Filter::In { column, values } => {
            column_supports_scalar_vectorized(column, def)
                && values.iter().all(|v| v.is_null() || value_matches_vectorized_column(column, v, def))
        }
        Filter::Prefix { column, prefix } => match (column, prefix) {
            (Column::Id, Value::Binary(_)) => true,
            (Column::Field(name), Value::Utf8(_)) => {
                def.column(name).is_some_and(|c| c.ty == ColumnType::Utf8)
            }
            (Column::Field(name), Value::Binary(_)) => {
                def.column(name).is_some_and(|c| matches!(c.ty, ColumnType::Binary | ColumnType::Id))
            }
            _ => false,
        },
        Filter::IsNull(column) => match column {
            Column::Id | Column::Units | Column::ValidFrom | Column::ValidTo | Column::Expires => true,
            Column::Field(name) => def.column(name).is_some(),
        },
        Filter::And(terms) | Filter::Or(terms) => terms.iter().all(|t| filter_supports_vectorized(t, def)),
        Filter::Not(inner) => filter_supports_vectorized(inner, def),
        Filter::Contains { column: Column::Units, value: Value::Binary(_) } => !def.table.is_legal_hold(),
        Filter::Contains { .. } | Filter::Keyset { .. } | Filter::PlaceSet { .. } | Filter::PlaceSetUnion { .. } => false,
    }
}

fn column_supports_scalar_vectorized(column: &Column, def: &TableDef) -> bool {
    match column {
        Column::Id | Column::ValidFrom | Column::ValidTo | Column::Expires => true,
        Column::Units => false,
        Column::Field(name) => def.column(name).is_some_and(|c| {
            matches!(
                c.ty,
                ColumnType::Bool
                    | ColumnType::Int64
                    | ColumnType::Float64
                    | ColumnType::Decimal { .. }
                    | ColumnType::Utf8
                    | ColumnType::Binary
                    | ColumnType::Id
                    | ColumnType::Timestamp
            )
        }),
    }
}

fn value_matches_vectorized_column(column: &Column, value: &Value, def: &TableDef) -> bool {
    match column {
        Column::Id => matches!(value, Value::Id(_)),
        Column::ValidFrom | Column::ValidTo | Column::Expires => matches!(value, Value::Timestamp(_)),
        Column::Units => false,
        Column::Field(name) => def.column(name).is_some_and(|c| match (&c.ty, value) {
            // Exact numbers compare by value whatever their type and scale.
            (ColumnType::Int64 | ColumnType::Decimal { .. }, Value::Int64(_) | Value::Decimal { .. }) => true,
            (ty, value) => ty.admits(value),
        }),
    }
}

/// Evaluates `filter` vectorized over `batch` (matching `arrow_read_schema(def)`), returning a non-null
/// `BooleanBuffer` of the rows [`Filter::matches`] selects, or `None` if `filter` requires row fallback.
pub fn evaluate_filter_mask(
    batch: &RecordBatch,
    def: &TableDef,
    filter: &Filter,
) -> Option<Result<BooleanBuffer>> {
    if !filter_supports_vectorized(filter, def) {
        return None;
    }
    Some(masked(&Page { batch, def }, filter, true))
}

/// Vectorized filter application over a wire-schema `RecordBatch` using `arrow_select::filter::filter_record_batch`.
/// Returns `None` if `filter` contains constructs not yet vectorized so callers can fall back cleanly.
pub fn filter_columnar_batch(
    batch: &RecordBatch,
    def: &TableDef,
    filter: &Filter,
) -> Option<Result<RecordBatch>> {
    let mask = match evaluate_filter_mask(batch, def, filter)? {
        Ok(buf) => buf,
        Err(err) => return Some(Err(err)),
    };
    if mask.count_set_bits() == batch.num_rows() {
        return Some(Ok(batch.clone()));
    }
    let filter_array = BooleanArray::new(mask, None);
    Some(
        filter_record_batch(batch, &filter_array)
            .map_err(|error| Anomaly::from_code(crate::errors::INVALID_PREDICATE, format!("Columnar filter failed: {error}"))),
    )
}

/// Planning output for executing a primary row query directly on the columnar Arrow pipeline.
pub struct PrimaryColumnarPlan<'a> {
    defined: &'a Defined,
    predicate: &'a Predicate,
    ranges: Vec<RowRange>,
    limit: usize,
    /// The rows that the page still takes, `limit` of them before its first window.
    room: usize,
    /// The position of the last row that an earlier window gave the page.
    last_shown: Option<Keyset>,
    /// A label hides rows from the reader, so no window may end the page ([`after_window`]).
    restricted: bool,
    reverse: bool,
    after: Option<(&'a [u8], Option<i64>)>,
    project: &'a Projection,
    include_system_from: bool,
}

/// One decision over a resolved batch. The output excludes the lookahead,
/// while the observation includes it and all preceding negative tests.
pub struct PrimaryPrefix {
    pub output_end: usize,
    pub examined_end: usize,
    pub mask: Option<BooleanBuffer>,
    end: PrefixEnd,
}

/// What the page does after this window.
enum PrefixEnd {
    Page(PrimaryProgress),
    /// The page goes on after `frontier`. `shown` rows of it are in this window, up to the position `last`.
    Window { frontier: Vec<u8>, shown: usize, last: Option<Keyset> },
}

impl PrimaryPrefix {
    /// The cursor and the evidence of a page that this window ends.
    pub fn finish(self, erasure: Option<AnswerErasure>) -> Result<(Option<Keyset>, Option<RowEvidence>)> {
        match self.end {
            PrefixEnd::Page(progress) => Ok(progress.parts(erasure)),
            PrefixEnd::Window { .. } => Err(unbounded("The page goes on after this window")),
        }
    }

    /// The plan of the next window, where this one does not end the page.
    pub fn next_window<'a>(&self, plan: &PrimaryColumnarPlan<'a>) -> Option<PrimaryColumnarPlan<'a>> {
        let PrefixEnd::Window { frontier, shown, last } = &self.end else { return None };
        Some(PrimaryColumnarPlan {
            ranges: ranges_after(plan.ranges.clone(), frontier),
            room: plan.room.saturating_sub(*shown),
            last_shown: last.clone(),
            ..*plan
        })
    }
}

impl<'a> PrimaryColumnarPlan<'a> {
    /// Returns `Some(plan)` when `query` can run end-to-end on the direct columnar Arrow path.
    pub fn try_new(
        query: &'a Query,
        defined: &'a Defined,
        placed: bool,
        destinations: Option<&BTreeSet<Vec<u8>>>,
        access: RowAccess<'_>,
    ) -> Option<Self> {
        if !query.staged.is_empty() || query.predicate.has_membership() || query.predicate.table.is_legal_hold() {
            return None;
        }
        let temporal = defined.def.valid_time();
        let (project, limit, after, order, include_system_from) = match &query.shape {
            Shape::PrimaryRows { project, limit, after, include_system_from } => {
                (project, *limit, after.as_ref(), None, *include_system_from)
            }
            Shape::Rows { project, order, limit, after } => {
                if !primary_order(&query.predicate, order) {
                    return None;
                }
                if destinations.is_none() && !query.predicate.families.is_empty() {
                    return None;
                }
                (project, *limit, after.as_ref(), Some(order.as_slice()), false)
            }
            _ => return None,
        };
        // Direct Arrow scans filter expired puts at the cut before projection.
        if project.admits_expired() { return None; }
        if let Some(filter) = query.predicate.row_filter()
            && !filter_supports_vectorized(filter, &defined.def)
        {
            return None;
        }
        let reverse = order.and_then(|order| order.first()).is_some_and(|key| key.descending);
        let after = match after {
            Some(cursor) => Some(primary_cursor(cursor, temporal)?),
            None => None,
        };
        let limit = effective_limit(limit);
        if destinations.is_some_and(|places| places.len() > limit.saturating_add(1024)) {
            return None;
        }
        let ranges = ranges(query, placed, destinations, after, reverse);
        Some(Self {
            defined, predicate: &query.predicate, ranges, limit, room: limit, last_shown: None,
            restricted: access != RowAccess::All, reverse, after, project, include_system_from,
        })
    }

    pub fn defined(&self) -> &Defined { self.defined }
    pub fn predicate(&self) -> &Predicate { self.predicate }
    pub fn walk(&self) -> Result<PrimaryWalk<'_>> {
        PrimaryWalk::new(&self.ranges, NonZeroUsize::new(self.limit).ok_or_else(|| unbounded("A row page has a positive limit"))?)
    }
    pub fn limit(&self) -> usize { self.limit }
    /// The position of the last row that the page holds from earlier windows. None in its first one.
    pub fn last_shown(&self) -> Option<&Keyset> { self.last_shown.as_ref() }
    pub fn project(&self) -> &Projection { self.project }
    pub fn include_system_from(&self) -> bool { self.include_system_from }

    pub fn admits_slice(&self, key: &[u8], place: &[u8], valid: &crate::model::ValidTime) -> bool {
        self.after.is_none_or(|bound| primary_cmp(self.reverse, key, valid.from, bound).is_gt())
            && self.predicate.valid.admits(valid)
            && self.predicate.admits_place(place)
    }

    pub fn compare_slices(&self, a: (&[u8], i64), b: (&[u8], i64)) -> std::cmp::Ordering {
        primary_cmp(self.reverse, a.0, a.1, (b.0, Some(b.1)))
    }

    /// Computes the primary resume `Keyset` directly from row `index` of a wire-schema `RecordBatch`.
    fn resume_keyset(&self, batch: &RecordBatch, index: usize) -> Result<Keyset> {
        let ids = batch
            .column_by_name(ID)
            .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Missing _id column"))?;
        let places = batch
            .column_by_name(PLACE)
            .and_then(|c| c.as_any().downcast_ref::<BinaryArray>())
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Missing _place column"))?;
        let key = row_key(places.value(index), ids.value(index));
        let start = if self.defined.def.valid_time() {
            let valid_from = batch
                .column_by_name(VALID_FROM)
                .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
                .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Missing _valid_from column"))?;
            let from = if valid_from.is_null(index) { i64::MIN } else { valid_from.value(index) };
            Some(from)
        } else {
            None
        };
        Ok(position_keyset(key, start))
    }

    /// Compute the last emitted ordinal and first extra match in one traversal.
    pub fn prefix(&self, batch: &RecordBatch, walk: PrimaryWalk<'_>) -> Result<PrimaryPrefix> {
        if !std::ptr::eq(walk.ranges, self.ranges.as_slice()) {
            return Err(unbounded("Primary traversal belongs to a different plan"));
        }
        let more = walk.unresolved()?;
        let mask = self.predicate.row_filter()
            .map(|filter| masked(&Page { batch, def: &self.defined.def }, filter, true)).transpose()?;
        let (last, successor) = match &mask {
            Some(bits) => {
                let mut hits = bits.set_indices();
                let last = hits.by_ref().take(self.room).last();
                (last, hits.next())
            }
            None => (batch.num_rows().min(self.room).checked_sub(1),
                (batch.num_rows() > self.room).then_some(self.room)),
        };
        let output_end = successor.unwrap_or(batch.num_rows());
        let examined_end = output_end + usize::from(successor.is_some());
        let last = match last {
            Some(last) => Some(self.resume_keyset(batch, last)?),
            None => self.last_shown.clone(),
        };
        let end = if successor.is_some() {
            PrefixEnd::Page(PrimaryProgress::Successor(last.ok_or_else(|| unbounded("A matching successor requires a page position"))?))
        } else {
            match after_window(more, self.restricted) {
                AfterWindow::GoesOn => PrefixEnd::Window {
                    frontier: walk.frontier().ok_or_else(|| unbounded("An unresolved window needs a settled key"))?.to_vec(),
                    shown: mask.as_ref().map_or(output_end, BooleanBuffer::count_set_bits),
                    last,
                },
                AfterWindow::Exhausted | AfterWindow::EndsEarly => {
                    let looked = walk.frontier().filter(|_| more);
                    PrefixEnd::Page(PrimaryProgress::end_of_window(more, looked.map(|key| after_key(key, self.defined.def.valid_time())))?)
                }
            }
        };
        Ok(PrimaryPrefix { output_end, examined_end, mask, end })
    }

    /// Records a columnar candidate's version and units into `erasure` without materializing row columns.
    pub fn record_erasure(
        erasure: &mut AnswerErasure,
        table: &rtdb_value::id::TableRef,
        version: VersionId,
        units: &[Vec<u8>],
        budget: &mut impl super::Admission,
    ) -> Result<()> {
        erasure.add_version(table, version, &units.iter().cloned().collect(), budget)
    }
}

/// One disjoint storage range, in the order in which the source must seek it.
#[derive(Clone)]
pub struct RowRange {
    pub place: Option<Vec<u8>>,
    pub keys: KeyRange,
    pub reverse: bool,
}

/// One passive traversal of the planner's disjoint ranges. Only a drained
/// source advances the range. Unvisited ranges remain unresolved even if empty.
pub struct PrimaryWalk<'a> {
    ranges: &'a [RowRange],
    limit: NonZeroUsize,
    count: WalkCount,
    frontier: Option<Vec<u8>>,
    /// The source ended the window after its frontier, with keys left.
    ended: bool,
    /// The key whose slices alone do not fit a window.
    too_large: Option<Vec<u8>>,
}

impl<'a> PrimaryWalk<'a> {
    pub(crate) fn new(ranges: &'a [RowRange], limit: NonZeroUsize) -> Result<Self> {
        for (first, second) in ranges.iter().zip(ranges.iter().skip(1)) {
            let (lo, hi) = if first.reverse { (second, first) } else { (first, second) };
            if lo.reverse != hi.reverse || !key_walk::disjoint(&lo.keys.1, &hi.keys.0) {
                return Err(unbounded("Primary ranges overlap or are out of order"));
            }
        }
        Ok(Self { ranges, limit, count: WalkCount::new(ranges.len(), limit.get()), frontier: None, ended: false, too_large: None })
    }

    pub fn limit(&self) -> NonZeroUsize { self.limit }
    pub fn candidates(&self) -> usize { self.count.candidates() }
    /// The last key the source observed. Every version of it is in the window.
    pub(crate) fn frontier(&self) -> Option<&[u8]> { self.frontier.as_deref() }

    pub fn current(&self) -> Option<(&'a RowRange, NonZeroUsize)> {
        Some((self.ranges.get(self.count.next())?, NonZeroUsize::new(self.count.wants())?))
    }

    pub fn observe(&mut self, key: &[u8], counts: bool) -> Result<()> {
        let (range, _) = self.current().ok_or_else(|| unbounded("Primary seek exceeded its window"))?;
        if !key_walk::reports(range.reverse, &range.keys.0, &range.keys.1, self.frontier.as_deref(), key) {
            return Err(unbounded("Primary seek returned a repeated or out-of-range key"));
        }
        if !self.count.hold(counts) {
            return Err(unbounded("Primary seek exceeded its window"));
        }
        self.frontier = Some(key.to_vec());
        Ok(())
    }

    pub fn drained(&mut self, range: &RowRange) -> Result<()> {
        if !self.ranges.get(self.count.next()).is_some_and(|expected| std::ptr::eq(expected, range)) || !self.count.advance() {
            return Err(unbounded("Primary seek completed another range"));
        }
        Ok(())
    }

    /// Ends the window after the last key that was observed, because the source reads no more for it. False where none was:
    /// then nothing says where the next one starts.
    pub fn end(&mut self) -> bool {
        self.ended = self.frontier.is_some();
        self.ended
    }

    /// Ends the window before `key`, whose slices do not fit beside those of the keys before it. False where no key is before
    /// it: then it fits no window, and the read refuses.
    pub fn end_before(&mut self, key: &[u8]) -> bool {
        if self.end() { return true; }
        self.too_large = Some(key.to_vec());
        false
    }

    pub(crate) fn unresolved(&self) -> Result<bool> {
        if self.ended { return Ok(true); }
        key_walk::leaves_keys(self.count.next(), self.ranges.len(), self.count.candidates(), self.limit.get())
            .ok_or_else(|| unbounded("Primary seek stopped before filling or draining its window"))
    }
}

/// Valid-time slices that survive in a page.
struct Slices;

/// Edits of a row's history that a page resolves.
struct Edits;

/// The bounded storage prefix, with the captured cut's visibility and lifetime applied.
pub struct RowWindow {
    rows: Vec<(VersionId, AdapterRow)>,
    slices: Budget<Slices>,
    edits: Budget<Edits>,
}

impl RowWindow {
    /// Allow a single trie block of valid-time slices beyond the requested page.
    pub fn new(limit: NonZeroUsize) -> Self {
        let allowance = limit.get().saturating_add(1024) as u64;
        Self { rows: Vec::new(), slices: Budget::new(allowance), edits: Budget::new(allowance) }
    }

    pub(crate) fn into_rows(self) -> Vec<(VersionId, AdapterRow)> { self.rows }

    pub fn len(&self) -> usize { self.rows.len() }
    pub fn is_empty(&self) -> bool { self.rows.is_empty() }

    /// Leaves the first `rows` rows: the slices of a key that does not fit go together.
    pub fn truncate(&mut self, rows: usize) { self.rows.truncate(rows); }

    pub fn push(&mut self, version: VersionId, row: AdapterRow) -> Result<()> {
        if !self.slices.spend(1) {
            return Err(unbounded("The row window has too many surviving valid-time slices"));
        }
        self.rows.push((version, row));
        Ok(())
    }

    /// The most edits of one key that `admit_history` still accepts.
    #[cfg(test)]
    pub fn max_history_edits(&self, temporal: bool) -> usize {
        most_edits(self.edits.left(), temporal) as usize
    }

    /// An embedded edit can introduce at most two surviving slice boundaries.
    pub fn admit_history(&mut self, edits: usize, temporal: bool) -> Result<()> {
        history_cost(edits as u64, temporal, self.edits.left())
            .is_some_and(|cost| self.edits.spend(cost))
            .then_some(())
            .ok_or_else(|| unbounded("The row history exceeds the primary page's slice allowance"))
    }
}

pub(super) fn unbounded(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, message)
}

pub fn require_primary_ranges(query: &Query) -> Result<()> {
    if matches!(query.shape, Shape::PrimaryRows { .. })
        && (query.predicate.has_membership() || !query.predicate.families.is_empty())
    {
        return Err(unbounded("A primary row page requires explicit places or the table's full storage-key range"));
    }
    Ok(())
}

/// Parse the two physical page positions before checking the table mode.
pub fn primary_position(cursor: &Keyset) -> Option<(&[u8], Option<i64>)> {
    match cursor.0.as_slice() {
        [Value::Binary(key)] => Some((key, None)),
        [Value::Binary(key), Value::Timestamp(start)] => Some((key, Some(*start))),
        _ => None,
    }
}

fn primary_cursor(cursor: &Keyset, temporal: bool) -> Option<(&[u8], Option<i64>)> {
    primary_position(cursor).filter(|(_, start)| start.is_some() == temporal)
}

pub fn primary_keyset(row: &Row, temporal: bool) -> Keyset {
    position_keyset(row.key(), temporal.then_some(row.valid.from))
}

fn position_keyset(key: Vec<u8>, start: Option<i64>) -> Keyset {
    let mut values = vec![Value::Binary(key)];
    if let Some(from) = start { values.push(Value::Timestamp(from)); }
    Keyset(values)
}

/// The position after every slice of `key`, for a page that ends with the last key that it looked at.
fn after_key(key: &[u8], temporal: bool) -> Keyset { position_keyset(key.to_vec(), temporal.then_some(i64::MAX)) }

/// Intersect the explicit place's bounds with conjuncts on its id.
fn place_range(predicate: &Predicate, place: &[u8]) -> KeyRange {
    let mut range = seek::place_rows(place);
    let terms = match predicate.row_filter() {
        Some(Filter::And(terms)) => terms.as_slice(),
        Some(term) => std::slice::from_ref(term),
        None => &[],
    };
    for term in terms {
        range = match term {
            Filter::Compare { column: Column::Id, op, value: Value::Id(id) } => {
                let side = match op {
                    Compare::Eq => KeyIs::At,
                    Compare::Gt => KeyIs::Above,
                    Compare::Ge => KeyIs::AtOrAbove,
                    Compare::Lt => KeyIs::Below,
                    Compare::Le => KeyIs::AtOrBelow,
                    Compare::Ne => continue,
                };
                key_walk::compared(range, side, row_key(place, id))
            }
            Filter::Prefix { column: Column::Id, prefix: Value::Binary(prefix) } => {
                key_walk::begun(range, row_key(place, prefix))
            }
            _ => continue,
        };
    }
    range
}

fn ranges(
    query: &Query, placed: bool, destinations: Option<&BTreeSet<Vec<u8>>>,
    after: Option<(&[u8], Option<i64>)>, reverse: bool,
) -> Vec<RowRange> {
    let predicate = &query.predicate;
    let mut ranges: Vec<_> = if let Some(keys) = super::point_keys(query, placed) {
        keys.into_iter().map(|(place, id)| {
            let key = row_key(&place, &id);
            let end = seek::after_row(&key);
            RowRange { keys: (key, end), place: Some(place), reverse }
        }).collect()
    } else if predicate.every_place() && destinations.is_none() {
        vec![RowRange { place: None, keys: seek::whole_range(), reverse }]
    } else {
        destinations.unwrap_or(&predicate.places).iter().map(|place| RowRange {
            place: Some(place.clone()), keys: place_range(predicate, place), reverse,
        }).collect()
    };
    if let Some((key, valid_start)) = after {
        for range in &mut ranges {
            range.keys = key_walk::after(reverse, std::mem::take(&mut range.keys), key, valid_start.is_some());
        }
    }
    ranges.retain(|range| key_walk::open(&range.keys.0, &range.keys.1));
    ranges.sort_unstable_by(|left, right| left.keys.0.cmp(&right.keys.0));
    if reverse { ranges.reverse(); }
    ranges
}

/// What a page still has to read of `ranges` after a window that ended at `frontier`.
fn ranges_after(mut ranges: Vec<RowRange>, frontier: &[u8]) -> Vec<RowRange> {
    for range in &mut ranges {
        range.keys = key_walk::after(range.reverse, std::mem::take(&mut range.keys), frontier, false);
    }
    ranges.retain(|range| key_walk::open(&range.keys.0, &range.keys.1));
    ranges
}

/// Whether an ordinary row order is the physical order within its one explicit place.
pub fn primary_order(predicate: &Predicate, order: &[OrderKey]) -> bool {
    !predicate.spans_places() && !predicate.has_membership()
        && order.len() <= 1 && order.iter().all(|key| key.column == Column::Id)
        && predicate.row_filter().and_then(seek::sought_unit).is_none()
}

/// Validates the shared physical cursor against the query's selected places.
pub(crate) fn check_cursor(predicate: &Predicate, after: Option<&Keyset>, temporal: bool) -> std::result::Result<(), String> {
    let Some(after) = after else { return Ok(()) };
    let (key, _) = primary_cursor(after, temporal)
        .ok_or("A primary row cursor holds a binary storage key and, for valid-time tables, a valid start")?;
    let (place, id) = rtdb_value::place::split_key(key).ok_or("Invalid primary row cursor key")?;
    if !(1..=crate::model::MAX_KEY_BYTES).contains(&place.len())
        || !(1..=crate::model::MAX_KEY_BYTES).contains(&id.len()) || !predicate.admits_place(place)
    {
        return Err("The primary row cursor must name a row key in the selected places".into());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, system_time: Timestamp, access: RowAccess<'_>,
    destinations: Option<&BTreeSet<Vec<u8>>>, additions: &[&Row],
    budget: &mut S::Budget, mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
    mut system_from_out: Option<&mut Vec<Option<i64>>>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>)> {
    let temporal = defined.def.valid_time();
    let spans_places = query.predicate.spans_places();
    let (project, limit, after, order) = match &query.shape {
        Shape::PrimaryRows { project, limit, after, .. } => (project, *limit, after.as_ref(), None),
        Shape::Rows { project, order, limit, after } => {
            if order.iter().any(|key| key.column != Column::Id) {
                return Err(unbounded("Rows needs a compatible ordered index for this order"));
            }
            if destinations.is_none() && !query.predicate.families.is_empty() {
                return Err(unbounded("An unindexed place family has no bounded row-key selector"));
            }
            if super::query_unit(query).is_some() {
                return Err(unbounded("A bounded unit lookup requires UnitRows"));
            }
            (project, *limit, after.as_ref(), Some(order.as_slice()))
        }
        _ => return Err(crate::query::other_shape()),
    };
    let id_order = order.filter(|order| !primary_order(&query.predicate, order));
    let reverse = order.and_then(|order| order.first()).is_some_and(|key| key.descending);
    let physical_after = after.filter(|_| id_order.is_none()).and_then(|after| primary_cursor(after, temporal));
    let limit = effective_limit(limit);
    let rows = NonZeroUsize::new(limit).ok_or_else(|| unbounded("A row page has a positive limit"))?;
    let restricted = access != RowAccess::All;
    // The places can be those of rows that a label hides, so their number does not refuse a reader whom one restricts.
    if !restricted && destinations.is_some_and(|places| places.len() > limit.saturating_add(1024)) {
        return Err(unbounded("The primary row window cannot open every selected destination"));
    }
    let mut takes = ranges(query, source.reads_point_cells(&defined.def.table.table_ref()), destinations, physical_after, reverse);
    // An expiry projection returns no declared column, so it may show the system columns of an expired row.
    let live_at = (!project.admits_expired()).then_some(system_time);
    let path = if id_order.is_none() { AccessPath::PrimaryKeySeek }
        else if query.predicate.every_place() { AccessPath::WholeTable }
        else { AccessPath::PlaceSeek };
    let keyset = |row: &Row| id_order.map_or_else(|| primary_keyset(row, temporal), |order| Keyset::of_page(order, row, spans_places, temporal));
    let expiry_instant = query.predicate.expiry_instant(system_time);
    let expires = |row: &Row| {
        let expiry = row.expires.map(Timestamp).filter(|expiry| *expiry > expiry_instant)?;
        (destinations.is_some() && query.predicate.valid.admits(&row.valid)).then_some(expiry)
    };
    let table = defined.def.table.table_ref();
    let mut additions = additions;
    // An order over places takes every candidate before it knows the first row of the page.
    let mut unordered = Vec::new();
    let (mut ordered_keys, mut ordered_slices) = (0usize, 0usize);
    let mut page = Vec::new();
    let mut page_bytes = max_page_bytes.map(PageBytes::new);
    let mut last = None;
    let mut erasure = AnswerErasure::default();
    let mut expiry: Option<Timestamp> = None;
    let (more_keys, frontier) = loop {
        let charged = budget.charged();
        let mut walk = PrimaryWalk::new(&takes, rows)?;
        let read = source.primary_rows(defined, &mut walk, query.predicate.valid, live_at, budget).await;
        // A row whose own slices fill a window is one that the reader may see. The page of a restricted reader ends before it.
        let mut too_large = None;
        let window = match read {
            Ok(window) => window,
            Err(error) => match walk.too_large.take() {
                Some(key) if restricted && error.code == rtdb_value::errors::ROW_PAGE_UNBOUNDED => {
                    too_large = Some((key, error));
                    RowWindow::new(rows)
                }
                _ => return Err(error),
            },
        };
        let window_charge = budget.charged().saturating_sub(charged);
        if let Some(work) = &mut work { work.path(path, None); }
        let more_keys = if too_large.is_some() { true } else { walk.unresolved()? };
        let frontier = walk.frontier().map(<[u8]>::to_vec);
        let window_keys = walk.candidates();
        let window_slices = window.rows.len();
        let mut candidates: Vec<_> = window.rows.into_iter().filter_map(|(version, (row, origin))| {
            let key = row.key();
            (!query.staged.edits(&key)).then_some((key, Some(version), (Cow::Owned(row), origin)))
        }).collect();
        // Staged::additions traverses its storage-key map in ascending order.
        // Liveness and clearance only filter that sequence. Keep the entire
        // frontier key in either direction, including a replacement slice.
        let (settled, unsettled) = if let Some((end, _)) = &too_large {
            split_additions(additions, reverse, |key| key != end.as_slice() && key_walk::settled(reverse, end, key))
        } else if more_keys {
            let end = frontier.as_deref().ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
            split_additions(additions, reverse, |key| key_walk::settled(reverse, end, key))
        } else {
            (additions, Default::default())
        };
        additions = unsettled;
        for &row in settled {
            candidates.push((row.key(), None, (Cow::Borrowed(row), super::AdapterOrigin::Staged)));
        }
        let mut kept = 0u64;
        if let Some(order) = id_order {
            kept = candidates.iter().filter(|(_, version, _)| version.is_some())
                .fold(0, |bytes, (_, _, (row, _))| bytes.saturating_add(row.held_bytes() as u64));
            (ordered_keys, ordered_slices) = (ordered_keys.saturating_add(window_keys), ordered_slices.saturating_add(window_slices));
            unordered.append(&mut candidates);
            // Only rows that the reader may see count here, so the refusal tells of no other row.
            if ordered_keys > limit.saturating_add(1) || ordered_slices > limit.saturating_add(1024)
                || matches!(after_window(more_keys, restricted), AfterWindow::EndsEarly)
            {
                return Err(unbounded("The cross-place id order does not fit one primary window; use PrimaryRows"));
            }
            if let Some((_, error)) = too_large { return Err(error); }
            if !more_keys {
                candidates = std::mem::take(&mut unordered);
                candidates.sort_by_cached_key(|(_, _, (row, _))| ReorderedRow { key: keyset(row), order });
                expiry = candidates.iter().filter_map(|(_, _, (row, _))| expires(row)).min();
            }
        } else {
            candidates.sort_unstable_by(|(left, _, (a, _)), (right, _, (b, _))| {
                primary_cmp(reverse, left, a.valid.from, (right, Some(b.valid.from)))
            });
        }
        for (key, version, (row, origin)) in candidates {
            if id_order.is_none() { expiry = [expiry, expires(&row)].into_iter().flatten().min(); }
            if physical_after.is_some_and(|bound| !primary_cmp(reverse, &key, row.valid.from, bound).is_gt())
                || id_order.zip(after).is_some_and(|(order, after)| !after.precedes_row(order, &row))
                || !query.predicate.valid.admits(&row.valid)
            {
                continue;
            }
            if let Some(work) = &mut work { work.examined(1, false); }
            match version {
                Some(version) => erasure.add_version(&table, version, &row.units, budget)?,
                None => erasure.add_units(&row, budget)?,
            }
            if !query.predicate.matches(&row) { continue; }
            if page.len() == limit {
                let (answer, erasure) = PrimaryProgress::at_last_row(last)?.project(page, erasure);
                return Ok((answer, expiry, erasure));
            }
            let next_key = keyset(&row);
            if let Some(bytes) = &mut page_bytes {
                let row_bytes = crate::query::checked_projected_hit_bytes(&row, project)
                    .and_then(|n| n.checked_add(if system_from_out.is_some() { 8 } else { 0 }));
                if !page_takes(bytes, row_bytes, crate::query::checked_keyset_bytes(&next_key))? {
                    let (answer, erasure) = PrimaryProgress::at_last_row(last)?.project(page, erasure);
                    return Ok((answer, expiry, erasure));
                }
            }
            last = Some(next_key);
            if let Some(times) = &mut system_from_out {
                times.push(version.map(|v| v.system_from));
            }
            if version.is_some() { kept = kept.saturating_add(row.held_bytes() as u64); }
            page.push((project.apply(row.into_owned()), origin));
        }
        if let Some((_, error)) = too_large {
            if last.is_none() { return Err(error); }
            let (answer, erasure) = PrimaryProgress::at_last_row(last)?.project(page, erasure);
            return Ok((answer, expiry, erasure));
        }
        match after_window(more_keys, restricted) {
            AfterWindow::GoesOn => {
                let frontier = frontier.ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
                // The rows that the page did not take are gone, so a page holds one window at a time.
                budget.release(window_charge.saturating_sub(kept));
                takes = ranges_after(takes, &frontier);
            }
            AfterWindow::Exhausted | AfterWindow::EndsEarly => break (more_keys, frontier),
        }
    };
    let last = if more_keys {
        let looked = after_key(&frontier.ok_or_else(|| unbounded("An unresolved window needs a settled key"))?, temporal);
        match &page_bytes {
            Some(bytes) if !bytes.ends_with(crate::query::checked_keyset_bytes(&looked)) => {
                // The last row was admitted with its own cursor.
                Some(last.ok_or_else(|| crate::errors::read_page_bytes_exceeded(bytes.cap()))?)
            }
            _ => Some(looked),
        }
    } else {
        None
    };
    let progress = PrimaryProgress::end_of_window(more_keys, last)?;
    let (answer, erasure) = progress.project(page, erasure);
    Ok((answer, expiry, erasure))
}

/// The staged rows that a window settles, and those after it. Both keep the ascending order of `additions`.
fn split_additions<'a, 'r>(
    additions: &'a [&'r Row], reverse: bool, settled: impl Fn(&[u8]) -> bool,
) -> (&'a [&'r Row], &'a [&'r Row]) {
    if reverse {
        let (after, before) = additions.split_at(additions.partition_point(|row| !settled(&row.key())));
        (before, after)
    } else {
        additions.split_at(additions.partition_point(|row| settled(&row.key())))
    }
}

enum PrimaryProgress {
    Exhausted,
    /// A row matches after the page. The cursor names the page's last row.
    Successor(Keyset),
    /// Keys are left that the page did not look at. The cursor names the last key that it did, a row of the page or not.
    Partial(Keyset),
}

impl PrimaryProgress {
    /// The end of a page that the row past it, or a row that fits no page, comes after.
    fn at_last_row(last: Option<Keyset>) -> Result<Self> {
        last.map(Self::Successor).ok_or_else(|| unbounded("A page that ends before a row has a last row"))
    }

    fn end_of_window(more_keys: bool, last: Option<Keyset>) -> Result<Self> {
        match (key_walk::window_end(more_keys, last.is_some()), last) {
            (WindowEnd::Exhausted, _) => Ok(Self::Exhausted),
            (WindowEnd::Partial, Some(last)) => Ok(Self::Partial(last)),
            _ => Err(unbounded("A page that leaves keys has to name the last one that it looked at")),
        }
    }

    fn parts(self, erasure: Option<AnswerErasure>) -> (Option<Keyset>, Option<RowEvidence>) {
        let (cursor, ended_early) = match self {
            Self::Exhausted => (None, false),
            Self::Successor(cursor) => (Some(cursor), false),
            Self::Partial(cursor) => (Some(cursor), true),
        };
        (cursor, erasure.map(|erasure| RowEvidence { erasure, ended_early }))
    }

    fn project(self, rows: Vec<AdapterRow>, erasure: AnswerErasure) -> (Answer<AdapterRow>, Option<RowEvidence>) {
        let (resume, evidence) = self.parts(Some(erasure));
        (Answer::Rows { rows, resume }, evidence)
    }
}

#[cfg(test)]
#[test]
fn primary_order_reverses_keys_but_preserves_the_whole_valid_timeline() {
    use std::cmp::Ordering::{Equal, Greater, Less};

    for reverse in [false, true] {
        let outward = if reverse { Less } else { Greater };
        assert_eq!(primary_cmp(reverse, b"ab", i64::MIN, (b"a", Some(i64::MAX))), outward);
        assert_eq!(primary_cmp(reverse, b"a\xff", 0, (b"a\x80", None)), outward);
        assert_eq!(primary_cmp(reverse, b"a", i64::MIN, (b"a", Some(i64::MAX))), Less);
        assert_eq!(primary_cmp(reverse, b"a", 0, (b"a", Some(-1))), Greater);
        assert_eq!(primary_cmp(reverse, b"a", -1, (b"a", Some(-1))), Equal);
        assert_eq!(primary_cmp(reverse, b"a", i64::MAX, (b"a", None)), Equal);
    }
}

#[cfg(test)]
#[test]
fn primary_walk_cannot_skip_or_repeat_a_range_or_key() {
    let point = |id: &[u8]| RowRange { place: None, keys: seek::row_point(id), reverse: false };
    let duplicate = [point(b"a"), point(b"a")];
    assert!(PrimaryWalk::new(&duplicate, NonZeroUsize::MIN).is_err());
    let ranges = [point(b"a"), point(b"z")];
    let mut walk = PrimaryWalk::new(&ranges, NonZeroUsize::MIN).unwrap();
    assert!(walk.drained(&ranges[1]).is_err());
    assert!(walk.observe(b"z", true).is_err());
    walk.observe(b"a", true).unwrap();
    assert!(walk.observe(b"a", true).is_err());
    walk.drained(&ranges[0]).unwrap();
    assert!(walk.drained(&ranges[0]).is_err());
    assert!(walk.unresolved().is_err());
    walk.observe(b"z", true).unwrap();
    assert!(walk.unresolved().unwrap());
    walk.drained(&ranges[1]).unwrap();
    assert!(!walk.unresolved().unwrap());

    let mut walk = PrimaryWalk::new(&ranges, NonZeroUsize::MIN).unwrap();
    assert!(!walk.end());
    assert!(walk.unresolved().is_err(), "a page without a key names no place to go on");
    walk.observe(b"a", false).unwrap();
    assert!(walk.end());
    assert!(walk.unresolved().unwrap());
    assert_eq!(walk.frontier(), Some(b"a".as_slice()));
}

#[cfg(test)]
#[test]
fn primary_progress_requires_a_bound_to_continue_and_proof_to_witness() {
    let bound = Keyset(vec![Value::Binary(vec![1])]);
    let partial = PrimaryProgress::end_of_window(true, Some(bound.clone())).unwrap();
    let (answer, evidence) = partial.project(Vec::new(), AnswerErasure::default());
    assert_eq!(answer, Answer::Rows { rows: Vec::new(), resume: Some(bound.clone()) });
    assert!(evidence.unwrap().ended_early);

    let (answer, evidence) = PrimaryProgress::Successor(bound.clone()).project(Vec::new(), AnswerErasure::default());
    assert_eq!(answer, Answer::Rows { rows: Vec::new(), resume: Some(bound) });
    assert!(!evidence.unwrap().ended_early);

    let exhausted = PrimaryProgress::end_of_window(false, None).unwrap();
    let (answer, evidence) = exhausted.project(Vec::new(), AnswerErasure::default());
    assert_eq!(answer, Answer::Rows { rows: Vec::new(), resume: None });
    assert!(!evidence.unwrap().ended_early);
    assert!(PrimaryProgress::end_of_window(true, None).is_err());
}

#[cfg(test)]
#[test]
fn row_window_max_history_edits_matches_admit_history_boundary() {
    for temporal in [false, true] {
        for remaining in [0, 1, 2, 3, 4, 1024, 1025] {
            let mut window = RowWindow::new(NonZeroUsize::MIN);
            window.edits = Budget::new(remaining);
            let max = window.max_history_edits(temporal);
            let mut at_max = RowWindow::new(NonZeroUsize::MIN);
            at_max.edits = Budget::new(remaining);
            assert!(at_max.admit_history(max, temporal).is_ok());

            let mut over_max = RowWindow::new(NonZeroUsize::MIN);
            over_max.edits = Budget::new(remaining);
            let err = over_max.admit_history(max + 1, temporal).unwrap_err();
            assert_eq!(err.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
        }
    }
}

#[cfg(test)]
#[test]
fn vectorized_filter_matches_scalar_semantics_across_types_nulls_and_fallbacks() {
    use arrow_array::{BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray, UInt64Array, FixedSizeBinaryArray, builder::{BinaryBuilder, ListBuilder}};
    use crate::model::{ColumnDef, ColumnType, F64, TableDef, TableName};

    let col = |name: &str, ty: ColumnType| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
    let def = TableDef {
        table: TableName::new("app", "vec_filter").unwrap(),
        columns: vec![
            col("flag", ColumnType::Bool),
            col("n", ColumnType::Int64),
            col("f", ColumnType::Float64),
            col("d", ColumnType::Decimal { precision: 10, scale: 2 }),
            col("s", ColumnType::Utf8),
        ],
        valid_mode: true.into(),
        expires: true,
        indexes: Vec::new(),
        place_by: None,
        domain: None,
    };
    let schema = arrow_read_schema(&def);
    let mut units_builder = ListBuilder::new(BinaryBuilder::new())
        .with_field(Arc::new(Field::new("item", DataType::Binary, false)));
    for row in 0..4 {
        if row == 0 || row == 2 {
            units_builder.values().append_value(b"another");
            units_builder.values().append_value(b"u");
        }
        units_builder.append(true);
    }
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BinaryArray::from_vec(vec![b"a", b"b", b"c", b"d"])),
            Arc::new(BinaryArray::from_vec(vec![b"p", b"p", b"p", b"p"])),
            Arc::new(units_builder.finish()),
            Arc::new(TimestampMicrosecondArray::from(vec![None, Some(100), Some(200), Some(300)]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![None, Some(150), None, Some(400)]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![None, Some(500), Some(600), None]).with_timezone("UTC")),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None, Some(true)])),
            Arc::new(Int64Array::from(vec![Some(10), Some(20), None, Some(30)])),
            Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), Some(f64::NAN), None])),
            Arc::new(Decimal128Array::from(vec![Some(100), Some(250), None, Some(500)]).with_precision_and_scale(10, 2).unwrap()),
            Arc::new(StringArray::from(vec![Some("alpha"), Some("alpine"), Some("beta"), None])),
            Arc::new(UInt64Array::from(vec![1, 2, 3, 4])),
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(vec![None::<&[u8]>; 4].into_iter(), 16).unwrap()),
        ],
    )
    .unwrap();

    // Int64 >= 20 AND NOT IsNull(flag) -> only row 1 (n=20, flag=false) and row 3 (n=30, flag=true)
    let f1 = Filter::And(vec![
        Filter::Compare { column: Column::Field("n".into()), op: Compare::Ge, value: Value::Int64(20) },
        Filter::Not(Box::new(Filter::IsNull(Column::Field("flag".into())))),
    ]);
    let query = Query {
        predicate: Predicate {
            table: def.table.clone(), places: [b"p".to_vec()].into(), families: BTreeSet::new(),
            valid: crate::filter::ValidSelect::All, filter: Some(f1.clone()),
        },
        shape: Shape::PrimaryRows {
            project: Projection::Columns(BTreeSet::new()),
            limit: 1,
            after: None,
            include_system_from: false,
        },
        staged: Default::default(), section_after: None,
    };
    let defined = Defined::fresh(def.clone());
    let plan = PrimaryColumnarPlan::try_new(&query, &defined, false, None, RowAccess::All).unwrap();
    fn walk_for<'a>(target: &'a PrimaryColumnarPlan<'_>) -> PrimaryWalk<'a> {
        let mut walk = target.walk().unwrap();
        walk.observe(&row_key(b"p", b"a"), true).unwrap();
        walk.observe(&row_key(b"p", b"b"), true).unwrap();
        walk
    }
    let cursor = position_keyset(row_key(b"p", b"b"), Some(100));
    assert!(query.check_row_page(&def, Some(&cursor)).is_ok());
    assert!(query.check_row_page(&def, Some(&position_keyset(row_key(b"p", b"b"), None))).is_err());
    let partial = plan.prefix(&batch.slice(0, 2), walk_for(&plan)).unwrap();
    let looked = position_keyset(row_key(b"p", b"b"), Some(i64::MAX));
    let early = Some(RowEvidence { ended_early: true, ..RowEvidence::default() });
    assert_eq!(partial.finish(Some(AnswerErasure::default())).unwrap(), (Some(looked.clone()), early.clone()));
    let empty = plan.prefix(&batch.slice(0, 0), walk_for(&plan)).unwrap();
    assert_eq!(empty.finish(Some(AnswerErasure::default())).unwrap(), (Some(looked.clone()), early.clone()));

    let mut resume_query = query.clone();
    resume_query.shape = Shape::PrimaryRows {
        project: Projection::Columns(BTreeSet::new()),
        limit: 1,
        after: None,
        include_system_from: true,
    };
    let resume_plan = PrimaryColumnarPlan::try_new(&resume_query, &defined, false, None, RowAccess::All).unwrap();
    assert!(resume_plan.include_system_from());
    let all_filtered = resume_plan.prefix(&batch.slice(0, 1), walk_for(&resume_plan)).unwrap();
    assert_eq!(all_filtered.finish(Some(AnswerErasure::default())).unwrap(), (Some(looked), early));
    let sf_schema = arrow_read_schema_with_system_from(&def);
    assert_eq!(sf_schema.fields().last().unwrap().name(), ARROW_SYSTEM_FROM);
    assert!(sf_schema.fields().last().unwrap().is_nullable());
    let mut drained = walk_for(&plan);
    drained.drained(&plan.ranges[0]).unwrap();
    let terminal = plan.prefix(&batch.slice(0, 2), drained).unwrap();
    assert_eq!(terminal.finish(Some(AnswerErasure::default())).unwrap(), (None, Some(RowEvidence::default())));

    let mut columns = batch.columns().to_vec();
    columns[0] = Arc::new(BinaryArray::from_vec(vec![b"a", b"b", b"b", b"b"]));
    columns[4] = Arc::new(TimestampMicrosecondArray::from(vec![None, Some(150), Some(250), Some(400)]).with_timezone("UTC"));
    let ties = RecordBatch::try_new(batch.schema(), columns).unwrap();
    let prefix = plan.prefix(&ties, walk_for(&plan)).unwrap();
    assert_eq!((prefix.output_end, prefix.examined_end), (3, 4));
    assert_eq!(prefix.finish(None).unwrap(), (Some(cursor), None));

    let filtered = filter_columnar_batch(&batch, &def, &f1).unwrap().unwrap();
    assert_eq!(filtered.num_rows(), 2);
    let ids = filtered.column(0).as_any().downcast_ref::<BinaryArray>().unwrap();
    assert_eq!(ids.value(0), b"b");
    assert_eq!(ids.value(1), b"d");

    // RTDB total order for Float64: -0.0 < +0.0 < NaN, NaN == NaN
    let f_neg = Filter::Compare { column: Column::Field("f".into()), op: Compare::Lt, value: Value::Float64(F64(0.0)) };
    let r_neg = filter_columnar_batch(&batch, &def, &f_neg).unwrap().unwrap();
    assert_eq!(r_neg.num_rows(), 1);
    assert_eq!(r_neg.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), b"a");

    let f_nan = Filter::Compare { column: Column::Field("f".into()), op: Compare::Eq, value: Value::Float64(F64(f64::NAN)) };
    let r_nan = filter_columnar_batch(&batch, &def, &f_nan).unwrap().unwrap();
    assert_eq!(r_nan.num_rows(), 1);
    assert_eq!(r_nan.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), b"c");

    // Prefix on Utf8 + ValidFrom (NULL -> i64::MIN)
    let f_pref = Filter::Prefix { column: Column::Field("s".into()), prefix: Value::Utf8("alp".into()) };
    assert_eq!(filter_columnar_batch(&batch, &def, &f_pref).unwrap().unwrap().num_rows(), 2);

    let f_vf = Filter::Compare { column: Column::ValidFrom, op: Compare::Eq, value: Value::Timestamp(i64::MIN) };
    let r_vf = filter_columnar_batch(&batch, &def, &f_vf).unwrap().unwrap();
    assert_eq!(r_vf.num_rows(), 1);
    assert_eq!(r_vf.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), b"a");

    let exclude = Filter::Not(Box::new(Filter::Contains {
        column: Column::Units, value: Value::Binary(b"u".to_vec()),
    }));
    let page = batch.slice(1, 3);
    let mask = evaluate_filter_mask(&page, &def, &exclude).unwrap().unwrap();
    assert_eq!(mask.set_indices().collect::<Vec<_>>(), vec![0, 2]);

    // Every vectorized filter and its negation selects the rows the row evaluator selects, the null rows included.
    let field = |name: &str| Column::Field(name.into());
    let tests = [
        Filter::Compare { column: field("n"), op: Compare::Gt, value: Value::Int64(20) },
        Filter::Compare { column: field("flag"), op: Compare::Eq, value: Value::Bool(true) },
        Filter::Compare { column: field("flag"), op: Compare::Ne, value: Value::Null },
        Filter::In { column: field("n"), values: vec![Value::Int64(20)] },
        Filter::In { column: field("n"), values: vec![] },
        Filter::In { column: field("n"), values: vec![Value::Int64(20), Value::Null] },
        Filter::Compare { column: field("n"), op: Compare::Gt, value: Value::Decimal { scale: 1, unscaled: 195 } },
        Filter::In { column: field("n"), values: vec![Value::Decimal { scale: 2, unscaled: 2000 }] },
        Filter::Compare { column: field("d"), op: Compare::Eq, value: Value::Decimal { scale: 2, unscaled: 250 } },
        Filter::Compare { column: field("d"), op: Compare::Eq, value: Value::Decimal { scale: 1, unscaled: 25 } },
        Filter::Compare { column: field("d"), op: Compare::Le, value: Value::Decimal { scale: 3, unscaled: 1005 } },
        Filter::Compare { column: field("d"), op: Compare::Eq, value: Value::Decimal { scale: 3, unscaled: 1005 } },
        Filter::Compare { column: field("d"), op: Compare::Lt, value: Value::Decimal { scale: 2, unscaled: i128::MAX } },
        Filter::Compare { column: field("d"), op: Compare::Ge, value: Value::Int64(5) },
        f_pref.clone(), f_nan.clone(), f_neg.clone(), Filter::IsNull(field("flag")),
    ];
    for test in &tests {
        for other in &tests {
            for filter in [
                Filter::Not(Box::new(test.clone())),
                Filter::Not(Box::new(Filter::And(vec![test.clone(), other.clone()]))),
                Filter::Not(Box::new(Filter::Or(vec![test.clone(), other.clone()]))),
            ] {
                let mask = evaluate_filter_mask(&batch, &def, &filter).unwrap().unwrap();
                for at in 0..batch.num_rows() {
                    let read = |column: &Column| {
                        let Column::Field(name) = column else { panic!("a field test reads {column:?}") };
                        let cells = batch.column_by_name(name).unwrap();
                        if cells.is_null(at) { return Value::Null; }
                        match name.as_str() {
                            "n" => Value::Int64(cells.as_any().downcast_ref::<Int64Array>().unwrap().value(at)),
                            "d" => Value::Decimal {
                                scale: 2, unscaled: cells.as_any().downcast_ref::<Decimal128Array>().unwrap().value(at),
                            },
                            "flag" => Value::Bool(cells.as_any().downcast_ref::<BooleanArray>().unwrap().value(at)),
                            "f" => Value::Float64(F64(cells.as_any().downcast_ref::<Float64Array>().unwrap().value(at))),
                            "s" => Value::Utf8(cells.as_any().downcast_ref::<StringArray>().unwrap().value(at).into()),
                            other => panic!("an unknown field {other}"),
                        }
                    };
                    assert_eq!(mask.value(at), filter.matches_columns(&read), "{filter:?} at {at}");
                }
            }
        }
    }

    // Identical physical bytes do not make a binary literal a typed id.
    let binary = Filter::In { column: Column::Id, values: vec![Value::Binary(b"a".to_vec())] };
    assert!(evaluate_filter_mask(&batch, &def, &binary).is_none());
    let f_fallback = Filter::Contains { column: Column::Units, value: Value::Id(b"u".to_vec()) };
    assert!(!filter_supports_vectorized(&f_fallback, &def));
    assert!(filter_columnar_batch(&batch, &def, &f_fallback).is_none());
}

struct ReorderedRow<'a> {
    key: Keyset,
    order: &'a [OrderKey],
}

impl PartialEq for ReorderedRow<'_> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl Eq for ReorderedRow<'_> {}

impl PartialOrd for ReorderedRow<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for ReorderedRow<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { Keyset::compare(self.order, &self.key, &other.key) }
}
