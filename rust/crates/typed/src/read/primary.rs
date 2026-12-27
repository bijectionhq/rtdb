use std::{borrow::Cow, collections::BTreeSet, num::NonZeroUsize, sync::Arc};

use arrow_array::{
    Array, BinaryArray, BooleanArray, RecordBatch, TimestampMicrosecondArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use arrow_select::filter::filter_record_batch;
use rtdb_index::projection::VersionId;
use {rtdb_value::{budget::Budget, error::{Anomaly, Result}, index_key::KeyRange, place::row_key, timestamp::Timestamp}, rtdb_domain::scope::RowAccess};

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
    AccessPath, AdapterRow, Admission, QueryWork, SectionSource,
    after_window::{AfterWindow, after_window},
    page_bytes::PageBytes,
    page_room::{WalkCount, history_cost},
    page_takes, primary_cmp,
    walk_ranges::{owed_ranges, page_cut, walks_in_order},
    window_rows::{in_walk, split_staged},
};
pub use super::walk_ranges::RowRange;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod primary_step;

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

pub(super) fn arrow_timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

pub(super) fn arrow_point_fields() -> Fields {
    Fields::from(vec![
        Field::new("lon", DataType::Float64, false),
        Field::new("lat", DataType::Float64, false),
    ])
}

fn arrow_complex_type(ty: &ColumnType) -> DataType {
    match ty {
        ColumnType::Vector { dims } => DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Float32, false)),
            i32::from(*dims),
        ),
        ColumnType::Point => DataType::Struct(arrow_point_fields()),
        ColumnType::List(element) => DataType::List(Arc::new(arrow_field("item", element, true))),
        ColumnType::Struct(fields) => DataType::Struct(arrow_struct_fields(fields)),
        _ => DataType::Binary,
    }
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
        other => arrow_complex_type(other),
    }
}

pub(super) fn arrow_struct_fields(fields: &[FieldType]) -> Fields {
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

fn prefix_supports_vectorized(column: &Column, prefix: &Value, def: &TableDef) -> bool {
    let field_ty = match column {
        Column::Field(name) => def.column(name).map(|c| &c.ty),
        _ => None,
    };
    primary_step::vectorized_prefix_admitted(
        matches!(column, Column::Id),
        matches!(field_ty, Some(ColumnType::Utf8)),
        matches!(field_ty, Some(ColumnType::Binary | ColumnType::Id)),
        matches!(prefix, Value::Utf8(_)),
        matches!(prefix, Value::Binary(_)),
    )
}

fn is_null_supports_vectorized(column: &Column, def: &TableDef) -> bool {
    match column {
        Column::Id | Column::Units | Column::ValidFrom | Column::ValidTo | Column::Expires => true,
        Column::Field(name) => def.column(name).is_some(),
    }
}

fn compare_or_in_vectorized(column: &Column, values: &[Value], def: &TableDef) -> bool {
    let col_ok = column_supports_scalar_vectorized(column, def);
    values.iter().all(|v| primary_step::vectorized_operand_admitted(
        col_ok, v.is_null(), value_matches_vectorized_column(column, v, def),
    ))
}

fn filter_leaf_vectorized(filter: &Filter, def: &TableDef) -> bool {
    match filter {
        Filter::Compare { column, value, .. } => compare_or_in_vectorized(column, std::slice::from_ref(value), def),
        Filter::In { column, values } => compare_or_in_vectorized(column, values, def),
        Filter::Prefix { column, prefix } => prefix_supports_vectorized(column, prefix, def),
        Filter::IsNull(column) => is_null_supports_vectorized(column, def),
        Filter::Contains { column, value } => primary_step::vectorized_contains_admitted(
            matches!(column, Column::Units), matches!(value, Value::Binary(_)), def.table.is_retention_hold(),
        ),
        _ => false,
    }
}

/// Whether `filter` can be evaluated vectorized over a wire-schema `RecordBatch` without falling back to `Row`.
pub fn filter_supports_vectorized(filter: &Filter, def: &TableDef) -> bool {
    match filter {
        Filter::And(terms) | Filter::Or(terms) => terms.iter().all(|t| filter_supports_vectorized(t, def)),
        Filter::Not(inner) => filter_supports_vectorized(inner, def),
        leaf => filter_leaf_vectorized(leaf, def),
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
    if primary_step::filter_batch_keeps_all(mask.count_set_bits(), batch.num_rows()) {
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
            ranges: owed_ranges(&plan.ranges, frontier, false),
            room: plan.room.saturating_sub(*shown),
            last_shown: last.clone(),
            ..*plan
        })
    }
}

impl<'a> PrimaryColumnarPlan<'a> {
    fn columnar_shape_parts(
        query: &'a Query,
        destinations: Option<&BTreeSet<Vec<u8>>>,
    ) -> Option<(&'a Projection, u32, Option<&'a Keyset>, Option<&'a [OrderKey]>, bool)> {
        match &query.shape {
            Shape::PrimaryRows { project, limit, after, include_system_from } => {
                Some((project, *limit, after.as_ref(), None, *include_system_from))
            }
            Shape::Rows { project, order, limit, after } => {
                if !primary_order(&query.predicate, order) { return None; }
                if destinations.is_none() && !query.predicate.families.is_empty() { return None; }
                Some((project, *limit, after.as_ref(), Some(order.as_slice()), false))
            }
            _ => None,
        }
    }

    fn columnar_filter_and_cursor(
        query: &'a Query,
        defined: &'a Defined,
        project: &Projection,
        after: Option<&'a Keyset>,
    ) -> Option<Option<(&'a [u8], Option<i64>)>> {
        if project.admits_expired() { return None; }
        if let Some(filter) = query.predicate.row_filter() && !filter_supports_vectorized(filter, &defined.def) {
            return None;
        }
        match after {
            Some(cursor) => Some(Some(primary_cursor(cursor, defined.def.valid_time())?)),
            None => Some(None),
        }
    }

    /// Returns `Some(plan)` when `query` can run end-to-end on the direct columnar Arrow path.
    pub fn try_new(
        query: &'a Query,
        defined: &'a Defined,
        placed: bool,
        destinations: Option<&BTreeSet<Vec<u8>>>,
        access: RowAccess<'_>,
    ) -> Option<Self> {
        if !primary_step::columnar_plan_precheck(
            query.staged.is_empty(), query.predicate.has_membership(), query.predicate.table.is_retention_hold(),
        ) { return None; }
        let (project, limit, after, order, include_system_from) = Self::columnar_shape_parts(query, destinations)?;
        let after = Self::columnar_filter_and_cursor(query, defined, project, after)?;
        let reverse = order.and_then(|order| order.first()).is_some_and(|key| key.descending);
        let limit = effective_limit(limit);
        if !primary_step::destinations_within_window(destinations.map(BTreeSet::len), limit, false) { return None; }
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

    /// Refuses a window whose slices are not in the order of the page, or that holds one twice.
    pub fn check_order<'s>(&self, slices: impl Iterator<Item = (&'s [u8], i64)>) -> Result<()> {
        in_walk(self.reverse, &slices.collect::<Vec<_>>()).then_some(()).ok_or_else(disordered)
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

    fn prefix_end(&self, walk: &PrimaryWalk<'_>, more: bool, shown: usize, has_successor: bool, last: Option<Keyset>) -> Result<PrefixEnd> {
        if has_successor {
            return Ok(PrefixEnd::Page(PrimaryProgress::Successor(
                last.ok_or_else(|| unbounded("A matching successor requires a page position"))?,
            )));
        }
        match after_window(more, self.restricted) {
            AfterWindow::GoesOn => Ok(PrefixEnd::Window {
                frontier: walk.frontier().ok_or_else(|| unbounded("An unresolved window needs a settled key"))?.to_vec(),
                shown,
                last,
            }),
            AfterWindow::Exhausted | AfterWindow::EndsEarly => {
                let looked = walk.frontier().filter(|_| more);
                Ok(PrefixEnd::Page(PrimaryProgress::end_of_window(
                    more, looked.map(|key| after_key(key, self.defined.def.valid_time())),
                )?))
            }
        }
    }

    /// Compute the last emitted ordinal and first extra match in one traversal.
    pub fn prefix(&self, batch: &RecordBatch, walk: PrimaryWalk<'_>) -> Result<PrimaryPrefix> {
        if !std::ptr::eq(walk.ranges, self.ranges.as_slice()) {
            return Err(unbounded("Primary traversal belongs to a different plan"));
        }
        let more = walk.unresolved()?;
        let mask = self.predicate.row_filter()
            .map(|filter| masked(&Page { batch, def: &self.defined.def }, filter, true)).transpose()?;
        let hits = mask.as_ref().map(|bits| bits.set_indices().take(self.room.saturating_add(1)).collect::<Vec<_>>());
        let cut = page_cut(hits.as_deref(), batch.num_rows(), self.room);
        let output_end = match cut.successor { Some(s) => s, None => batch.num_rows() };
        let examined_end = primary_step::prefix_examined_end(output_end, cut.successor.is_some());
        let last = match cut.last {
            Some(last) => Some(self.resume_keyset(batch, last)?),
            None => self.last_shown.clone(),
        };
        let end = self.prefix_end(&walk, more, cut.shown, cut.successor.is_some(), last)?;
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
        if !walks_in_order(ranges) { return Err(unbounded("Primary ranges overlap or are out of order")); }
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
        let allowance = primary_step::row_window_allowance(limit.get());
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

fn disordered() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A window of rows is not in the order of its page")
}

pub(super) fn unbounded(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, message)
}

pub fn require_primary_ranges(query: &Query) -> Result<()> {
    if !primary_step::primary_ranges_admitted(
        matches!(query.shape, Shape::PrimaryRows { .. }),
        query.predicate.has_membership(),
        query.predicate.families.is_empty(),
    ) {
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
    primary_position(cursor).filter(|(_, start)| primary_step::primary_cursor_matches_mode(start.is_some(), temporal))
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

fn compare_key_side(op: Compare) -> Option<KeyIs> {
    match op {
        Compare::Eq => Some(KeyIs::At),
        Compare::Gt => Some(KeyIs::Above),
        Compare::Ge => Some(KeyIs::AtOrAbove),
        Compare::Lt => Some(KeyIs::Below),
        Compare::Le => Some(KeyIs::AtOrBelow),
        Compare::Ne => None,
    }
}

fn narrow_place_range(range: KeyRange, place: &[u8], term: &Filter) -> KeyRange {
    match term {
        Filter::Compare { column: Column::Id, op, value: Value::Id(id) } => {
            match compare_key_side(*op) {
                Some(side) => key_walk::compared(range, side, row_key(place, id)),
                None => range,
            }
        }
        Filter::Prefix { column: Column::Id, prefix: Value::Binary(prefix) } => {
            key_walk::begun(range, row_key(place, prefix))
        }
        _ => range,
    }
}

/// Intersect the explicit place's bounds with conjuncts on its id.
pub(super) fn place_range(predicate: &Predicate, place: &[u8]) -> KeyRange {
    let mut range = seek::place_rows(place);
    let terms = match predicate.row_filter() {
        Some(Filter::And(terms)) => terms.as_slice(),
        Some(term) => std::slice::from_ref(term),
        None => &[],
    };
    for term in terms {
        range = narrow_place_range(range, place, term);
    }
    range
}

fn initial_row_ranges(
    query: &Query, placed: bool, destinations: Option<&BTreeSet<Vec<u8>>>, reverse: bool,
) -> Vec<RowRange> {
    let predicate = &query.predicate;
    if let Some(keys) = super::point_keys(query, placed) {
        return keys.into_iter().map(|(place, id)| {
            let key = row_key(&place, &id);
            let end = seek::after_row(&key);
            RowRange { keys: (key, end), place: Some(place), reverse }
        }).collect();
    }
    if predicate.every_place() && destinations.is_none() {
        return vec![RowRange { place: None, keys: seek::whole_range(), reverse }];
    }
    let places = match destinations { Some(places) => places, None => &predicate.places };
    places.iter().map(|place| RowRange {
        place: Some(place.clone()), keys: place_range(predicate, place), reverse,
    }).collect()
}

fn ranges(
    query: &Query, placed: bool, destinations: Option<&BTreeSet<Vec<u8>>>,
    after: Option<(&[u8], Option<i64>)>, reverse: bool,
) -> Vec<RowRange> {
    let mut ranges = initial_row_ranges(query, placed, destinations, reverse);
    if let Some((key, valid_start)) = after { ranges = owed_ranges(&ranges, key, valid_start.is_some()); }
    ranges.retain(|range| key_walk::open(&range.keys.0, &range.keys.1));
    ranges.sort_unstable_by(|left, right| left.keys.0.cmp(&right.keys.0));
    if reverse { ranges.reverse(); }
    ranges
}

/// Whether an ordinary row order is the physical order within its one explicit place.
pub fn primary_order(predicate: &Predicate, order: &[OrderKey]) -> bool {
    primary_step::primary_order_eligible(
        predicate.spans_places(),
        predicate.has_membership(),
        order.len(),
        order.iter().all(|key| key.column == Column::Id),
        predicate.row_filter().and_then(seek::sought_posting).is_some(),
    )
}

/// Validates the shared physical cursor against the query's selected places.
pub(crate) fn check_cursor(predicate: &Predicate, after: Option<&Keyset>, temporal: bool) -> std::result::Result<(), String> {
    let Some(after) = after else { return Ok(()) };
    let (key, _) = primary_cursor(after, temporal)
        .ok_or("A primary row cursor holds a binary storage key and, for valid-time tables, a valid start")?;
    if crate::query::binding::row_named(key, crate::model::MAX_KEY_BYTES).is_none_or(|(place, _)| !predicate.admits_place(place)) {
        return Err("The primary row cursor must name a row key in the selected places".into());
    }
    Ok(())
}

type CandidateRow<'a> = (Vec<u8>, Option<VersionId>, (Cow<'a, Row>, super::AdapterOrigin));

struct PrimaryAnswerCtx<'a> {
    defined: &'a Defined,
    query: &'a Query,
    project: &'a Projection,
    limit: usize,
    rows: NonZeroUsize,
    temporal: bool,
    spans_places: bool,
    restricted: bool,
    reverse: bool,
    id_order: Option<&'a [OrderKey]>,
    after: Option<&'a Keyset>,
    physical_after: Option<(&'a [u8], Option<i64>)>,
    live_at: Option<Timestamp>,
    path: AccessPath,
    expiry_instant: Timestamp,
    has_destinations: bool,
    table: rtdb_value::id::TableRef,
}

impl<'a> PrimaryAnswerCtx<'a> {
    fn keyset(&self, row: &Row) -> Keyset {
        match self.id_order {
            Some(order) => Keyset::of_page(order, row, self.spans_places, self.temporal),
            None => primary_keyset(row, self.temporal),
        }
    }

    fn row_expiry(&self, row: &Row) -> Option<Timestamp> {
        let expiry = row.expires.map(Timestamp).filter(|expiry| *expiry > self.expiry_instant)?;
        (self.has_destinations && self.query.predicate.valid.admits(&row.valid)).then_some(expiry)
    }

    fn skip_candidate(&self, key: &[u8], row: &Row) -> bool {
        self.physical_after.is_some_and(|bound| !primary_cmp(self.reverse, key, row.valid.from, bound).is_gt())
            || self.id_order.zip(self.after).is_some_and(|(order, after)| !after.precedes_row(order, row))
            || !self.query.predicate.valid.admits(&row.valid)
    }
}

struct CrossPlaceState<'a> {
    additions: &'a [&'a Row],
    unordered: Vec<CandidateRow<'a>>,
    ordered_keys: usize,
    ordered_slices: usize,
}

struct WindowFetched<'a> {
    more_keys: bool,
    frontier: Option<Vec<u8>>,
    too_large: Option<(Vec<u8>, Anomaly)>,
    window_charge: u64,
    window_keys: usize,
    window_slices: usize,
    candidates: Vec<CandidateRow<'a>>,
}

fn answer_shape_parts<'a>(
    query: &'a Query,
    destinations: Option<&BTreeSet<Vec<u8>>>,
) -> Result<(&'a Projection, u32, Option<&'a Keyset>, Option<&'a [OrderKey]>)> {
    match &query.shape {
        Shape::PrimaryRows { project, limit, after, .. } => Ok((project, *limit, after.as_ref(), None)),
        Shape::Rows { project, order, limit, after } => {
            if order.iter().any(|key| key.column != Column::Id) {
                return Err(unbounded("Rows needs a compatible ordered index for this order"));
            }
            if destinations.is_none() && !query.predicate.families.is_empty() {
                return Err(unbounded("An unindexed place family has no bounded row-key selector"));
            }
            if super::query_posting(query).is_some() {
                return Err(unbounded("A bounded unit lookup requires UnitRows"));
            }
            Ok((project, *limit, after.as_ref(), Some(order.as_slice())))
        }
        _ => Err(crate::query::other_shape()),
    }
}

fn primary_access_path(has_id_order: bool, every_place: bool) -> AccessPath {
    match primary_step::choose_primary_access_path(has_id_order, every_place) {
        primary_step::PrimaryAccessPathKind::PrimaryKeySeek => AccessPath::PrimaryKeySeek,
        primary_step::PrimaryAccessPathKind::WholeTable => AccessPath::WholeTable,
        primary_step::PrimaryAccessPathKind::PlaceSeek => AccessPath::PlaceSeek,
    }
}

fn split_window_staged<'a>(
    additions: &'a [&'a Row],
    reverse: bool,
    too_large: Option<&(Vec<u8>, Anomaly)>,
    more_keys: bool,
    frontier: Option<&[u8]>,
) -> Result<(&'a [&'a Row], &'a [&'a Row])> {
    if let Some((end, _)) = too_large {
        Ok(split_staged(additions, reverse, end, false, |row| row.key()))
    } else if more_keys {
        let end = frontier.ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
        Ok(split_staged(additions, reverse, end, true, |row| row.key()))
    } else {
        Ok((additions, Default::default()))
    }
}

fn filter_window_candidates<'a>(
    ctx: &PrimaryAnswerCtx<'a>,
    candidates: Vec<CandidateRow<'a>>,
    expiry: &mut Option<Timestamp>,
    work: &mut Option<&mut QueryWork>,
) -> Vec<CandidateRow<'a>> {
    let mut kept = Vec::with_capacity(candidates.len());
    for (key, version, (row, origin)) in candidates {
        if ctx.id_order.is_none() { *expiry = [*expiry, ctx.row_expiry(&row)].into_iter().flatten().min(); }
        if ctx.skip_candidate(&key, &row) { continue; }
        if let Some(work) = work { work.examined(1, false); }
        kept.push((key, version, (row, origin)));
    }
    kept
}

fn prepare_window_candidates<'a>(
    ctx: &PrimaryAnswerCtx<'a>,
    cross: &mut CrossPlaceState<'a>,
    fetched: &mut WindowFetched<'a>,
    expiry: &mut Option<Timestamp>,
    work: &mut Option<&mut QueryWork>,
) -> Result<(Vec<CandidateRow<'a>>, u64)> {
    let mut candidates = std::mem::take(&mut fetched.candidates);
    let (settled, unsettled) = split_window_staged(
        cross.additions, ctx.reverse, fetched.too_large.as_ref(), fetched.more_keys, fetched.frontier.as_deref(),
    )?;
    cross.additions = unsettled;
    for &row in settled {
        candidates.push((row.key(), None, (Cow::Borrowed(row), super::AdapterOrigin::Staged)));
    }
    let (ordered, kept) = if let Some(order) = ctx.id_order {
        prepare_cross_place_candidates(ctx, cross, fetched, candidates, order, expiry)?
    } else {
        candidates.sort_unstable_by(|(left, _, (a, _)), (right, _, (b, _))| {
            primary_cmp(ctx.reverse, left, a.valid.from, (right, Some(b.valid.from)))
        });
        let batch: Vec<_> = candidates.iter().map(|(key, _, (row, _))| (key.as_slice(), row.valid.from)).collect();
        if !in_walk(ctx.reverse, &batch) { return Err(disordered()); }
        (candidates, 0)
    };
    Ok((filter_window_candidates(ctx, ordered, expiry, work), kept))
}

fn prepare_cross_place_candidates<'a>(
    ctx: &PrimaryAnswerCtx<'a>,
    cross: &mut CrossPlaceState<'a>,
    fetched: &mut WindowFetched<'a>,
    mut candidates: Vec<CandidateRow<'a>>,
    order: &'a [OrderKey],
    expiry: &mut Option<Timestamp>,
) -> Result<(Vec<CandidateRow<'a>>, u64)> {
    let kept = candidates.iter().filter(|(_, version, _)| version.is_some())
        .fold(0u64, |bytes, (_, _, (row, _))| bytes.saturating_add(row.held_bytes() as u64));
    cross.ordered_keys = cross.ordered_keys.saturating_add(fetched.window_keys);
    cross.ordered_slices = cross.ordered_slices.saturating_add(fetched.window_slices);
    cross.unordered.append(&mut candidates);
    let ends_early = matches!(after_window(fetched.more_keys, ctx.restricted), AfterWindow::EndsEarly);
    if !primary_step::cross_place_order_within_window(cross.ordered_keys, cross.ordered_slices, ctx.limit, ends_early) {
        return Err(unbounded("The cross-place id order does not fit one primary window; use PrimaryRows"));
    }
    if let Some((_, error)) = fetched.too_large.take() { return Err(error); }
    if !fetched.more_keys {
        candidates = std::mem::take(&mut cross.unordered);
        candidates.sort_by_cached_key(|(_, _, (row, _))| ReorderedRow { key: ctx.keyset(row), order });
        *expiry = candidates.iter().filter_map(|(_, _, (row, _))| ctx.row_expiry(row)).min();
    }
    Ok((candidates, kept))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, system_time: Timestamp, access: RowAccess<'_>,
    destinations: Option<&BTreeSet<Vec<u8>>>, additions: &[&Row],
    budget: &mut S::Budget, work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
    system_from_out: Option<&mut Vec<Option<i64>>>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>)> {
    let temporal = defined.def.valid_time();
    let (project, limit, after, order) = answer_shape_parts(query, destinations)?;
    let id_order = order.filter(|order| !primary_order(&query.predicate, order));
    let reverse = order.and_then(|order| order.first()).is_some_and(|key| key.descending);
    let physical_after = after.filter(|_| id_order.is_none()).and_then(|after| primary_cursor(after, temporal));
    let limit = effective_limit(limit);
    let rows = NonZeroUsize::new(limit).ok_or_else(|| unbounded("A row page has a positive limit"))?;
    let restricted = access != RowAccess::All;
    if !primary_step::destinations_within_window(destinations.map(BTreeSet::len), limit, restricted) {
        return Err(unbounded("The primary row window cannot open every selected destination"));
    }
    let mut takes = ranges(query, source.reads_point_cells(&defined.def.table.table_ref()), destinations, physical_after, reverse);
    let ctx = PrimaryAnswerCtx {
        defined, query, project, limit, rows, temporal, spans_places: query.predicate.spans_places(),
        restricted, reverse, id_order, after, physical_after,
        live_at: (!project.admits_expired()).then_some(system_time),
        path: primary_access_path(id_order.is_some(), query.predicate.every_place()),
        expiry_instant: query.predicate.expiry_instant(system_time),
        has_destinations: destinations.is_some(),
        table: defined.def.table.table_ref(),
    };
    let cross = CrossPlaceState { additions, unordered: Vec::new(), ordered_keys: 0, ordered_slices: 0 };
    resolve_page_break(answer_loop(source, &ctx, &mut takes, cross, max_page_bytes, budget, work, system_from_out).await)
}

enum PageBreak {
    Anomaly(Anomaly),
    AtLast(Box<(Option<Keyset>, Vec<AdapterRow>, AnswerErasure, Option<Timestamp>)>),
}

impl From<Anomaly> for PageBreak {
    fn from(error: Anomaly) -> Self { Self::Anomaly(error) }
}

fn resolve_page_break(
    result: std::result::Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>), PageBreak>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>)> {
    match result {
        Ok(done) => Ok(done),
        Err(PageBreak::Anomaly(error)) => Err(error),
        Err(PageBreak::AtLast(state)) => finish_at_last(state.0, state.1, state.2, state.3),
    }
}

fn unwrap_window_read(
    read: Result<RowWindow>,
    walk: &mut PrimaryWalk<'_>,
    rows: NonZeroUsize,
    restricted: bool,
) -> Result<(RowWindow, Option<(Vec<u8>, Anomaly)>)> {
    match read {
        Ok(window) => Ok((window, None)),
        Err(error) => match walk.too_large.take() {
            Some(key) if restricted && error.code == rtdb_value::errors::ROW_PAGE_UNBOUNDED => {
                Ok((RowWindow::new(rows), Some((key, error))))
            }
            _ => Err(error),
        },
    }
}

async fn answer_fetch_window<'a, S: SectionSource>(
    source: &S,
    ctx: &PrimaryAnswerCtx<'a>,
    takes: Vec<RowRange>,
    budget: &mut S::Budget,
    work: &mut Option<&mut QueryWork>,
) -> Result<(Vec<RowRange>, WindowFetched<'a>)> {
    let (defined, query, rows, live_at) = (ctx.defined, ctx.query, ctx.rows, ctx.live_at);
    let charged = budget.charged();
    let mut walk = PrimaryWalk::new(&takes, rows)?;
    let read = source.primary_rows(defined, &mut walk, query.predicate.valid, live_at, budget).await;
    let (window, too_large) = unwrap_window_read(read, &mut walk, rows, ctx.restricted)?;
    let window_charge = budget.charged().saturating_sub(charged);
    if let Some(work) = work { work.path(ctx.path, None); }
    let more_keys = if too_large.is_some() { true } else { walk.unresolved()? };
    let frontier = walk.frontier().map(<[u8]>::to_vec);
    let (window_keys, window_slices) = (walk.candidates(), window.rows.len());
    drop(walk);
    let candidates = window.rows.into_iter().filter_map(|(version, (row, origin))| {
        let key = row.key();
        (!query.staged.edits(&key)).then_some((key, Some(version), (Cow::Owned(row), origin)))
    }).collect();
    Ok((takes, WindowFetched { more_keys, frontier, too_large, window_charge, window_keys, window_slices, candidates }))
}

#[allow(clippy::too_many_arguments)]
fn answer_admit_page_row<'a>(
    ctx: &PrimaryAnswerCtx<'a>,
    page_bytes: &mut Option<PageBytes>,
    page: &mut Vec<AdapterRow>,
    last: &mut Option<Keyset>,
    erasure: &mut AnswerErasure,
    expiry: Option<Timestamp>,
    version: Option<VersionId>,
    row: Cow<'a, Row>,
    origin: super::AdapterOrigin,
    system_from_out: &mut Option<&mut Vec<Option<i64>>>,
    kept: &mut u64,
) -> std::result::Result<(), PageBreak> {
    let next_key = ctx.keyset(&row);
    if let Some(bytes) = page_bytes {
        let extra = primary_step::system_from_extra_bytes(system_from_out.is_some());
        let row_bytes = crate::query::checked_projected_hit_bytes(&row, ctx.project)
            .and_then(|n| n.checked_add(extra as u64));
        if !page_takes(bytes, row_bytes, crate::query::checked_keyset_bytes(&next_key))? {
            return Err(PageBreak::AtLast(Box::new((
                last.take(), std::mem::take(page), std::mem::take(erasure), expiry,
            ))));
        }
    }
    *last = Some(next_key);
    if let Some(times) = system_from_out { times.push(version.map(|v| v.system_from)); }
    if version.is_some() { *kept = kept.saturating_add(row.held_bytes() as u64); }
    page.push((ctx.project.apply(row.into_owned()), origin));
    Ok(())
}

fn finish_at_last(
    last: Option<Keyset>, page: Vec<AdapterRow>, erasure: AnswerErasure, expiry: Option<Timestamp>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>)> {
    let (answer, erasure) = PrimaryProgress::at_last_row(last)?.project(page, erasure);
    Ok((answer, expiry, erasure))
}

fn check_too_large(
    too_large: Option<(Vec<u8>, Anomaly)>,
    last: &mut Option<Keyset>,
    page: &mut Vec<AdapterRow>,
    erasure: &mut AnswerErasure,
    expiry: Option<Timestamp>,
) -> std::result::Result<(), PageBreak> {
    let Some((_, error)) = too_large else { return Ok(()); };
    if last.is_none() { return Err(PageBreak::Anomaly(error)); }
    Err(PageBreak::AtLast(Box::new((
        last.take(), std::mem::take(page), std::mem::take(erasure), expiry,
    ))))
}

#[allow(clippy::too_many_arguments)]
async fn answer_loop<'a, S: SectionSource>(
    source: &S,
    ctx: &PrimaryAnswerCtx<'a>,
    takes_slot: &mut Vec<RowRange>,
    mut cross: CrossPlaceState<'a>,
    max_page_bytes: Option<u64>,
    budget: &mut S::Budget,
    mut work: Option<&mut QueryWork>,
    mut system_from_out: Option<&mut Vec<Option<i64>>>,
) -> std::result::Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>), PageBreak> {
    let mut takes = std::mem::take(takes_slot);
    let (query, table, limit, restricted) = (ctx.query, ctx.table.clone(), ctx.limit, ctx.restricted);
    let (mut page, mut page_bytes, mut last, mut erasure, mut expiry) =
        (Vec::new(), max_page_bytes.map(PageBytes::new), None, AnswerErasure::default(), None);
    let tests = crate::filter::SpatialTests::new(&query.predicate).map_err(super::invalid_predicate)?;
    let (more_keys, frontier) = loop {
        let (returned, mut fetched) = answer_fetch_window(source, ctx, takes, budget, &mut work).await?;
        takes = returned;
        let (candidates, mut kept) = prepare_window_candidates(ctx, &mut cross, &mut fetched, &mut expiry, &mut work)?;
        for (_, version, (row, origin)) in candidates {
            match version {
                Some(version) => erasure.add_version(&table, version, &row.units, budget)?,
                None => erasure.add_units(&row, budget)?,
            }
            if !tests.check(&row)? { continue; }
            if page.len() == limit {
                let (answer, erasure) = PrimaryProgress::at_last_row(last)?.project(page, erasure);
                return Ok((answer, expiry, erasure));
            }
            answer_admit_page_row(ctx, &mut page_bytes, &mut page, &mut last, &mut erasure, expiry, version, row, origin, &mut system_from_out, &mut kept)?;
        }
        check_too_large(fetched.too_large, &mut last, &mut page, &mut erasure, expiry)?;
        let (more_keys, frontier) = (fetched.more_keys, fetched.frontier);
        match after_window(more_keys, restricted) {
            AfterWindow::GoesOn => {
                let frontier = frontier.ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
                budget.release(primary_step::unkept_window_release(fetched.window_charge, kept));
                takes = owed_ranges(&takes, &frontier, false);
            }
            AfterWindow::Exhausted | AfterWindow::EndsEarly => break (more_keys, frontier),
        }
    };
    Ok(answer_finish(ctx, page, page_bytes, last, erasure, expiry, more_keys, frontier)?)
}

#[allow(clippy::too_many_arguments)]
fn answer_finish(
    ctx: &PrimaryAnswerCtx<'_>,
    page: Vec<AdapterRow>,
    page_bytes: Option<PageBytes>,
    last: Option<Keyset>,
    erasure: AnswerErasure,
    expiry: Option<Timestamp>,
    more_keys: bool,
    frontier: Option<Vec<u8>>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>, Option<RowEvidence>)> {
    let last = if more_keys {
        let looked = after_key(&frontier.ok_or_else(|| unbounded("An unresolved window needs a settled key"))?, ctx.temporal);
        match &page_bytes {
            Some(bytes) if !bytes.ends_with(crate::query::checked_keyset_bytes(&looked)) => {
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
    assert!(query.check_row_page(&def, Some(&position_keyset(row_key(b"q", b"b"), Some(100)))).is_err());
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
