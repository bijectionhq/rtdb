use std::{borrow::Cow, collections::BTreeSet, num::NonZeroUsize, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, Scalar, StringArray, TimestampMicrosecondArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_ord::cmp as arrow_cmp;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use arrow_select::filter::filter_record_batch;
use rtdb_index::projection::VersionId;
use rtdb_value::{
    error::{Anomaly, Result},
    index_key::KeyRange,
    place::row_key,
    timestamp::Timestamp,
};

use crate::{
    filter::{Column, Compare, Filter, Keyset, OrderKey, Predicate},
    key_walk::{self, KeyIs, WindowEnd},
    model::{ColumnType, Defined, EXPIRES, F64, FieldType, ID, PLACE, Row, TableDef, UNITS, VALID_FROM, VALID_TO, Value},
    query::{Answer, Projection, Query, Shape, effective_limit},
    recorded_answer::AnswerErasure,
    seek,
};

use super::{AccessPath, AdapterRow, QueryWork, SectionSource, primary_cmp};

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
        Column::Field(name) => def.column(name).is_some_and(|c| c.ty.admits(value)),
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
    Some(eval_filter_buf(batch, def, filter, true))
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

/// The rows on which the filter's SQL truth is known to be `want`, as `filter::meaning::decided` reads one row.
fn eval_filter_buf(batch: &RecordBatch, def: &TableDef, filter: &Filter, want: bool) -> Result<BooleanBuffer> {
    let len = batch.num_rows();
    match filter {
        Filter::Compare { column, op, value } => {
            if value.is_null() || len == 0 {
                return Ok(BooleanBuffer::new_unset(len));
            }
            eval_compare(batch, def, column, if want { *op } else { op.negated() }, value)
        }
        Filter::In { column, values } => {
            // Beside a null member no value is known to be outside the list.
            if len == 0 || (!want && values.iter().any(Value::is_null)) {
                return Ok(BooleanBuffer::new_unset(len));
            }
            let mut acc = if want { BooleanBuffer::new_unset(len) } else { BooleanBuffer::new_set(len) };
            for value in values.iter().filter(|value| !value.is_null()) {
                let next = eval_compare(batch, def, column, if want { Compare::Eq } else { Compare::Ne }, value)?;
                acc = if want { &acc | &next } else { &acc & &next };
            }
            Ok(acc)
        }
        Filter::Contains { column: Column::Units, value: Value::Binary(unit) } => {
            // List offsets reference the original child even for a sliced page.
            let invalid = || Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Expected binary unit lists");
            let lists = column_array(batch, &Column::Units)?.as_any()
                .downcast_ref::<arrow_array::ListArray>().ok_or_else(invalid)?;
            let units = lists.values().as_any().downcast_ref::<BinaryArray>().ok_or_else(invalid)?;
            let offsets = lists.value_offsets();
            // The unit list and its members are never null, so an absent list holds no unit.
            Ok(BooleanBuffer::collect_bool(len, |row| {
                want == (lists.is_valid(row) && (offsets[row] as usize..offsets[row + 1] as usize)
                    .any(|i| units.is_valid(i) && units.value(i) == unit.as_slice()))
            }))
        }
        Filter::Prefix { column, prefix } => eval_prefix(batch, column, prefix, want),
        Filter::IsNull(column) => {
            let null = eval_is_null(batch, column);
            Ok(if want { null } else { !&null })
        }
        Filter::Not(inner) => eval_filter_buf(batch, def, inner, !want),
        // A conjunction is true where every term is and false where any term is. A disjunction is its dual.
        Filter::And(terms) | Filter::Or(terms) => {
            let every = matches!(filter, Filter::And(_)) == want;
            let mut acc = if every { BooleanBuffer::new_set(len) } else { BooleanBuffer::new_unset(len) };
            for term in terms {
                let next = eval_filter_buf(batch, def, term, want)?;
                acc = if every { &acc & &next } else { &acc | &next };
                if acc.count_set_bits() == if every { 0 } else { len } {
                    break;
                }
            }
            Ok(acc)
        }
        _ => unreachable!("checked by filter_supports_vectorized"),
    }
}

fn boolean_array_to_nonnull_buf(arr: &BooleanArray) -> BooleanBuffer {
    match arr.nulls() {
        Some(nulls) => arr.values() & nulls.inner(),
        None => arr.values().clone(),
    }
}

fn apply_arrow_cmp(op: Compare, lhs: &dyn arrow_array::Datum, rhs: &dyn arrow_array::Datum) -> Result<BooleanBuffer> {
    let cmp = match op {
        Compare::Eq => arrow_cmp::eq(lhs, rhs),
        Compare::Ne => arrow_cmp::neq(lhs, rhs),
        Compare::Lt => arrow_cmp::lt(lhs, rhs),
        Compare::Le => arrow_cmp::lt_eq(lhs, rhs),
        Compare::Gt => arrow_cmp::gt(lhs, rhs),
        Compare::Ge => arrow_cmp::gt_eq(lhs, rhs),
    }
    .map_err(|error| Anomaly::from_code(crate::errors::INVALID_PREDICATE, format!("Columnar comparison failed: {error}")))?;
    Ok(boolean_array_to_nonnull_buf(&cmp))
}

fn column_array<'a>(batch: &'a RecordBatch, column: &Column) -> Result<&'a ArrayRef> {
    let name = match column {
        Column::Id => ID,
        Column::Units => UNITS,
        Column::ValidFrom => VALID_FROM,
        Column::ValidTo => VALID_TO,
        Column::Expires => EXPIRES,
        Column::Field(name) => name.as_str(),
    };
    batch
        .column_by_name(name)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PREDICATE, format!("Column {name} missing from columnar batch")))
}

fn eval_is_null(batch: &RecordBatch, column: &Column) -> BooleanBuffer {
    let len = batch.num_rows();
    match column {
        // In RTDB's row model, `_id`, `_units`, and `_valid_from` (i64::MIN for ValidTime::ALWAYS) are never null.
        Column::Id | Column::Units | Column::ValidFrom => BooleanBuffer::new_unset(len),
        _ => {
            let Ok(col) = column_array(batch, column) else {
                return BooleanBuffer::new_set(len);
            };
            match col.nulls() {
                Some(nulls) => !nulls.inner(),
                None => BooleanBuffer::new_unset(len),
            }
        }
    }
}

fn eval_prefix(batch: &RecordBatch, column: &Column, prefix: &Value, want: bool) -> Result<BooleanBuffer> {
    let col = column_array(batch, column)?;
    let len = batch.num_rows();
    match prefix {
        Value::Utf8(prefix) => {
            let arr = col.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Expected Utf8 column for prefix filter")
            })?;
            Ok(BooleanBuffer::collect_bool(len, |i| {
                !arr.is_null(i) && arr.value(i).starts_with(prefix.as_str()) == want
            }))
        }
        Value::Binary(prefix) => {
            let arr = col.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| {
                Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Expected Binary column for prefix filter")
            })?;
            Ok(BooleanBuffer::collect_bool(len, |i| {
                !arr.is_null(i) && arr.value(i).starts_with(prefix.as_slice()) == want
            }))
        }
        _ => Ok(BooleanBuffer::new_unset(len)),
    }
}

fn eval_compare(
    batch: &RecordBatch,
    def: &TableDef,
    column: &Column,
    op: Compare,
    value: &Value,
) -> Result<BooleanBuffer> {
    let len = batch.num_rows();
    let col = column_array(batch, column)?;
    // Special case: `_valid_from` encodes `ValidTime::ALWAYS` as NULL on wire, which compares as `i64::MIN`.
    if matches!(column, Column::ValidFrom) {
        let Value::Timestamp(rhs) = value else {
            return Ok(BooleanBuffer::new_unset(len));
        };
        let arr = col.as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or_else(|| {
            Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Expected timestamp array for _valid_from")
        })?;
        return Ok(BooleanBuffer::collect_bool(len, |i| {
            let lhs = if arr.is_null(i) { i64::MIN } else { arr.value(i) };
            op.holds(lhs.cmp(rhs))
        }));
    }
    match value {
        Value::Bool(v) => {
            let rhs = Scalar::new(BooleanArray::from(vec![*v]));
            apply_arrow_cmp(op, col, &rhs)
        }
        Value::Int64(v) => {
            let rhs = Scalar::new(Int64Array::from(vec![*v]));
            apply_arrow_cmp(op, col, &rhs)
        }
        Value::Float64(rhs) => {
            // Use RTDB's exact F64 total order (-0.0 < +0.0, NaN == NaN > +Inf).
            let arr = col.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
                Anomaly::from_code(crate::errors::INVALID_PREDICATE, "Expected Float64 column")
            })?;
            Ok(BooleanBuffer::collect_bool(len, |i| {
                !arr.is_null(i) && op.holds(F64(arr.value(i)).cmp(rhs))
            }))
        }
        Value::Decimal { scale, unscaled } => {
            let precision = match column {
                Column::Field(name) => match def.column(name).map(|c| &c.ty) {
                    Some(ColumnType::Decimal { precision, scale: col_scale }) if col_scale == scale => *precision,
                    _ => return Ok(BooleanBuffer::new_unset(len)),
                },
                _ => return Ok(BooleanBuffer::new_unset(len)),
            };
            let scalar = Decimal128Array::from(vec![*unscaled])
                .with_precision_and_scale(precision, *scale as i8)
                .map_err(|error| Anomaly::from_code(crate::errors::INVALID_PREDICATE, error.to_string()))?;
            let rhs = Scalar::new(scalar);
            apply_arrow_cmp(op, col, &rhs)
        }
        Value::Utf8(v) => {
            let rhs = Scalar::new(StringArray::from(vec![v.as_str()]));
            apply_arrow_cmp(op, col, &rhs)
        }
        Value::Binary(v) | Value::Id(v) => {
            let rhs = Scalar::new(BinaryArray::from(vec![v.as_slice()]));
            apply_arrow_cmp(op, col, &rhs)
        }
        Value::Timestamp(v) => {
            let rhs = Scalar::new(TimestampMicrosecondArray::from(vec![*v]).with_timezone("UTC"));
            apply_arrow_cmp(op, col, &rhs)
        }
        _ => Ok(BooleanBuffer::new_unset(len)),
    }
}

/// Planning output for executing a primary row query directly on the columnar Arrow pipeline.
pub struct PrimaryColumnarPlan<'a> {
    defined: &'a Defined,
    predicate: &'a Predicate,
    ranges: Vec<RowRange>,
    limit: usize,
    reverse: bool,
    after: Option<(&'a [u8], Option<i64>)>,
    project: &'a Projection,
    resume_empty_window: bool,
    include_system_from: bool,
}

/// One decision over a resolved batch. The output excludes the lookahead,
/// while the observation includes it and all preceding negative tests.
pub struct PrimaryPrefix {
    pub output_end: usize,
    pub examined_end: usize,
    pub mask: Option<BooleanBuffer>,
    progress: PrimaryProgress,
}

impl PrimaryPrefix {
    pub fn finish(self, erasure: Option<AnswerErasure>) -> (Option<Keyset>, Option<AnswerErasure>) {
        self.progress.parts(erasure)
    }
}

impl<'a> PrimaryColumnarPlan<'a> {
    /// Returns `Some(plan)` when `query` can run end-to-end on the direct columnar Arrow path.
    pub fn try_new(
        query: &'a Query,
        defined: &'a Defined,
        placed: bool,
        destinations: Option<&BTreeSet<Vec<u8>>>,
    ) -> Option<Self> {
        if !query.staged.is_empty() || query.predicate.has_membership() || query.predicate.table.is_legal_hold() {
            return None;
        }
        let temporal = defined.def.valid_time();
        let (project, limit, after, order, resume_empty_window, include_system_from) = match &query.shape {
            Shape::PrimaryRows { project, limit, after, resume_empty_window, include_system_from } => {
                (project, *limit, after.as_ref(), None, *resume_empty_window, *include_system_from)
            }
            Shape::Rows { project, order, limit, after } => {
                if !primary_order(&query.predicate, order) {
                    return None;
                }
                if destinations.is_none() && !query.predicate.families.is_empty() {
                    return None;
                }
                (project, *limit, after.as_ref(), Some(order.as_slice()), false, false)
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
        Some(Self { defined, predicate: &query.predicate, ranges, limit, reverse, after, project, resume_empty_window, include_system_from })
    }

    pub fn defined(&self) -> &Defined { self.defined }
    pub fn predicate(&self) -> &Predicate { self.predicate }
    pub fn walk(&self) -> Result<PrimaryWalk<'_>> {
        PrimaryWalk::new(&self.ranges, NonZeroUsize::new(self.limit).expect("positive page limit"))
    }
    pub fn limit(&self) -> usize { self.limit }
    pub fn project(&self) -> &Projection { self.project }
    pub fn resume_empty_window(&self) -> bool { self.resume_empty_window }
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
            .map(|filter| eval_filter_buf(batch, &self.defined.def, filter, true)).transpose()?;
        let (last, successor) = match &mask {
            Some(bits) => {
                let mut hits = bits.set_indices();
                let last = hits.by_ref().take(self.limit).last();
                (last, hits.next())
            }
            None => (batch.num_rows().min(self.limit).checked_sub(1),
                (batch.num_rows() > self.limit).then_some(self.limit)),
        };
        let output_end = successor.unwrap_or(batch.num_rows());
        let examined_end = output_end + usize::from(successor.is_some());
        let progress = if successor.is_none() && !more {
            PrimaryProgress::Exhausted
        } else {
            let cursor = match last {
                Some(index) => Some(self.resume_keyset(batch, index)?),
                None if self.resume_empty_window && more => {
                    let frontier = walk.frontier()
                        .ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
                    Some(position_keyset(frontier.to_vec(), self.defined.def.valid_time().then_some(i64::MAX)))
                }
                None => None,
            };
            if successor.is_some() {
                PrimaryProgress::Successor(cursor.ok_or_else(|| unbounded("A matching successor requires a page position"))?)
            } else {
                PrimaryProgress::end_of_window(true, cursor)?
            }
        };
        Ok(PrimaryPrefix { output_end, examined_end, mask, progress })
    }

    /// Records a columnar candidate's version and units into `erasure` without materializing row columns.
    pub fn record_erasure(
        erasure: &mut AnswerErasure,
        table: &rtdb_value::id::TableRef,
        version: VersionId,
        units: &[Vec<u8>],
        budget: &mut impl super::Admission,
    ) -> Result<()> {
        let stub = Row {
            id: Vec::new(),
            place: Vec::new(),
            units: units.iter().cloned().collect(),
            valid: crate::model::ValidTime::ALWAYS,
            expires: None,
            columns: std::collections::BTreeMap::new(),
        };
        erasure.add_version(table, version, &stub, budget)
    }
}

/// One disjoint storage range, in the order in which the source must seek it.
pub struct RowRange {
    pub place: Option<Vec<u8>>,
    pub keys: KeyRange,
    pub reverse: bool,
}

/// One passive traversal of the planner's disjoint ranges. Only a drained
/// source advances the range. Unvisited ranges remain unresolved even if empty.
pub struct PrimaryWalk<'a> {
    ranges: &'a [RowRange],
    next: usize,
    limit: NonZeroUsize,
    candidates: usize,
    frontier: Option<Vec<u8>>,
}

impl<'a> PrimaryWalk<'a> {
    pub(crate) fn new(ranges: &'a [RowRange], limit: NonZeroUsize) -> Result<Self> {
        for pair in ranges.windows(2) {
            let (lo, hi) = if pair[0].reverse { (&pair[1], &pair[0]) } else { (&pair[0], &pair[1]) };
            if lo.reverse != hi.reverse || !key_walk::disjoint(&lo.keys.1, &hi.keys.0) {
                return Err(unbounded("Primary ranges overlap or are out of order"));
            }
        }
        Ok(Self { ranges, next: 0, limit, candidates: 0, frontier: None })
    }

    pub fn limit(&self) -> NonZeroUsize { self.limit }
    pub fn candidates(&self) -> usize { self.candidates }
    /// The last key the source observed. Every version of it is in the window.
    pub(crate) fn frontier(&self) -> Option<&[u8]> { self.frontier.as_deref() }

    pub fn current(&self) -> Option<(&'a RowRange, NonZeroUsize)> {
        Some((self.ranges.get(self.next)?, NonZeroUsize::new(self.limit.get() + 1 - self.candidates)?))
    }

    pub fn observe(&mut self, key: &[u8], counts: bool) -> Result<()> {
        let (range, _) = self.current().ok_or_else(|| unbounded("Primary seek exceeded its window"))?;
        if !key_walk::reports(range.reverse, &range.keys.0, &range.keys.1, self.frontier.as_deref(), key) {
            return Err(unbounded("Primary seek returned a repeated or out-of-range key"));
        }
        self.frontier = Some(key.to_vec());
        self.candidates += usize::from(counts);
        Ok(())
    }

    pub fn drained(&mut self, range: &RowRange) -> Result<()> {
        if !self.ranges.get(self.next).is_some_and(|expected| std::ptr::eq(expected, range)) {
            return Err(unbounded("Primary seek completed another range"));
        }
        self.next += 1;
        Ok(())
    }

    pub(crate) fn unresolved(&self) -> Result<bool> {
        key_walk::leaves_keys(self.next, self.ranges.len(), self.candidates, self.limit.get())
            .ok_or_else(|| unbounded("Primary seek stopped before filling or draining its window"))
    }
}

/// The bounded storage prefix, with the captured cut's visibility and lifetime applied.
pub struct RowWindow {
    rows: Vec<(VersionId, AdapterRow)>,
    remaining_slices: usize,
    remaining_edits: usize,
}

impl RowWindow {
    /// Allow a single trie block of valid-time slices beyond the requested page.
    pub fn new(limit: NonZeroUsize) -> Self {
        let allowance = limit.get().saturating_add(1024);
        Self { rows: Vec::new(), remaining_slices: allowance, remaining_edits: allowance }
    }

    pub(crate) fn into_rows(self) -> Vec<(VersionId, AdapterRow)> { self.rows }

    pub fn push(&mut self, version: VersionId, row: AdapterRow) -> Result<()> {
        self.remaining_slices = self.remaining_slices.checked_sub(1)
            .ok_or_else(|| unbounded("The row window has too many surviving valid-time slices"))?;
        self.rows.push((version, row));
        Ok(())
    }

    /// Maximum edits `admit_history` can still accept for one key without exceeding `remaining_edits`.
    pub fn max_history_edits(&self, temporal: bool) -> usize {
        if temporal {
            self.remaining_edits / 2 + (self.remaining_edits % 2)
        } else {
            self.remaining_edits
        }
    }

    /// An embedded edit can introduce at most two surviving slice boundaries.
    pub fn admit_history(&mut self, edits: usize, temporal: bool) -> Result<()> {
        let work = if temporal { edits.saturating_mul(2).saturating_sub(1) } else { edits };
        self.remaining_edits = self.remaining_edits.checked_sub(work)
            .ok_or_else(|| unbounded("The row history exceeds the primary page's slice allowance"))?;
        Ok(())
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
    source: &S, defined: &Defined, query: &Query, system_time: Timestamp, destinations: Option<&BTreeSet<Vec<u8>>>, additions: &[&Row],
    budget: &mut S::Budget, mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
    mut system_from_out: Option<&mut Vec<Option<i64>>>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>, Option<AnswerErasure>)> {
    let temporal = defined.def.valid_time();
    let spans_places = query.predicate.spans_places();
    let (project, limit, after, order, resume_empty_window) = match &query.shape {
        Shape::PrimaryRows { project, limit, after, resume_empty_window, .. } => {
            (project, *limit, after.as_ref(), None, *resume_empty_window)
        }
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
            (project, *limit, after.as_ref(), Some(order.as_slice()), false)
        }
        _ => unreachable!("a primary row plan answers row pages"),
    };
    let id_order = order.filter(|order| !primary_order(&query.predicate, order));
    let reverse = order.and_then(|order| order.first()).is_some_and(|key| key.descending);
    let physical_after = after.filter(|_| id_order.is_none()).and_then(|after| primary_cursor(after, temporal));
    let limit = effective_limit(limit);
    let rows = NonZeroUsize::new(limit).expect("a row page has a positive limit");
    if destinations.is_some_and(|places| places.len() > limit.saturating_add(1024)) {
        return Err(unbounded("The primary row window cannot open every selected destination"));
    }
    let takes = ranges(query, source.reads_point_cells(&defined.def.table.table_ref()), destinations, physical_after, reverse);
    // An expiry projection returns no declared column, so it may show the system columns of an expired row.
    let live_at = (!project.admits_expired()).then_some(system_time);
    let mut walk = PrimaryWalk::new(&takes, rows)?;
    let window = source.primary_rows(defined, &mut walk, query.predicate.valid, live_at, budget).await?;
    let path = if id_order.is_none() { AccessPath::PrimaryKeySeek }
        else if query.predicate.every_place() { AccessPath::WholeTable }
        else { AccessPath::PlaceSeek };
    if let Some(work) = &mut work { work.path(path, None); }
    let more_keys = walk.unresolved()?;
    if id_order.is_some() && more_keys {
        return Err(unbounded("The cross-place id order does not fit one primary window; use PrimaryRows"));
    }
    let mut candidates: Vec<_> = window.rows.into_iter().filter_map(|(version, (row, origin))| {
        let key = row.key();
        (!query.staged.edits(&key)).then_some((key, Some(version), (Cow::Owned(row), origin)))
    }).collect();
    // Staged::additions traverses its storage-key map in ascending order.
    // Liveness and clearance only filter that sequence. Keep the entire
    // frontier key in either direction, including a replacement slice.
    let additions = if more_keys {
        let end = walk.frontier.as_deref().ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
        if reverse {
            &additions[additions.partition_point(|row| !key_walk::settled(reverse, end, &row.key()))..]
        } else {
            &additions[..additions.partition_point(|row| key_walk::settled(reverse, end, &row.key()))]
        }
    } else {
        additions
    };
    for &row in additions {
        candidates.push((row.key(), None, (Cow::Borrowed(row), super::AdapterOrigin::Staged)));
    }
    let keyset = |row: &Row| id_order.map_or_else(|| primary_keyset(row, temporal), |order| Keyset::of_page(order, row, spans_places, temporal));
    if let Some(order) = id_order {
        candidates.sort_by_cached_key(|(_, _, (row, _))| ReorderedRow { key: keyset(row), order });
    } else {
        candidates.sort_unstable_by(|(left, _, (a, _)), (right, _, (b, _))| {
            primary_cmp(reverse, left, a.valid.from, (right, Some(b.valid.from)))
        });
    }
    let mut page = Vec::new();
    let mut kept_page_bytes: u64 = 0;
    let mut last = None;
    let mut erasure = AnswerErasure::default();
    let expiry = destinations.and_then(|_| candidates.iter()
        .filter(|(_, _, (row, _))| query.predicate.valid.admits(&row.valid))
        .filter_map(|(_, _, (row, _))| row.expires.map(Timestamp)).min());
    let table = defined.def.table.table_ref();
    for (key, version, (row, origin)) in candidates {
        if physical_after.is_some_and(|bound| !primary_cmp(reverse, &key, row.valid.from, bound).is_gt())
            || id_order.zip(after).is_some_and(|(order, after)| !after.precedes_row(order, &row))
            || !query.predicate.valid.admits(&row.valid)
        {
            continue;
        }
        if let Some(work) = &mut work { work.examined(1, false); }
        match version {
            Some(version) => erasure.add_version(&table, version, &row, budget)?,
            None => erasure.add_units(&row, budget)?,
        }
        if !query.predicate.matches(&row) { continue; }
        if page.len() == limit {
            let progress = PrimaryProgress::Successor(last.expect("a full page has a last row"));
            let (answer, erasure) = progress.project(page, erasure);
            return Ok((answer, expiry, erasure));
        }
        let next_key = keyset(&row);
        if let Some(cap) = max_page_bytes {
            let row_bytes = crate::query::checked_projected_hit_bytes(&row, project)
                .and_then(|n| n.checked_add(if system_from_out.is_some() { 8 } else { 0 }))
                .ok_or_else(|| crate::errors::read_page_bytes_exceeded(cap))?;
            let cursor_bytes = crate::query::checked_keyset_bytes(&next_key)
                .ok_or_else(|| crate::errors::read_page_bytes_exceeded(cap))?;
            let total = kept_page_bytes
                .checked_add(row_bytes)
                .and_then(|n| n.checked_add(cursor_bytes))
                .ok_or_else(|| crate::errors::read_page_bytes_exceeded(cap))?;
            if total > cap {
                if page.is_empty() {
                    return Err(crate::errors::read_page_bytes_exceeded(cap));
                }
                let progress = PrimaryProgress::Successor(last.expect("a nonempty page has a last row"));
                let (answer, erasure) = progress.project(page, erasure);
                return Ok((answer, expiry, erasure));
            }
            kept_page_bytes = kept_page_bytes.saturating_add(row_bytes);
        }
        last = Some(next_key);
        if let Some(times) = &mut system_from_out {
            times.push(version.map(|v| v.system_from));
        }
        page.push((project.apply(row.into_owned()), origin));
    }
    let last = match (resume_empty_window, more_keys, last) {
        (true, true, None) => {
            let frontier = walk.frontier()
                .ok_or_else(|| unbounded("An unresolved window needs a settled key"))?;
            let cursor = position_keyset(frontier.to_vec(), temporal.then_some(i64::MAX));
            if let Some(cap) = max_page_bytes {
                let cursor_bytes = crate::query::checked_keyset_bytes(&cursor)
                    .ok_or_else(|| crate::errors::read_page_bytes_exceeded(cap))?;
                if cursor_bytes > cap {
                    return Err(crate::errors::read_page_bytes_exceeded(cap));
                }
            }
            Some(cursor)
        }
        (_, _, last) => last,
    };
    let progress = PrimaryProgress::end_of_window(more_keys, last)?;
    let (answer, erasure) = progress.project(page, erasure);
    Ok((answer, expiry, erasure))
}

enum PrimaryProgress {
    Exhausted,
    Successor(Keyset),
    Partial(Keyset),
}

impl PrimaryProgress {
    fn end_of_window(more_keys: bool, last: Option<Keyset>) -> Result<Self> {
        match (key_walk::window_end(more_keys, last.is_some()), last) {
            (WindowEnd::Exhausted, _) => Ok(Self::Exhausted),
            (WindowEnd::Partial, Some(last)) => Ok(Self::Partial(last)),
            _ => Err(unbounded("A primary row page cannot certify an empty matching prefix within its work allowance")),
        }
    }

    fn parts(self, erasure: Option<AnswerErasure>) -> (Option<Keyset>, Option<AnswerErasure>) {
        match self {
            Self::Exhausted => (None, erasure),
            Self::Successor(cursor) => (Some(cursor), erasure),
            Self::Partial(cursor) => (Some(cursor), None),
        }
    }

    fn project(self, rows: Vec<AdapterRow>, erasure: AnswerErasure) -> (Answer<AdapterRow>, Option<AnswerErasure>) {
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
}

#[cfg(test)]
#[test]
fn primary_progress_requires_a_bound_to_continue_and_proof_to_witness() {
    let bound = Keyset(vec![Value::Binary(vec![1])]);
    let partial = PrimaryProgress::end_of_window(true, Some(bound.clone())).unwrap();
    let (answer, evidence) = partial.project(Vec::new(), AnswerErasure::default());
    assert_eq!(answer, Answer::Rows { rows: Vec::new(), resume: Some(bound.clone()) });
    assert!(evidence.is_none());

    let (answer, evidence) = PrimaryProgress::Successor(bound.clone()).project(Vec::new(), AnswerErasure::default());
    assert_eq!(answer, Answer::Rows { rows: Vec::new(), resume: Some(bound) });
    assert!(evidence.is_some());

    let exhausted = PrimaryProgress::end_of_window(false, None).unwrap();
    let (answer, evidence) = exhausted.project(Vec::new(), AnswerErasure::default());
    assert_eq!(answer, Answer::Rows { rows: Vec::new(), resume: None });
    assert!(evidence.is_some());
    assert!(PrimaryProgress::end_of_window(true, None).is_err());
}

#[cfg(test)]
#[test]
fn row_window_max_history_edits_matches_admit_history_boundary() {
    for temporal in [false, true] {
        for remaining in [0usize, 1, 2, 3, 4, 1024, 1025] {
            let mut window = RowWindow::new(NonZeroUsize::MIN);
            window.remaining_edits = remaining;
            let max = window.max_history_edits(temporal);
            let mut at_max = RowWindow::new(NonZeroUsize::MIN);
            at_max.remaining_edits = remaining;
            assert!(at_max.admit_history(max, temporal).is_ok());

            let mut over_max = RowWindow::new(NonZeroUsize::MIN);
            over_max.remaining_edits = remaining;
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
            resume_empty_window: false,
            include_system_from: false,
        },
        staged: Default::default(), section_after: None,
    };
    let defined = Defined::fresh(def.clone());
    let plan = PrimaryColumnarPlan::try_new(&query, &defined, false, None).unwrap();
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
    assert_eq!(partial.finish(Some(AnswerErasure::default())), (Some(cursor.clone()), None));
    assert!(plan.prefix(&batch.slice(0, 0), walk_for(&plan)).is_err());

    let mut resume_query = query.clone();
    resume_query.shape = Shape::PrimaryRows {
        project: Projection::Columns(BTreeSet::new()),
        limit: 1,
        after: None,
        resume_empty_window: true,
        include_system_from: true,
    };
    let resume_plan = PrimaryColumnarPlan::try_new(&resume_query, &defined, false, None).unwrap();
    assert!(resume_plan.resume_empty_window());
    assert!(resume_plan.include_system_from());
    let empty_window = resume_plan.prefix(&batch.slice(0, 0), walk_for(&resume_plan)).unwrap();
    let expected_frontier = position_keyset(row_key(b"p", b"b"), Some(i64::MAX));
    assert_eq!(empty_window.finish(Some(AnswerErasure::default())), (Some(expected_frontier.clone()), None));
    let all_filtered = resume_plan.prefix(&batch.slice(0, 1), walk_for(&resume_plan)).unwrap();
    assert_eq!(all_filtered.finish(Some(AnswerErasure::default())), (Some(expected_frontier), None));
    let sf_schema = arrow_read_schema_with_system_from(&def);
    assert_eq!(sf_schema.fields().last().unwrap().name(), ARROW_SYSTEM_FROM);
    assert!(sf_schema.fields().last().unwrap().is_nullable());
    let mut drained = walk_for(&plan);
    drained.drained(&plan.ranges[0]).unwrap();
    let terminal = plan.prefix(&batch.slice(0, 2), drained).unwrap();
    assert_eq!(terminal.finish(Some(AnswerErasure::default())), (None, Some(AnswerErasure::default())));

    let mut columns = batch.columns().to_vec();
    columns[0] = Arc::new(BinaryArray::from_vec(vec![b"a", b"b", b"b", b"b"]));
    columns[4] = Arc::new(TimestampMicrosecondArray::from(vec![None, Some(150), Some(250), Some(400)]).with_timezone("UTC"));
    let ties = RecordBatch::try_new(batch.schema(), columns).unwrap();
    let prefix = plan.prefix(&ties, walk_for(&plan)).unwrap();
    assert_eq!((prefix.output_end, prefix.examined_end), (3, 4));
    assert_eq!(prefix.finish(None), (Some(cursor), None));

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
        Filter::In { column: field("n"), values: vec![Value::Int64(20), Value::Null] },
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
