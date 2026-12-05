use std::sync::Arc;

use arrow_array::{Array, FixedSizeListArray, Float64Array, ListArray, StructArray, TimestampMicrosecondArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowUnit};
use rtdb_columnar::ArrowCell;
use rtdb_types::MemoryReservation;
use rtdb_expr::kernels::{RangeBins, validate_period_bounds};
use rtdb_plan::{Expr, Schema};
use rtdb_value::{logical::{ListKind, LogicalType, ScalarType, TimeUnit}, error::Result, value::Value};

use {rtdb_query_columnar::{Column, ColumnBatch, owned_projection_bytes}, crate::calendar::{BinStride, CalendarCell, CalendarOperand, CalendarProjection}, crate::CalendarType, rtdb_query_columnar::size_error};
use crate::parameters::BoundParameters;
use rtdb_query_columnar::nonnull;

pub fn is_zoned_micros(ty: &LogicalType) -> bool {
    matches!(nonnull(ty), LogicalType::Scalar(ScalarType::Timestamp {
        unit: TimeUnit::Microsecond, timezone: Some(_),
    }))
}

pub fn is_period(ty: &LogicalType) -> bool {
    matches!(nonnull(ty), LogicalType::List { kind: ListKind::TimestampTzRange, element } if is_zoned_micros(element))
}

pub fn timestamp_ticks(column: &Column, row: usize) -> Option<Option<i64>> {
    if let Column::Values(values) = column {
        return match values.get(row)? {
            Value::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(_), value } => Some(Some(*value)),
            Value::Null | Value::Undefined => Some(None),
            _ => None,
        };
    }
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
    if array.data_type() != field.data_type() || !field.metadata().is_empty() { return None; }
    if field.data_type() == &DataType::Null && field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null) {
        return Some(None);
    }
    if !matches!(field.data_type(), DataType::Timestamp(ArrowUnit::Microsecond, Some(_)))
        || logical.is_some_and(|ty| !is_zoned_micros(ty))
    {
        return None;
    }
    let values = array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
    Some(values.is_valid(row).then(|| values.value(row)))
}

enum PeriodEndpoint<'a> {
    Open,
    Calendar(CalendarOperand<'a>),
    MicrosColumn(&'a Column),
}

impl<'a> PeriodEndpoint<'a> {
    fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters, timezone: &'a str) -> Option<Self> {
        if let Expr::Column { id, .. } = expr {
            let position = schema.position(*id)?;
            let ty = &schema.fields()[position].data_type;
            if *ty == LogicalType::Null || is_zoned_micros(ty) {
                return Some(Self::MicrosColumn(batch.columns.get(position)?));
            }
        }
        match expr {
            Expr::Literal(Value::Null | Value::Undefined) => Some(Self::Open),
            Expr::Parameter { index, data_type: LogicalType::Null } if params.types().get(*index)? == &LogicalType::Null => {
                let parameters = params.evaluator();
                let null = match parameters.arrow_cell(*index) {
                    Some(cell) => cell.field.is_nullable() && cell.field.metadata().is_empty()
                        && cell.field.data_type() == &DataType::Null && cell.array.data_type() == &DataType::Null && cell.row < cell.array.len(),
                    None => matches!(parameters.known(*index), Some(Value::Null | Value::Undefined)),
                };
                null.then_some(Self::Open)
            }
            _ => CalendarOperand::bind(expr, schema, batch, params, timezone).map(Self::Calendar),
        }
    }

    fn prepare(&self, row: usize, timezone: &str) -> Result<Option<Option<CalendarCell<'a>>>> {
        match self {
            Self::Open => Ok(Some(None)),
            Self::Calendar(input) => input.prepare(row, timezone),
            Self::MicrosColumn(column) => Ok(timestamp_ticks(column, row).map(|ticks| ticks.map(CalendarCell::Ticks))),
        }
    }

    fn micros(&self, ticks: Option<i64>, infinity: i64, timezone: &str) -> Result<i64> {
        match (self, ticks) {
            (_, None) => Ok(infinity),
            (Self::Calendar(input), Some(ticks)) => input.ty.cast_timestamp(ticks, TimeUnit::Microsecond, true, timezone),
            (_, Some(ticks)) => Ok(ticks),
        }
    }
}

struct PeriodBounds<'a> {
    lower: PeriodEndpoint<'a>,
    upper: PeriodEndpoint<'a>,
}

impl<'a> PeriodBounds<'a> {
    fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters, timezone: &'a str) -> Option<Self> {
        let Expr::Call { name, args, return_type } = expr else { return None; };
        if !name.is(rtdb_plan::BuiltinFunction::Period) || !is_period(return_type) { return None; }
        let [lower, upper] = args.as_slice() else { return None; };
        Some(Self {
            lower: PeriodEndpoint::bind(lower, schema, batch, params, timezone)?,
            upper: PeriodEndpoint::bind(upper, schema, batch, params, timezone)?,
        })
    }

    fn read(&self, row: usize, timezone: &str) -> Result<Option<(i64, i64)>> {
        let Some(lower) = self.lower.prepare(row, timezone)? else { return Ok(None); };
        let Some(upper) = self.upper.prepare(row, timezone)? else { return Ok(None); };
        let lower = lower.map(|cell| cell.demand(timezone)).transpose()?;
        let upper = upper.map(|cell| cell.demand(timezone)).transpose()?;
        let from = self.lower.micros(lower, i64::MIN, timezone)?;
        let to = self.upper.micros(upper, i64::MAX, timezone)?;
        validate_period_bounds(from, to)?;
        Ok(Some((from, to)))
    }
}

pub fn construct(expr: &Expr, schema: &Schema, batch: &ColumnBatch, params: &BoundParameters, context: &CalendarProjection<'_>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    let Some(bounds) = PeriodBounds::bind(expr, schema, batch, params, context.timezone) else { return Ok(None); };
    let length = batch.len.checked_mul(2).ok_or_else(size_error)?;
    let bytes = length.checked_mul(size_of::<i64>()).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    let mut owner = context.memory.reserve(bytes)?;
    let mut endpoints = Vec::with_capacity(length);
    for row in 0..batch.len {
        context.check_cancelled_at(row)?;
        let Some((from, to)) = bounds.read(row, context.timezone)? else { return Ok(None); };
        endpoints.extend([from, to]);
    }
    let logical = Value::TimestampTzRange { lower: i64::MIN, upper: i64::MAX }.logical_type();
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    let DataType::FixedSizeList(child, 2) = field.data_type() else { unreachable!("Periods have two endpoints"); };
    let endpoints = Arc::new(TimestampMicrosecondArray::from(endpoints).with_timezone("UTC"));
    let array = FixedSizeListArray::try_new(Arc::clone(child), 2, endpoints, None)
        .map_err(|error| invalid("period-column", error))?;
    let column = Column::Arrow { array: Arc::new(array), field, logical: Some(logical) };
    settle(column, &mut owner).map(|column| Some((column, owner)))
}

pub fn bounds(column: &Column, row: usize) -> Option<Option<(i64, i64)>> {
    if let Column::Values(values) = column { return period_value(values.get(row)?); }
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
    bounds_arrow(array, field, logical, row)
}

fn period_value(value: &Value) -> Option<Option<(i64, i64)>> {
    match value {
        Value::TimestampTzRange { lower, upper } => Some(Some((*lower, *upper))),
        Value::Null | Value::Undefined => Some(None),
        _ => None,
    }
}

fn bounds_arrow(array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Option<Option<(i64, i64)>> {
    if array.data_type() != field.data_type() || row >= array.len() { return None; }
    if field.data_type() == &DataType::Null && field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null) {
        return Some(None);
    }
    let DataType::FixedSizeList(child, 2) = field.data_type() else { return None; };
    if field.extension_type_name() != Some("xt/tstz-range") || logical.is_some_and(|ty| !is_period(ty))
        || !child.metadata().is_empty() || !matches!(child.data_type(), DataType::Timestamp(ArrowUnit::Microsecond, Some(_)))
    {
        return None;
    }
    if array.is_null(row) { return Some(None); }
    let (_, children, cells) = ArrowCell { field, array, row }.sequence_range()?;
    let endpoints = children.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
    let (lower, upper) = (cells.start, cells.end - 1);
    if endpoints.is_null(lower) || endpoints.is_null(upper) { return None; }
    Some(Some((endpoints.value(lower), endpoints.value(upper))))
}

enum PeriodInput<'a> {
    Column(&'a Column),
    Constant(Option<(i64, i64)>),
    Constructed(PeriodBounds<'a>),
}

impl<'a> PeriodInput<'a> {
    fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters, timezone: &'a str) -> Option<Self> {
        match expr {
            Expr::Column { id, .. } => {
                let position = schema.position(*id)?;
                is_period(&schema.fields()[position].data_type).then_some(Self::Column(batch.columns.get(position)?))
            }
            Expr::Parameter { index, data_type } if is_period(data_type) && is_period(params.types().get(*index)?) => {
                let parameters = params.evaluator();
                let period = match parameters.arrow_cell(*index) {
                    Some(cell) => bounds_arrow(cell.array, cell.field, None, cell.row)?,
                    None => period_value(parameters.known(*index)?)?,
                };
                Some(Self::Constant(period))
            }
            Expr::Literal(value @ Value::TimestampTzRange { .. }) => Some(Self::Constant(period_value(value)?)),
            _ => PeriodBounds::bind(expr, schema, batch, params, timezone).map(Self::Constructed),
        }
    }

    fn bounds(&self, row: usize, timezone: &str) -> Result<Option<Option<(i64, i64)>>> {
        match self {
            Self::Column(column) => Ok(bounds(column, row)),
            Self::Constant(bounds) => Ok(Some(*bounds)),
            Self::Constructed(period) => Ok(period.read(row, timezone)?.map(Some)),
        }
    }
}

fn lowered_period<'a>(from: &'a Expr, to: &Expr) -> Option<&'a Expr> {
    let (Expr::Call { name: lower, args: left, .. }, Expr::Call { name: upper, args: right, .. }) = (from, to) else { return None; };
    let [period] = left.as_slice() else { return None; };
    (lower.is(rtdb_plan::BuiltinFunction::Lower) && upper.is(rtdb_plan::BuiltinFunction::Upper) && left == right).then_some(period)
}

enum BinEndpoints<'a> {
    Period(PeriodInput<'a>),
    Direct(CalendarOperand<'a>, CalendarOperand<'a>),
}

impl<'a> BinEndpoints<'a> {
    fn bind(from: &'a Expr, to: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters, timezone: &'a str) -> Option<Self> {
        if let Some(period) = lowered_period(from, to) {
            return PeriodInput::bind(period, schema, batch, params, timezone).map(Self::Period);
        }
        Some(Self::Direct(CalendarOperand::bind(from, schema, batch, params, timezone)?,
            CalendarOperand::bind(to, schema, batch, params, timezone)?))
    }

    fn prepare(&self, row: usize, timezone: &str) -> Result<Option<Option<(CalendarCell<'a>, CalendarCell<'a>)>>> {
        match self {
            Self::Period(period) => {
                // The nullable UPPER call forces the shared period before the origin is prepared.
                Ok(period.bounds(row, timezone)?.map(|bounds| bounds.and_then(|(from, to)| {
                    (to != i64::MAX).then_some((CalendarCell::Ticks(from), CalendarCell::Ticks(to)))
                })))
            }
            Self::Direct(from, to) => {
                let Some(from) = from.prepare(row, timezone)? else { return Ok(None); };
                let Some(from) = from else { return Ok(Some(None)); };
                Ok(to.prepare(row, timezone)?.map(|to| to.map(|to| (from, to))))
            }
        }
    }

    fn types(&self) -> [CalendarType<'_>; 2] {
        match self {
            Self::Period(_) => [CalendarType::Timestamp(TimeUnit::Microsecond, Some("UTC")); 2],
            Self::Direct(from, to) => [from.ty, to.ty],
        }
    }
}

pub fn range_bins(expr: &Expr, schema: &Schema, batch: &ColumnBatch, params: &BoundParameters, context: &CalendarProjection<'_>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    let Expr::Call { name, args, return_type } = expr else { return Ok(None); };
    let ([stride, from, to] | [stride, from, to, _]) = args.as_slice() else { return Ok(None); };
    let logical = LogicalType::list(rtdb_plan::range_bin_element_type());
    if !matches!(name.builtin(), Some(rtdb_plan::BuiltinFunction::RangeBins)) || nonnull(return_type) != &logical { return Ok(None); }
    let timezone = context.timezone;
    let (Some(stride), Some(bounds)) = (BinStride::bind(stride, schema, batch, params),
        BinEndpoints::bind(from, to, schema, batch, params, timezone))
        else { return Ok(None); };
    let origin = match args.get(3) {
        Some(origin) => {
            let Some(origin) = CalendarOperand::bind(origin, schema, batch, params, timezone) else { return Ok(None); };
            Some(origin)
        }
        None => None,
    };
    let [from, to] = bounds.types();
    let zoned = |ty: CalendarType<'_>| matches!(ty, CalendarType::Timestamp(_, Some(_)));
    let zoned_non_microsecond = |ty: CalendarType<'_>| matches!(ty, CalendarType::Timestamp(unit, Some(_)) if unit != TimeUnit::Microsecond);
    let mut types = [Some(from), Some(to), origin.as_ref().map(|origin| origin.ty)].into_iter().flatten();
    if types.clone().all(zoned) && types.any(zoned_non_microsecond)
    {
        return Ok(None);
    }

    let row_bytes = size_of::<Option<RangeBins>>() + size_of::<i32>() + 1;
    let overhead = batch.len.checked_mul(row_bytes).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    let mut owner = context.memory.reserve(overhead)?;
    let mut bins = Vec::with_capacity(batch.len);
    let mut offsets = Vec::with_capacity(batch.len + 1);
    offsets.push(0i32);
    let mut valid = NullBufferBuilder::new(batch.len);
    let mut total = 0usize;
    let read = |row| -> Result<Option<Option<RangeBins>>> {
        let Some(stride) = stride.parts(row)? else { return Ok(None); };
        let Some(stride) = stride else { return Ok(Some(None)); };
        let Some(bounds) = bounds.prepare(row, timezone)? else { return Ok(None); };
        let Some((from_cell, to_cell)) = bounds else { return Ok(Some(None)); };
        let origin = if let Some(origin) = &origin {
            let Some(cell) = origin.prepare(row, timezone)? else { return Ok(None); };
            let Some(cell) = cell else { return Ok(Some(None)); };
            Some((origin.ty, cell))
        } else { None };
        let from_ticks = from_cell.demand(timezone)?;
        let to_ticks = to_cell.demand(timezone)?;
        let origin = origin.map(|(ty, cell)| cell.demand(timezone).map(|ticks| (ty, ticks))).transpose()?;
        let stride = RangeBins::stride_parts_micros(stride.months, stride.days, stride.nanoseconds)?;
        let micros = |ty: CalendarType<'_>, ticks| ty.cast_timestamp(ticks, TimeUnit::Microsecond, true, timezone);
        let from = micros(from, from_ticks)?;
        let to = micros(to, to_ticks)?;
        let origin = origin.map(|(ty, ticks)| micros(ty, ticks)).transpose()?.unwrap_or(0);
        Ok(Some(Some(RangeBins::from_micros(stride, from, to, origin))))
    };
    for row in 0..batch.len {
        context.check_cancelled_at(row)?;
        let Some(row_bins) = read(row)? else { return Ok(None); };
        total = total.checked_add(row_bins.map_or(Ok(0), RangeBins::len)?).ok_or_else(size_error)?;
        let Ok(offset) = i32::try_from(total) else { return Ok(None); };
        offsets.push(offset);
        valid.append(row_bins.is_some());
        bins.push(row_bins);
    }
    let bytes = total.checked_mul(24).and_then(|bytes| bytes.checked_add(overhead)).ok_or_else(size_error)?;
    Arc::get_mut(&mut owner).expect("The bin projection owns its reservation").grow_to(bytes)?;
    let mut from = Vec::with_capacity(total);
    let mut to = Vec::with_capacity(total);
    let mut weight = Vec::with_capacity(total);
    for (bins, offsets) in bins.into_iter().zip(offsets.windows(2)) {
        let Some(bins) = bins else { continue; };
        for index in 0..(offsets[1] - offsets[0]) as usize {
            context.check_cancelled_at(from.len())?;
            let (start, end, fraction) = bins.cell(index);
            from.push(start);
            to.push(end);
            weight.push(fraction);
        }
    }
    let nulls = valid.finish();
    let logical = if nulls.is_some() { logical.maybe() } else { logical };
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    let DataType::List(child) = field.data_type() else { unreachable!("Range bins are a list"); };
    let DataType::Struct(fields) = child.data_type() else { unreachable!("Range bin elements are structs"); };
    let arrow_error = |error| invalid("range-bins", error);
    let values = StructArray::try_new(fields.clone(), vec![
        Arc::new(TimestampMicrosecondArray::from(from).with_timezone("UTC")),
        Arc::new(TimestampMicrosecondArray::from(to).with_timezone("UTC")),
        Arc::new(Float64Array::from(weight)),
    ], None).map_err(arrow_error)?;
    let array = ListArray::try_new(Arc::clone(child), OffsetBuffer::new(offsets.into()), Arc::new(values), nulls)
        .map_err(arrow_error)?;
    let column = Column::Arrow { array: Arc::new(array), field, logical: Some(logical) };
    settle(column, &mut owner).map(|column| Some((column, owner)))
}

fn settle(column: Column, owner: &mut Arc<MemoryReservation>) -> Result<Column> {
    let lease = Arc::get_mut(owner).expect("The period projection owns its reservation");
    let retained = owned_projection_bytes(&column)?;
    if retained <= lease.bytes() { lease.shrink_to(retained)?; } else { lease.grow_to(retained)?; }
    Ok(column)
}

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}
