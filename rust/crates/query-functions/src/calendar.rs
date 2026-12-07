use std::sync::Arc;

use arrow_array::{Array, Date32Array, Date64Array, IntervalDayTimeArray, IntervalMonthDayNanoArray, IntervalYearMonthArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    NullArray, TimestampSecondArray, builder::PrimitiveBuilder, types::{ArrowPrimitiveType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType, Int32Type, IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano,
        IntervalMonthDayNanoType, IntervalYearMonthType, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType}};
use arrow_schema::{DataType, Field as ArrowField, IntervalUnit as ArrowIntervalUnit};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_expr::kernels::{AgeOperand, DateBin, DateBinInput, admit_epoch_day, calendar_age, cast_date_timestamp_ticks, cast_timestamp_epoch_day, cast_timestamp_ticks, extract_date, extract_timestamp, timestamp_difference_ticks, timestamp_interval_ticks, timestamp_truncation_zone, truncate_date32, truncate_date64, truncate_interval, truncate_timestamp};
use rtdb_plan::{BinaryOp, CastTarget, CastTimezone, Expr, Schema, TemporalCast, TemporalField, TemporalKind, temporal_arithmetic_type, truncation_zone};
use rtdb_value::{error::{AnomalyKind, Result}, logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit}, value::Value};
use rtdb_value::{zone::ZoneId, calendar::MILLIS_PER_DAY};

use rtdb_query_columnar::{Column, ColumnBatch, observed_scalar_column, owned_projection_bytes, plain_scalar, size_error};
use crate::parameters::BoundParameters;
use crate::{CalendarInput, CalendarType};

pub struct CalendarProjection<'a> {
    pub(super) memory: &'a Arc<MemoryBudget>,
    pub(super) timezone: &'a str,
    check: &'a (dyn Fn(usize) -> Result<()> + Sync),
}

impl<'a> CalendarProjection<'a> {
    pub fn new(memory: &'a Arc<MemoryBudget>, timezone: &'a str, check: &'a (dyn Fn(usize) -> Result<()> + Sync)) -> Self {
        Self { memory, timezone, check }
    }

    pub(super) fn check_cancelled_at(&self, row: usize) -> Result<()> { (self.check)(row) }
}

enum IntervalSource<'a> {
    Column(&'a Column),
    Constant(Option<IntervalMonthDayNano>),
}

struct IntervalInput<'a> {
    source: IntervalSource<'a>,
    scalar: ScalarType,
    truncation: Option<TemporalField>,
}

impl<'a> IntervalInput<'a> {
    fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters) -> Option<Self> {
        let interval = |ty: &LogicalType| match plain_scalar(ty)? {
            scalar @ (ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro) => Some(scalar.clone()),
            _ => None,
        };
        match expr {
            Expr::Literal(value) => {
                let scalar = interval(&value.logical_type())?;
                let constant = Self::value(value, &scalar)?;
                Some(Self { source: IntervalSource::Constant(constant), scalar, truncation: None })
            }
            Expr::Column { id, .. } => {
                let position = schema.position(*id)?;
                let scalar = interval(&schema.fields()[position].data_type)?;
                let column = batch.columns.get(position)?;
                if matches!(column, Column::Values(_)) { return None; }
                Some(Self { source: IntervalSource::Column(column), scalar, truncation: None })
            }
            Expr::Parameter { index, data_type } => {
                let scalar = interval(params.types().get(*index)?)?;
                if plain_scalar(data_type) != Some(&scalar) { return None; }
                let parameters = params.evaluator();
                let constant = match parameters.arrow_cell(*index) {
                    Some(cell) => Self::arrow(&scalar, cell.array, cell.field, None, cell.row)?,
                    None => Self::value(parameters.known(*index)?, &scalar)?,
                };
                Some(Self { source: IntervalSource::Constant(constant), scalar, truncation: None })
            }
            Expr::Call { name, args, return_type }
                if matches!(name.builtin(), Some(rtdb_plan::BuiltinFunction::SingleFieldInterval | rtdb_plan::BuiltinFunction::MultiFieldInterval))
                    && args.iter().all(|arg| matches!(arg, Expr::Literal(_))) =>
            {
                let scalar = interval(return_type)?;
                // A failing constructor is left to the row evaluator, which raises it at the first reached row.
                let scope = rtdb_budget::allocation::AllocationScope::new(batch.reservation().budget()).ok()?;
                let value = rtdb_expr::ImmutableExpr::try_new(expr.clone())?.evaluate(&scope).ok()?;
                let constant = Self::value(&value, &scalar)?;
                Some(Self { source: IntervalSource::Constant(constant), scalar, truncation: None })
            }
            _ => None,
        }
    }

    fn bind_truncation(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters) -> Option<Self> {
        let Expr::Call { name, args, return_type } = expr else { return None; };
        if !matches!(name.builtin(), Some(rtdb_plan::BuiltinFunction::DateTrunc)) { return None; }
        let [Expr::Literal(Value::Utf8(field)), source] = args.as_slice() else { return None; };
        let result = plain_scalar(return_type)?;
        let mut input = Self::bind(source, schema, batch, params)?;
        if &input.scalar != result { return None; }
        let field = TemporalField::parse(field).ok()?;
        if !field.supports(rtdb_plan::BuiltinFunction::DateTrunc, result) { return None; }
        input.truncation = Some(field);
        Some(input)
    }

    fn value(value: &Value, scalar: &ScalarType) -> Option<Option<IntervalMonthDayNano>> {
        let parts = match (value, scalar) {
            (Value::Null | Value::Undefined, _) => return Some(None),
            (Value::IntervalYearMonth(months), ScalarType::Interval(IntervalUnit::YearMonth)) =>
                IntervalMonthDayNano::new(*months, 0, 0),
            (Value::IntervalDayTime { days, milliseconds }, ScalarType::Interval(IntervalUnit::DayTime)) =>
                IntervalMonthDayNano::new(0, *days, i64::from(*milliseconds) * 1_000_000),
            (Value::IntervalMonthDayMicro { months, days, nanoseconds }, ScalarType::IntervalMonthDayMicro)
            | (Value::IntervalMonthDayNano { months, days, nanoseconds }, ScalarType::Interval(IntervalUnit::MonthDayNano)) =>
                IntervalMonthDayNano::new(*months, *days, *nanoseconds),
            _ => return None,
        };
        Some(Some(parts))
    }

    fn arrow(scalar: &ScalarType, array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize)
        -> Option<Option<IntervalMonthDayNano>>
    {
        if array.data_type() != field.data_type() || row >= array.len() { return None; }
        if field.data_type() == &DataType::Null && field.metadata().is_empty() && field.is_nullable()
            && logical.is_none_or(|ty| *ty == LogicalType::Null)
        {
            return Some(None);
        }
        if logical.is_some_and(|logical| plain_scalar(logical) != Some(scalar)) { return None; }
        if *scalar == ScalarType::IntervalMonthDayMicro {
            if field.extension_type_name() != Some("xt/intervalDMMType") { return None; }
        } else if !field.metadata().is_empty() { return None; }
        macro_rules! read {
            ($array:ty, $parts:expr) => {{
                let array = array.as_any().downcast_ref::<$array>()?;
                Some(array.is_valid(row).then(|| ($parts)(array.value(row))))
            }};
        }
        match (scalar, field.data_type()) {
            (ScalarType::Interval(IntervalUnit::YearMonth), DataType::Interval(ArrowIntervalUnit::YearMonth)) =>
                read!(IntervalYearMonthArray, |months| IntervalMonthDayNano::new(months, 0, 0)),
            (ScalarType::Interval(IntervalUnit::DayTime), DataType::Interval(ArrowIntervalUnit::DayTime)) =>
                read!(IntervalDayTimeArray, |parts: IntervalDayTime| IntervalMonthDayNano::new(0, parts.days, i64::from(parts.milliseconds) * 1_000_000)),
            (ScalarType::IntervalMonthDayMicro | ScalarType::Interval(IntervalUnit::MonthDayNano), DataType::Interval(ArrowIntervalUnit::MonthDayNano)) =>
                read!(IntervalMonthDayNanoArray, |parts| parts),
            _ => None,
        }
    }

    fn source_parts(&self, row: usize) -> Option<Option<IntervalMonthDayNano>> {
        match self.source {
            IntervalSource::Constant(parts) => Some(parts),
            IntervalSource::Column(column) => {
                let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
                Self::arrow(&self.scalar, array, field, logical, row)
            }
        }
    }

    fn parts(&self, row: usize) -> Result<Option<Option<IntervalMonthDayNano>>> {
        let Some(parts) = self.source_parts(row) else { return Ok(None); };
        let (Some(parts), Some(field)) = (parts, self.truncation) else { return Ok(Some(parts)); };
        let (months, days, nanos) = truncate_interval(field, parts.months, parts.days, parts.nanoseconds)?;
        Ok(Some(Some(IntervalMonthDayNano::new(months, days, nanos))))
    }
}

pub(super) struct BinStride<'a> {
    input: IntervalInput<'a>,
    pub(super) unit: TimeUnit,
}

impl<'a> BinStride<'a> {
    pub(super) fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters) -> Option<Self> {
        let input = IntervalInput::bind(expr, schema, batch, params)
            .or_else(|| IntervalInput::bind_truncation(expr, schema, batch, params))?;
        let unit = match input.scalar {
            ScalarType::IntervalMonthDayMicro => TimeUnit::Microsecond,
            ScalarType::Interval(IntervalUnit::MonthDayNano) => TimeUnit::Nanosecond,
            _ => return None,
        };
        Some(Self { input, unit })
    }

    pub(super) fn parts(&self, row: usize) -> Result<Option<Option<IntervalMonthDayNano>>> {
        self.input.parts(row)
    }
}

pub(super) struct CalendarOperand<'a> {
    input: CalendarInput<'a>,
    casts: Option<(&'a Expr, bool)>,
    pub(super) ty: CalendarType<'a>,
}

impl<'a> CalendarOperand<'a> {
    pub(super) fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, params: &'a BoundParameters, timezone: &'a str) -> Option<Self> {
        let mut leaf = expr;
        let mut ty = None;
        while let Expr::Cast { expr, target: CastTarget::Temporal(target) } = leaf {
            let cast_type = timestamp_cast_type(target, timezone)?;
            ty.get_or_insert(cast_type);
            leaf = expr;
        }
        let input = CalendarInput::bind(leaf, schema, batch, params.evaluator(), params.types())?;
        let Some(ty) = ty else { return Some(Self::direct(input)); };
        let eager = match leaf {
            Expr::Column { id, .. } => schema.get(*id)?.data_type.nullable(),
            Expr::Parameter { index, .. } => params.types().get(*index)?.nullable(),
            _ => false,
        };
        Some(Self { input, casts: Some((expr, eager)), ty })
    }

    fn direct(input: CalendarInput<'a>) -> Self {
        Self { ty: input.ty, input, casts: None }
    }

    fn ticks(&self, row: usize, timezone: &str) -> Result<Option<Option<i64>>> {
        let Some(cell) = self.prepare(row, timezone)? else { return Ok(None); };
        cell.map(|cell| cell.demand(timezone)).transpose().map(Some)
    }

    pub(super) fn prepare(&self, row: usize, timezone: &str) -> Result<Option<Option<CalendarCell<'a>>>> {
        let Some(ticks) = self.input.ticks(row) else { return Ok(None); };
        let Some(ticks) = ticks else { return Ok(Some(None)); };
        let cell = match self.casts {
            None => CalendarCell::Ticks(ticks),
            // A cast with a nullable declared type boxes its payload while the scalar call prepares its arguments.
            Some((casts, true)) => CalendarCell::Ticks(cast_ticks(casts, self.input.ty, ticks, timezone)?.0),
            Some((casts, false)) => CalendarCell::Cast { ticks, input: self.input.ty, casts },
        };
        Ok(Some(Some(cell)))
    }
}

pub(super) enum CalendarCell<'a> {
    Ticks(i64),
    Cast { ticks: i64, input: CalendarType<'a>, casts: &'a Expr },
}

impl CalendarCell<'_> {
    pub(super) fn demand(&self, timezone: &str) -> Result<i64> {
        match self {
            Self::Ticks(ticks) => Ok(*ticks),
            Self::Cast { ticks, input, casts } => cast_ticks(casts, *input, *ticks, timezone).map(|(ticks, _)| ticks),
        }
    }
}

fn timestamp_cast_type<'a>(target: &'a TemporalCast, timezone: &'a str) -> Option<CalendarType<'a>> {
    let label = match &target.kind {
        TemporalKind::TimestampLocal => None,
        TemporalKind::TimestampZone(CastTimezone::Explicit(label)) => Some(label.as_str()),
        TemporalKind::TimestampZone(CastTimezone::Session) => Some(timezone),
        _ => return None,
    };
    Some(CalendarType::Timestamp(target.unit, label))
}

fn cast_ticks<'a>(expr: &'a Expr, source: CalendarType<'a>, ticks: i64, timezone: &'a str) -> Result<(i64, CalendarType<'a>)> {
    let Expr::Cast { expr, target: CastTarget::Temporal(target) } = expr else { return Ok((ticks, source)); };
    let (ticks, source) = stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || cast_ticks(expr, source, ticks, timezone))?;
    let ty = timestamp_cast_type(target, timezone).expect("bound timestamp cast");
    let CalendarType::Timestamp(unit, label) = ty else { unreachable!("bound timestamp cast") };
    // Scalar casts over typed dates and timestamps use the target unit without text precision quantization.
    Ok((source.cast_timestamp(ticks, unit, label.is_some(), timezone)?, ty))
}

/// Whether `project` has a writer for the shape of `expr`; its operands' types and layouts decide per batch.
pub fn shaped(expr: &Expr) -> bool {
    fn leaf(expr: &Expr) -> bool { matches!(expr, Expr::Column { .. } | Expr::Parameter { .. } | Expr::Literal(_)) }
    fn interval(expr: &Expr) -> bool {
        leaf(expr) || matches!(expr, Expr::Call { name, args, .. }
            if matches!(name.builtin(), Some(rtdb_plan::BuiltinFunction::SingleFieldInterval | rtdb_plan::BuiltinFunction::MultiFieldInterval))
                && args.iter().all(|arg| matches!(arg, Expr::Literal(_))))
    }
    fn operand(mut expr: &Expr) -> bool {
        while let Expr::Cast { expr: inner, target: CastTarget::Temporal(target) } = expr {
            if timestamp_cast_type(target, "UTC").is_none() { return false; }
            expr = inner;
        }
        leaf(expr)
    }
    match expr {
        Expr::Cast { target: CastTarget::Temporal(_), .. } => operand(expr),
        Expr::Binary { op: BinaryOp::Add | BinaryOp::Subtract, left, right } =>
            matches!(plain_scalar(&expr.data_type()), Some(ScalarType::Timestamp { .. } | ScalarType::Duration(_))) && interval(left) && interval(right),
        Expr::Call { name, args, return_type } => {
            let Some(result) = plain_scalar(return_type) else { return false; };
            match (name.builtin(), args.as_slice()) {
                (Some(rtdb_plan::BuiltinFunction::Extract), [Expr::Literal(Value::Utf8(_)), source]) => *result == ScalarType::I32 && leaf(source),
                (Some(rtdb_plan::BuiltinFunction::DateTrunc), [Expr::Literal(Value::Utf8(_)), source]) => interval(source),
                (Some(rtdb_plan::BuiltinFunction::DateTrunc), [Expr::Literal(Value::Utf8(_)), source, Expr::Literal(Value::Utf8(_))]) => leaf(source),
                (Some(rtdb_plan::BuiltinFunction::DateBin), [stride, source]) => interval(stride) && operand(source),
                (Some(rtdb_plan::BuiltinFunction::DateBin), [stride, source, origin]) => interval(stride) && operand(source) && operand(origin),
                (Some(rtdb_plan::BuiltinFunction::Age), [end, start]) => operand(end) && operand(start),
                _ => false,
            }
        }
        _ => false,
    }
}

pub fn project(expr: &Expr, schema: &Schema, batch: &ColumnBatch, params: &BoundParameters, context: &CalendarProjection<'_>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    if let Expr::Cast { expr: source, target } = expr { return cast(expr, source, target, schema, batch, params, context); }
    if let Expr::Binary { op, left, right } = expr { return arithmetic(*op, left, right, schema, batch, params, context); }
    let Expr::Call { name, args, return_type } = expr else { return Ok(None); };
    if batch.len == 0 { return Ok(None); }
    let Some(result) = plain_scalar(return_type) else { return Ok(None); };
    match (name.builtin(), args.as_slice()) {
        (Some(rtdb_plan::BuiltinFunction::Extract), [Expr::Literal(Value::Utf8(field)), operand]) if *result == ScalarType::I32 => {
            let Some(source) = CalendarInput::bind(operand, schema, batch, params.evaluator(), params.types()) else { return Ok(None); };
            let operand_type = operand.data_type();
            let Some(scalar) = plain_scalar(&operand_type) else { return Ok(None); };
            if CalendarType::of(scalar) != Some(source.ty) { return Ok(None); }
            let Ok(field) = TemporalField::parse(field) else { return Ok(None); };
            if !field.supports(rtdb_plan::BuiltinFunction::Extract, scalar) { return Ok(None); }
            match source.ty {
                CalendarType::DateDay | CalendarType::DateMilli => build::<Int32Type>(batch, context, result, |row| {
                    source.map_ticks(row, |ticks| extract_date(field, source.ty.epoch_day_or_ticks(ticks)))
                }),
                CalendarType::Timestamp(TimeUnit::Microsecond, _) => Ok(None),
                CalendarType::Timestamp(unit, label) => {
                    let Ok(zone) = label.map(ZoneId::parse).transpose() else { return Ok(None); };
                    build::<Int32Type>(batch, context, result, |row| {
                        source.map_ticks(row, |ticks| extract_timestamp(field, ticks, unit, zone))
                    })
                }
            }
        }
        (Some(rtdb_plan::BuiltinFunction::DateTrunc), [_, _]) if matches!(result, ScalarType::Interval(_) | ScalarType::IntervalMonthDayMicro) => {
            let Some(source) = IntervalInput::bind_truncation(expr, schema, batch, params) else { return Ok(None); };
            match result {
                ScalarType::Interval(IntervalUnit::YearMonth) => build::<IntervalYearMonthType>(batch, context, result, |row| {
                    Ok(source.parts(row)?.map(|parts| parts.map(|parts| parts.months)))
                }),
                ScalarType::Interval(IntervalUnit::DayTime) => build::<IntervalDayTimeType>(batch, context, result, |row| {
                    Ok(source.parts(row)?.map(|parts| parts.map(|parts| {
                        // Truncation only reduces the magnitude of the original i32 millisecond count.
                        IntervalDayTime::new(parts.days, (parts.nanoseconds / 1_000_000) as i32)
                    })))
                }),
                _ => build::<IntervalMonthDayNanoType>(batch, context, result, |row| source.parts(row)),
            }
        }
        (Some(rtdb_plan::BuiltinFunction::DateTrunc), [Expr::Literal(Value::Utf8(field)), source] | [Expr::Literal(Value::Utf8(field)), source, _]) => {
            let Some(source) = CalendarInput::bind(source, schema, batch, params.evaluator(), params.types()) else { return Ok(None); };
            if CalendarType::of(result) != Some(source.ty) { return Ok(None); }
            let Ok(field) = TemporalField::parse(field) else { return Ok(None); };
            if !field.supports(rtdb_plan::BuiltinFunction::DateTrunc, result) { return Ok(None); }
            let override_zone = match args.get(2) {
                None => None,
                Some(Expr::Literal(Value::Utf8(zone))) if matches!(source.ty, CalendarType::Timestamp(_, Some(_))) => {
                    let Ok(zone) = truncation_zone(zone) else { return Ok(None); };
                    Some(zone)
                }
                _ => return Ok(None),
            };
            match source.ty {
                CalendarType::DateDay => build::<Date32Type>(batch, context, result, |row| {
                    source.map_ticks(row, |ticks| truncate_date32(field, ticks))
                }),
                CalendarType::DateMilli => build::<Date64Type>(batch, context, result, |row| {
                    source.map_ticks(row, |ticks| truncate_date64(field, ticks))
                }),
                CalendarType::Timestamp(unit, label) => {
                    let Ok(zone) = timestamp_truncation_zone(field, label, override_zone) else { return Ok(None); };
                    let cell = |row| source.map_ticks(row, |ticks| truncate_timestamp(field, ticks, unit, zone.as_ref()));
                    match unit {
                        TimeUnit::Second => build::<TimestampSecondType>(batch, context, result, cell),
                        TimeUnit::Millisecond => build::<TimestampMillisecondType>(batch, context, result, cell),
                        TimeUnit::Microsecond => build::<TimestampMicrosecondType>(batch, context, result, cell),
                        TimeUnit::Nanosecond => build::<TimestampNanosecondType>(batch, context, result, cell),
                    }
                }
            }
        }
        (Some(rtdb_plan::BuiltinFunction::DateBin), [stride, source] | [stride, source, _]) => {
            let timezone = context.timezone;
            let Some(stride) = BinStride::bind(stride, schema, batch, params) else { return Ok(None); };
            let Some(source) = CalendarOperand::bind(source, schema, batch, params, timezone) else { return Ok(None); };
            let origin = match args.get(2) {
                None => CalendarOperand::direct(CalendarInput::constant(
                    0, CalendarType::Timestamp(TimeUnit::Microsecond, Some("UTC")),
                )),
                Some(origin) => {
                    let Some(origin) = CalendarOperand::bind(origin, schema, batch, params, timezone) else { return Ok(None); };
                    origin
                }
            };
            let ScalarType::Timestamp { unit, timezone: result_zone } = result else { return Ok(None); };
            let origin_type = origin.ty.bin_input();
            let Some(bin) = DateBin::new(stride.unit, source.ty.bin_input(), origin_type) else { return Ok(None); };
            if *unit != bin.output_unit() || result_zone.as_deref() != origin_type.zone() { return Ok(None); }
            let cell = |row| {
                let Some(stride_parts) = stride.parts(row)? else { return Ok(None); };
                let Some(origin_cell) = origin.prepare(row, timezone)? else { return Ok(None); };
                let origin_ticks = origin_cell.map(|cell| cell.demand(timezone)).transpose()?;
                let (Some(parts), Some(origin_ticks)) = (stride_parts, origin_ticks) else { return Ok(Some(None)); };
                let Some(source_cell) = source.prepare(row, timezone)? else { return Ok(None); };
                let Some(source_cell) = source_cell else { return Ok(Some(None)); };
                let source_ticks = source.ty.epoch_day_or_ticks(source_cell.demand(timezone)?);
                let origin_ticks = origin.ty.epoch_day_or_ticks(origin_ticks);
                bin.cell((parts.months, parts.days, parts.nanoseconds), source_ticks, origin_ticks, timezone)
                    .map(|value| Some(Some(value)))
            };
            match unit {
                TimeUnit::Microsecond => build::<TimestampMicrosecondType>(batch, context, result, cell),
                TimeUnit::Nanosecond => build::<TimestampNanosecondType>(batch, context, result, cell),
                _ => Ok(None),
            }
        }
        (Some(rtdb_plan::BuiltinFunction::Age), [end, start]) => {
            let timezone = context.timezone;
            let (Some(end), Some(start)) = (CalendarOperand::bind(end, schema, batch, params, timezone), CalendarOperand::bind(start, schema, batch, params, timezone))
                else { return Ok(None); };
            let inputs = [end.ty, start.ty];
            let expected = if inputs.iter().any(|ty| matches!(ty, CalendarType::Timestamp(TimeUnit::Nanosecond, _))) {
                ScalarType::Interval(IntervalUnit::MonthDayNano)
            } else { ScalarType::IntervalMonthDayMicro };
            if *result != expected { return Ok(None); }
            let needs_zone = inputs.iter().any(|ty| matches!(ty, CalendarType::Timestamp(_, Some(_))));
            let Ok(zone) = needs_zone.then(|| ZoneId::parse(timezone)).transpose() else { return Ok(None); };
            build::<IntervalMonthDayNanoType>(batch, context, result, |row| {
                let Some(end_cell) = end.prepare(row, timezone)? else { return Ok(None); };
                let Some(end_cell) = end_cell else { return Ok(Some(None)); };
                let Some(start_cell) = start.prepare(row, timezone)? else { return Ok(None); };
                let Some(start_cell) = start_cell else { return Ok(Some(None)); };
                let end_ticks = end_cell.demand(timezone)?;
                let start_ticks = start_cell.demand(timezone)?;
                let (months, days, nanos) = calendar_age(end.ty.age_operand(end_ticks, zone.as_ref()), start.ty.age_operand(start_ticks, zone.as_ref()))?;
                Ok(Some(Some(IntervalMonthDayNano::new(months, days, nanos))))
            })
        }
        _ => Ok(None),
    }
}

fn cast(expr: &Expr, source: &Expr, target: &CastTarget, schema: &Schema, batch: &ColumnBatch, params: &BoundParameters, context: &CalendarProjection<'_>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    if batch.len == 0 { return Ok(None); }
    let timezone = context.timezone;
    let built = match target {
        CastTarget::Temporal(_) => {
            let Some(operand) = CalendarOperand::bind(expr, schema, batch, params, timezone) else { return Ok(None); };
            let CalendarType::Timestamp(unit, label) = operand.ty else { return Ok(None); };
            let result = ScalarType::Timestamp { unit, timezone: label.map(str::to_owned) };
            let cell = |row| operand.ticks(row, timezone);
            match unit {
                TimeUnit::Second => build::<TimestampSecondType>(batch, context, &result, cell),
                TimeUnit::Millisecond => build::<TimestampMillisecondType>(batch, context, &result, cell),
                TimeUnit::Microsecond => build::<TimestampMicrosecondType>(batch, context, &result, cell),
                TimeUnit::Nanosecond => build::<TimestampNanosecondType>(batch, context, &result, cell),
            }
        }
        CastTarget::Fixed(LogicalType::Scalar(ScalarType::DateDay)) => {
            let Some(operand) = CalendarOperand::bind(source, schema, batch, params, timezone) else { return Ok(None); };
            let ty = operand.ty;
            if ty == CalendarType::DateDay { return Ok(None); }
            build::<Date32Type>(batch, context, &ScalarType::DateDay, |row| {
                let Some(ticks) = operand.ticks(row, timezone)? else { return Ok(None); };
                ticks.map(|ticks| admit_epoch_day(match ty {
                    CalendarType::Timestamp(unit, label) => cast_timestamp_epoch_day(ticks, unit, label.is_some(), timezone)?,
                    _ => ty.epoch_day_or_ticks(ticks),
                })).transpose().map(Some)
            })
        }
        _ => return Ok(None),
    }?;
    evaluator_null_layout(built, batch)
}

fn arithmetic(op: BinaryOp, left: &Expr, right: &Expr, schema: &Schema, batch: &ColumnBatch, params: &BoundParameters, context: &CalendarProjection<'_>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    if batch.len == 0 || !matches!(op, BinaryOp::Add | BinaryOp::Subtract) { return Ok(None); }
    let built = if let Some(interval) = IntervalInput::bind(right, schema, batch, params) {
        let Some(source) = CalendarInput::bind(left, schema, batch, params.evaluator(), params.types()) else { return Ok(None); };
        shift(op, &source, &interval, false, batch, context)?
    } else if op == BinaryOp::Add && let Some(interval) = IntervalInput::bind(left, schema, batch, params) {
        let Some(source) = CalendarInput::bind(right, schema, batch, params.evaluator(), params.types()) else { return Ok(None); };
        shift(op, &source, &interval, true, batch, context)?
    } else if op == BinaryOp::Subtract {
        let (Some(left), Some(right)) = (CalendarInput::bind(left, schema, batch, params.evaluator(), params.types()), CalendarInput::bind(right, schema, batch, params.evaluator(), params.types()))
            else { return Ok(None); };
        let (CalendarType::Timestamp(left_unit, left_zone), CalendarType::Timestamp(right_unit, right_zone)) = (left.ty, right.ty)
            else { return Ok(None); };
        // A zoned and a local operand are both localized in the session zone, which these ticks do not model.
        if left_zone.is_some() != right_zone.is_some() { return Ok(None); }
        let unit = left_unit.max(right_unit);
        let cell = |row| {
            let (Some(left_ticks), Some(right_ticks)) = (left.ticks(row), right.ticks(row)) else { return Ok(None); };
            let (Some(left_ticks), Some(right_ticks)) = (left_ticks, right_ticks) else { return Ok(Some(None)); };
            timestamp_difference_ticks(left_ticks, left_unit, right_ticks, right_unit, unit).map(|ticks| Some(Some(ticks)))
        };
        let result = ScalarType::Duration(unit);
        match unit {
            TimeUnit::Second => build::<DurationSecondType>(batch, context, &result, cell),
            TimeUnit::Millisecond => build::<DurationMillisecondType>(batch, context, &result, cell),
            TimeUnit::Microsecond => build::<DurationMicrosecondType>(batch, context, &result, cell),
            TimeUnit::Nanosecond => build::<DurationNanosecondType>(batch, context, &result, cell),
        }?
    } else { return Ok(None); };
    evaluator_null_layout(built, batch)
}

fn shift(op: BinaryOp, source: &CalendarInput<'_>, interval: &IntervalInput<'_>, interval_first: bool, batch: &ColumnBatch, context: &CalendarProjection<'_>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    let CalendarType::Timestamp(source_unit, label) = source.ty else { return Ok(None); };
    let source_type = ScalarType::Timestamp { unit: source_unit, timezone: label.map(str::to_owned) };
    let (left, right) = if interval_first { (&interval.scalar, &source_type) } else { (&source_type, &interval.scalar) };
    let Some(result) = temporal_arithmetic_type(op, left, right) else { return Ok(None); };
    let ScalarType::Timestamp { unit, timezone } = &result else { return Ok(None); };
    let sign = if op == BinaryOp::Subtract { -1 } else { 1 };
    let cell = |row| {
        let Some(ticks) = source.ticks(row) else { return Ok(None); };
        let Some(parts) = interval.parts(row)? else { return Ok(None); };
        let (Some(ticks), Some(parts)) = (ticks, parts) else { return Ok(Some(None)); };
        timestamp_interval_ticks(ticks, source_unit, *unit, timezone.as_deref(), (parts.months, parts.days, parts.nanoseconds), sign)
            .map(|ticks| Some(Some(ticks)))
    };
    match unit {
        TimeUnit::Second => build::<TimestampSecondType>(batch, context, &result, cell),
        TimeUnit::Millisecond => build::<TimestampMillisecondType>(batch, context, &result, cell),
        TimeUnit::Microsecond => build::<TimestampMicrosecondType>(batch, context, &result, cell),
        TimeUnit::Nanosecond => build::<TimestampNanosecondType>(batch, context, &result, cell),
    }
}

fn evaluator_null_layout(built: Option<(Column, Arc<MemoryReservation>)>, batch: &ColumnBatch) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some((column, mut owner)) = built else { return Ok(None); };
    let Column::Arrow { array, .. } = &column else { return Ok(Some((column, owner))); };
    if array.null_count() != batch.len { return Ok(Some((column, owner))); }
    // The scalar evaluator packs a page of null results as an untyped null column.
    drop(column);
    let column = observed_scalar_column(NullArray::new(batch.len))?;
    let retained = owned_projection_bytes(&column)?;
    let lease = Arc::get_mut(&mut owner).expect("Calendar projection owns its reservation");
    if retained <= lease.bytes() { lease.shrink_to(retained)?; } else { lease.grow_to(retained)?; }
    Ok(Some((column, owner)))
}

fn build<T: ArrowPrimitiveType>(batch: &ColumnBatch, context: &CalendarProjection<'_>, scalar: &ScalarType,
    mut cell: impl FnMut(usize) -> Result<Option<Option<T::Native>>>) -> Result<Option<(Column, Arc<MemoryReservation>)>>
{
    let zone_bytes = match scalar {
        ScalarType::Timestamp { timezone: Some(zone), .. } => zone.len().checked_mul(4).ok_or_else(size_error)?,
        _ => 0,
    };
    let bytes = batch.len.checked_mul(size_of::<T::Native>() + 1)
        .and_then(|bytes| bytes.checked_add(zone_bytes)?.checked_add(4096)).ok_or_else(size_error)?;
    let mut owner = match context.memory.reserve(bytes) {
        Ok(owner) => owner,
        Err(error) if error.is(AnomalyKind::ResourceExhausted) => return Ok(None),
        Err(error) => return Err(error),
    };
    let logical = LogicalType::Scalar(scalar.clone());
    let base_field = rtdb_columnar::to_field("value", &logical)?;
    let mut out = PrimitiveBuilder::<T>::with_capacity(batch.len).with_data_type(base_field.data_type().clone());
    for row in 0..batch.len {
        context.check_cancelled_at(row)?;
        let Some(value) = cell(row)? else { return Ok(None); };
        out.append_option(value);
    }
    let array = out.finish();
    let column = if *scalar == ScalarType::I32 {
        observed_scalar_column(array)?
    } else {
        let (logical, field) = if array.null_count() != 0 { (logical.maybe(), base_field.with_nullable(true)) } else { (logical, base_field) };
        Column::Arrow { array: Arc::new(array), field: Arc::new(field), logical: Some(logical) }
    };
    let retained = owned_projection_bytes(&column)?;
    let lease = Arc::get_mut(&mut owner).expect("Calendar projection owns its reservation");
    if retained <= lease.bytes() { lease.shrink_to(retained)?; } else { lease.grow_to(retained)?; }
    Ok(Some((column, owner)))
}
