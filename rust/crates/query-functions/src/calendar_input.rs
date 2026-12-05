use arrow_array::{
    Array, Date32Array, Date64Array, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_expr::kernels::{AgeOperand, DateBinInput, cast_date_timestamp_ticks, cast_timestamp_ticks};
use rtdb_value::{zone::ZoneId, calendar::MILLIS_PER_DAY};
use rtdb_plan::{Expr, Schema};
use rtdb_query_columnar::{Column, ColumnBatch, plain_scalar};
use rtdb_value::{logical::{LogicalType, ScalarType, TimeUnit}, error::Result, value::Value};

enum CalendarSource<'a> {
    Column(&'a Column),
    Constant(Option<i64>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CalendarType<'a> {
    DateDay,
    DateMilli,
    Timestamp(TimeUnit, Option<&'a str>),
}

impl<'a> CalendarType<'a> {
    pub fn of(scalar: &'a ScalarType) -> Option<Self> {
        Some(match scalar {
            ScalarType::DateDay => Self::DateDay,
            ScalarType::DateMilli => Self::DateMilli,
            ScalarType::Timestamp { unit, timezone } => Self::Timestamp(*unit, timezone.as_deref()),
            _ => return None,
        })
    }

    pub fn bin_input(self) -> DateBinInput<'a> {
        match self {
            Self::DateDay | Self::DateMilli => DateBinInput::Date,
            Self::Timestamp(unit, label) => DateBinInput::Timestamp(unit, label),
        }
    }

    pub fn epoch_day_or_ticks(self, ticks: i64) -> i64 {
        match self {
            Self::DateMilli => ticks.div_euclid(MILLIS_PER_DAY),
            _ => ticks,
        }
    }

    pub fn age_operand<'zone>(self, ticks: i64, zone: Option<&'zone ZoneId>) -> AgeOperand<'zone> {
        match self {
            Self::DateDay => AgeOperand::Date(ticks),
            Self::DateMilli => AgeOperand::Date(ticks.div_euclid(MILLIS_PER_DAY)),
            Self::Timestamp(unit, label) => AgeOperand::Timestamp(ticks, unit, label.and(zone)),
        }
    }

    pub fn cast_timestamp(self, ticks: i64, unit: TimeUnit, zoned: bool, timezone: &str) -> Result<i64> {
        match self {
            Self::DateDay => cast_date_timestamp_ticks(ticks, unit, zoned, timezone),
            Self::DateMilli => cast_date_timestamp_ticks(ticks.div_euclid(MILLIS_PER_DAY), unit, zoned, timezone),
            Self::Timestamp(source, label) => cast_timestamp_ticks(ticks, source, label.is_some(), unit, zoned, timezone),
        }
    }
}

pub struct CalendarInput<'a> {
    source: CalendarSource<'a>,
    pub ty: CalendarType<'a>,
}

impl<'a> CalendarInput<'a> {
    pub(super) fn constant(ticks: i64, ty: CalendarType<'a>) -> Self {
        Self { source: CalendarSource::Constant(Some(ticks)), ty }
    }

    pub fn bind(expr: &'a Expr, schema: &'a Schema, batch: &'a ColumnBatch, parameters: rtdb_expr::Parameters<'a>, parameter_types: &'a [LogicalType]) -> Option<Self> {
        let (source, ty) = match expr {
            Expr::Literal(value) => {
                let (value, ty) = Self::value(value)?;
                (CalendarSource::Constant(Some(value)), ty)
            }
            Expr::Column { id, .. } => {
                let position = schema.position(*id)?;
                let ty = CalendarType::of(plain_scalar(&schema.fields()[position].data_type)?)?;
                return Self::column(batch.columns.get(position)?, ty);
            }
            Expr::Parameter { index, data_type } => {
                let declared = plain_scalar(parameter_types.get(*index)?)?;
                if plain_scalar(data_type) != Some(declared) { return None; }
                let ty = CalendarType::of(declared)?;
                let ticks = match parameters.arrow_cell(*index) {
                    Some(cell) => Self::read_arrow(ty, cell.array, cell.field, None, cell.row)?,
                    None => match parameters.known(*index)? {
                        Value::Null | Value::Undefined => None,
                        value => {
                            let (ticks, actual) = Self::value(value)?;
                            if actual != ty { return None; }
                            Some(ticks)
                        }
                    },
                };
                (CalendarSource::Constant(ticks), ty)
            }
            _ => return None,
        };
        Some(Self { source, ty })
    }

    pub fn column(column: &'a Column, ty: CalendarType<'a>) -> Option<Self> {
        (!matches!(column, Column::Values(_))).then_some(Self { source: CalendarSource::Column(column), ty })
    }

    pub fn value(value: &'a Value) -> Option<(i64, CalendarType<'a>)> {
        match value {
            Value::Timestamp { value, unit, timezone } => Some((*value, CalendarType::Timestamp(*unit, timezone.as_deref()))),
            Value::DateDay(days) => Some((i64::from(*days), CalendarType::DateDay)),
            Value::DateMilli(ms) => Some((*ms, CalendarType::DateMilli)),
            _ => None,
        }
    }

    pub fn ticks(&self, row: usize) -> Option<Option<i64>> {
        let column = match self.source {
            CalendarSource::Constant(value) => return Some(value),
            CalendarSource::Column(column) => column,
        };
        let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
        Self::read_arrow(self.ty, array, field, logical, row)
    }

    pub fn read_arrow(ty: CalendarType<'_>, array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>, row: usize) -> Option<Option<i64>> {
        if array.data_type() != field.data_type() || row >= array.len() || !field.metadata().is_empty() { return None; }
        if array.data_type() == &DataType::Null && field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null) {
            return Some(None);
        }
        match (logical, ty, array.data_type()) {
            (Some(logical), _, _) if plain_scalar(logical).and_then(CalendarType::of) == Some(ty) => {}
            (None, CalendarType::DateDay, DataType::Date32) | (None, CalendarType::DateMilli, DataType::Date64) => {}
            (None, CalendarType::Timestamp(_, label), DataType::Timestamp(_, physical_zone)) if physical_zone.as_deref() == label => {}
            _ => return None,
        }
        let array = array.as_any();
        macro_rules! read {
            ($ty:ty) => {{
                let array = array.downcast_ref::<$ty>()?;
                Some(array.is_valid(row).then(|| i64::from(array.value(row))))
            }};
        }
        match ty {
            CalendarType::DateDay => read!(Date32Array),
            CalendarType::DateMilli => read!(Date64Array),
            CalendarType::Timestamp(TimeUnit::Second, _) => read!(TimestampSecondArray),
            CalendarType::Timestamp(TimeUnit::Millisecond, _) => read!(TimestampMillisecondArray),
            CalendarType::Timestamp(TimeUnit::Microsecond, _) => read!(TimestampMicrosecondArray),
            CalendarType::Timestamp(TimeUnit::Nanosecond, _) => read!(TimestampNanosecondArray),
        }
    }

    pub fn map_ticks<T>(&self, row: usize, f: impl FnOnce(i64) -> Result<T>) -> Result<Option<Option<T>>> {
        self.ticks(row).map(|ticks| ticks.map(f).transpose()).transpose()
    }
}
