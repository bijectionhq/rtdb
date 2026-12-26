use std::sync::Arc;

use arrow_array::{Array, ArrayRef, ArrowPrimitiveType, cast::AsArray, types::{Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType, DurationSecondType, Time32MillisecondType, Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType}};
use arrow_schema::{DataType, Field, TimeUnit as Unit, UnionMode};

use crate::{
    coercion::{Entering, refusal},
    column_scalar::column_scalar,
    error::Result,
    extension::{EXTENSION_NAME_KEY, ExtensionType},
    id::Keyword,
    logical::{LogicalType, ScalarType, TimeUnit},
    numeric_list::{NumericSpan, self},
    value::Value,
    walks,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_list_step;
#[path = "scalar_list_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scalar_list_w29_step;
use scalar_list_step::{JudgedRows, Leaf, Observed, day_number, judged_rows, judges_row, leaf_storage, lends_cell, observed, plain_mixture, row_end, takes_storage};
use scalar_list_w29_step::{Precision, TimeArray, time_array};

#[derive(Clone, Debug)]
pub struct ScalarList {
    field: Arc<Field>,
    array: ArrayRef,
    scalar: Option<ScalarType>,
}

impl ScalarList {
    /// The list, or nothing where another storage has to hold it. A local time outside the calendar is refused.
    pub(crate) fn new(field: Arc<Field>, array: ArrayRef) -> Result<Option<Self>> {
        let scalar = Self::supported_type(&field);
        if !takes_storage(field.data_type() == array.data_type(), scalar.is_some(), Self::is_mixture(&field)) {
            return Ok(None);
        }
        judge_local_times(array.as_ref())?;
        Ok(Some(Self { field, array, scalar }))
    }

    fn is_mixture(field: &Field) -> bool {
        let DataType::Union(fields, UnionMode::Dense) = field.data_type() else { return false };
        let unreadable = walks::find(fields.iter(), |(tag, leg)| Self::leaf_type(leg).is_none().then_some(tag));
        plain_mixture(field.metadata().contains_key(EXTENSION_NAME_KEY), unreadable.is_none())
    }

    /// The type of a list that this storage holds. Numbers have a storage of their own, and the types without a reader here
    /// are held as values.
    pub fn supported_type(field: &Field) -> Option<ScalarType> {
        let extension = match field.metadata().get(EXTENSION_NAME_KEY) {
            None => None,
            Some(name) => Some(ExtensionType::from_name(name)?),
        };
        column_scalar(field, extension).ok().flatten().filter(crate::scalar_table::list_reader)
    }

    pub fn leaf_type(field: &Field) -> Option<LogicalType> {
        let nested = matches!(field.data_type(), DataType::Union(..) | DataType::RunEndEncoded(..));
        match leaf_storage(Self::supported_type(field), nested, numeric_list::supported_scalar(field, true)) {
            Leaf::Scalar(scalar) => Some(LogicalType::Scalar(scalar)),
            Leaf::Number => Some(numeric_list::scalar_type(field)),
            Leaf::Other => None,
        }
    }

    pub(crate) fn admit_signed(&mut self) {
        if let Some((field, array)) = numeric_list::signed_layout(&self.field, &self.array) {
            self.field = Arc::new(field);
            self.array = array;
        }
    }

    pub fn field(&self) -> &Arc<Field> {
        &self.field
    }
    pub fn array(&self) -> &ArrayRef {
        &self.array
    }

    pub(crate) fn slice(&self, offset: usize, len: usize) -> Self {
        Self { field: self.field.clone(), array: self.array.slice(offset, len), scalar: self.scalar.clone() }
    }

    #[allow(clippy::expect_used, reason = "`new` took the scalar type, or a leaf type for each union leg.")]
    pub(crate) fn observed_type(&self) -> LogicalType {
        if let DataType::Union(fields, UnionMode::Dense) = self.field.data_type() {
            return numeric_list::observed_union_type(fields, self.array.as_union(), |field| {
                Self::leaf_type(field).expect("validated mixed list leaf")
            });
        }
        let scalar = || LogicalType::Scalar(self.scalar.clone().expect("plain scalar list"));
        match observed(self.array.len(), self.array.null_count()) {
            Observed::Empty => LogicalType::Nothing,
            Observed::AllNull => LogicalType::Null,
            Observed::SomeNull => scalar().maybe(),
            Observed::NoNull => scalar(),
        }
    }

    #[allow(clippy::expect_used, reason = "The array has the type of the field, so each tag names a leg.")]
    fn active_cell(&self, index: usize) -> (&Field, &dyn Array, usize) {
        let array = self.array.as_ref();
        let DataType::Union(fields, _) = self.field.data_type() else {
            return (&self.field, array, index);
        };
        let union = array.as_union();
        let tag = union.type_id(index);
        let offset = union.value_offset(index);
        let (_, field) = fields.iter().find(|(id, _)| *id == tag).expect("validated union tag");
        (field.as_ref(), union.child(tag).as_ref(), offset)
    }

    pub(crate) fn utf8(&self, index: usize) -> Option<&str> {
        let (field, array, row) = self.active_cell(index);
        lends_cell(field.data_type() == &DataType::Utf8, field.metadata().contains_key(EXTENSION_NAME_KEY), array.is_valid(row))
            .then(|| array.as_string::<i32>().value(row))
    }

    pub(crate) fn binary(&self, index: usize) -> Option<&[u8]> {
        let (field, array, row) = self.active_cell(index);
        lends_cell(field.data_type() == &DataType::Binary, field.metadata().contains_key(EXTENSION_NAME_KEY), array.is_valid(row))
            .then(|| array.as_binary::<i32>().value(row))
    }

    #[allow(clippy::expect_used, clippy::unwrap_used, reason = "`new` took a leg that is no scalar as a numeric input, and the span holds one row.")]
    pub(crate) fn value(&self, index: usize) -> Value {
        if let Some(scalar) = &self.scalar {
            return Self::scalar_value(scalar, self.array.as_ref(), index);
        }
        let (field, array, row) = self.active_cell(index);
        if let Some(scalar) = Self::supported_type(field) {
            Self::scalar_value(&scalar, array, row)
        } else {
            NumericSpan::new(field, array, row..row_end(row)).expect("validated mixed list leaf")
                .get(0).unwrap().into_value()
        }
    }

    fn scalar_value(scalar: &ScalarType, array: &dyn Array, index: usize) -> Value {
        if array.is_null(index) { return Value::Null; }
        match scalar {
            ScalarType::Bool => Value::Bool(array.as_boolean().value(index)),
            ScalarType::Utf8 => Value::Utf8(array.as_string::<i32>().value(index).to_owned()),
            ScalarType::Keyword => Value::Keyword(Keyword::from_name(array.as_string::<i32>().value(index))),
            ScalarType::Oid => Value::Oid(array.as_primitive::<arrow_array::types::Int32Type>().value(index)),
            ScalarType::RegProc => Value::RegProc(array.as_primitive::<arrow_array::types::Int32Type>().value(index)),
            _ => Self::bytes_value(scalar, array, index),
        }
    }

    #[allow(clippy::expect_used, reason = "`supported_type` made the scalar type from the type of the array.")]
    fn bytes_value(scalar: &ScalarType, array: &dyn Array, index: usize) -> Value {
        match scalar {
            ScalarType::Binary => Value::Binary(array.as_binary::<i32>().value(index).to_vec()),
            ScalarType::FixedSizeBinary(_) => Value::FixedSizeBinary(array.as_fixed_size_binary().value(index).to_vec()),
            ScalarType::Uuid => Value::Uuid(array.as_fixed_size_binary().value(index).try_into().expect("uuid width")),
            _ => Self::temporal_value(scalar, array, index),
        }
    }

    #[allow(clippy::expect_used, clippy::unreachable, reason = "`supported_type` made the scalar type from the type of the array, and `new` judged its local times.")]
    fn temporal_value(scalar: &ScalarType, array: &dyn Array, index: usize) -> Value {
        let ticks = Self::temporal_raw(array, index).expect("validated temporal storage");
        match scalar {
            ScalarType::DateDay => Value::DateDay(day_number(ticks).expect("a date of 32 bits")),
            ScalarType::DateMilli => Value::DateMilli(ticks),
            ScalarType::Time { unit, bit_width } => Value::Time { value: ticks, unit: *unit, bit_width: *bit_width },
            ScalarType::Timestamp { unit, timezone } => {
                Value::timestamp(ticks, *unit, timezone.clone()).expect("judged local time")
            }
            ScalarType::Duration(unit) => Value::Duration { value: ticks, unit: *unit },
            _ => unreachable!("validated scalar storage"),
        }
    }

    pub fn temporal_raw(array: &dyn Array, index: usize) -> Option<i64> {
        match array.data_type() {
            DataType::Timestamp(unit, _) => Some(timestamp_ticks(array, index, unit)),
            DataType::Duration(unit) => Some(duration_ticks(array, index, unit)),
            _ => clock_ticks(array, index),
        }
    }
}

fn ticks<T: ArrowPrimitiveType>(array: &dyn Array, index: usize) -> i64
where
    i64: From<T::Native>,
{
    i64::from(array.as_primitive::<T>().value(index))
}

fn timestamp_ticks(array: &dyn Array, index: usize, unit: &Unit) -> i64 {
    match unit {
        Unit::Second => ticks::<TimestampSecondType>(array, index),
        Unit::Millisecond => ticks::<TimestampMillisecondType>(array, index),
        Unit::Microsecond => ticks::<TimestampMicrosecondType>(array, index),
        Unit::Nanosecond => ticks::<TimestampNanosecondType>(array, index),
    }
}

fn duration_ticks(array: &dyn Array, index: usize, unit: &Unit) -> i64 {
    match unit {
        Unit::Second => ticks::<DurationSecondType>(array, index),
        Unit::Millisecond => ticks::<DurationMillisecondType>(array, index),
        Unit::Microsecond => ticks::<DurationMicrosecondType>(array, index),
        Unit::Nanosecond => ticks::<DurationNanosecondType>(array, index),
    }
}

/// The ticks of a date or of a time of day.
fn clock_ticks(array: &dyn Array, index: usize) -> Option<i64> {
    match array.data_type() {
        DataType::Date32 => Some(ticks::<Date32Type>(array, index)),
        DataType::Date64 => Some(ticks::<Date64Type>(array, index)),
        DataType::Time32(unit) => time_array(false, precision(unit)).map(|stored| time_ticks(array, index, stored)),
        DataType::Time64(unit) => time_array(true, precision(unit)).map(|stored| time_ticks(array, index, stored)),
        _ => None,
    }
}

fn precision(unit: &Unit) -> Precision {
    match unit {
        Unit::Second => Precision::Second,
        Unit::Millisecond => Precision::Millisecond,
        Unit::Microsecond => Precision::Microsecond,
        Unit::Nanosecond => Precision::Nanosecond,
    }
}

fn time_ticks(array: &dyn Array, index: usize, stored: TimeArray) -> i64 {
    match stored {
        TimeArray::Seconds32 => ticks::<Time32SecondType>(array, index),
        TimeArray::Millis32 => ticks::<Time32MillisecondType>(array, index),
        TimeArray::Micros64 => ticks::<Time64MicrosecondType>(array, index),
        TimeArray::Nanos64 => ticks::<Time64NanosecondType>(array, index),
    }
}

/// Refuses a local time outside the calendar in an array of a list. Only a count of seconds can leave the calendar.
fn judge_local_times(array: &dyn Array) -> Result<()> {
    match judged_rows(counts_local_seconds(array.data_type()), has_local_leg(array.data_type())) {
        JudgedRows::Own => walks::each(&mut (), 0..array.len(), |_, index| judge_local_time(array, index)),
        JudgedRows::Legs => {
            let union = array.as_union();
            walks::each(&mut (), 0..union.len(), |_, index| {
                judge_local_time(union.child(union.type_id(index)).as_ref(), union.value_offset(index))
            })
        }
        JudgedRows::Nothing => Ok(()),
    }
}

fn counts_local_seconds(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(..))
        && crate::column_type::ColumnKind::of(data_type).is_some_and(crate::scalar_table::is_judged)
}

fn has_local_leg(data_type: &DataType) -> bool {
    let DataType::Union(fields, UnionMode::Dense) = data_type else { return false };
    walks::find(fields.iter(), |(tag, leg)| counts_local_seconds(leg.data_type()).then_some(tag)).is_some()
}

fn judge_local_time(array: &dyn Array, index: usize) -> Result<()> {
    if !judges_row(counts_local_seconds(array.data_type()), array.is_valid(index)) { return Ok(()); }
    let ticks = array.as_primitive::<TimestampSecondType>().value(index);
    refusal(Entering::LocalTime { ticks, unit: TimeUnit::Second }).map_or(Ok(()), |refused| Err(refused.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mixed_list_judges_only_referenced_local_seconds_at_their_child_offsets() {
        use arrow_array::{TimestampSecondArray, UnionArray, UInt32Array};
        use arrow_schema::UnionFields;

        let local = DataType::Timestamp(Unit::Second, None);
        let legs = UnionFields::try_new([3, 7], [
            Field::new("unsigned", DataType::UInt32, false), Field::new("local", local.clone(), true),
        ]).unwrap();
        let list = |last: i32| {
            let children: Vec<ArrayRef> = vec![
                Arc::new(UInt32Array::from(vec![1])),
                Arc::new(TimestampSecondArray::from(vec![Some(i64::MAX), None, Some(0)])),
            ];
            let array = UnionArray::try_new(legs.clone(), vec![7, 3, 7].into(), Some(vec![1, 0, last].into()), children).unwrap();
            let field = Field::new("elements", array.data_type().clone(), true);
            ScalarList::new(Arc::new(field), Arc::new(array))
        };
        assert!(list(2).unwrap().is_some());
        assert!(list(0).is_err());
        assert!(counts_local_seconds(&local));
        assert!(!counts_local_seconds(&DataType::UInt32));
        assert!(!counts_local_seconds(&DataType::Timestamp(Unit::Second, Some("UTC".into()))));
        assert!(!counts_local_seconds(&DataType::Timestamp(Unit::Millisecond, None)));
        assert!(!has_local_leg(&DataType::Union(legs, UnionMode::Sparse)));
        assert!(judge_local_times(&TimestampSecondArray::from(vec![None, Some(i64::MIN)])).is_err());
    }

    #[test]
    fn a_list_reader_depends_on_the_extension_even_when_the_storage_is_identical() {
        let reader = |kind, name: &str| {
            let metadata = [(EXTENSION_NAME_KEY.to_owned(), name.to_owned())].into_iter().collect();
            ScalarList::supported_type(&Field::new("element", kind, false).with_metadata(metadata))
        };
        assert_eq!(reader(DataType::Int32, "rtdb.oid"), Some(ScalarType::Oid));
        assert_eq!(reader(DataType::Int32, "rtdb.regproc"), Some(ScalarType::RegProc));
        assert_eq!(reader(DataType::Int32, "rtdb.regclass"), None);
        assert_eq!(reader(DataType::Utf8, "rtdb.keyword"), Some(ScalarType::Keyword));
        assert_eq!(reader(DataType::Utf8, "rtdb.uri"), None);
        assert_eq!(reader(DataType::Utf8, "rtdb.oid"), None);
        assert_eq!(reader(DataType::Utf8, "unknown"), None);
        assert_eq!(ScalarList::supported_type(&Field::new("element", DataType::Int32, false)), None);
        assert_eq!(ScalarList::supported_type(&Field::new("element", DataType::Utf8, false)), Some(ScalarType::Utf8));
    }

    #[test]
    fn a_time_of_day_is_read_from_the_array_of_its_width_and_unit() {
        use arrow_array::{Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray};

        let read = |array: &dyn Array| ScalarList::temporal_raw(array, 1);
        assert_eq!(read(&Time32SecondArray::from(vec![1, 2])), Some(2));
        assert_eq!(read(&Time32MillisecondArray::from(vec![1, 3])), Some(3));
        assert_eq!(read(&Time64MicrosecondArray::from(vec![1, 4])), Some(4));
        assert_eq!(read(&Time64NanosecondArray::from(vec![1, 5])), Some(5));
        assert!(time_array(false, Precision::Nanosecond).is_none());
        assert!(time_array(true, Precision::Second).is_none());
    }

    #[test]
    fn a_numeric_child_does_not_make_its_container_a_scalar_leaf() {
        let child = Arc::new(Field::new("values", DataType::Int32, false));
        let ends = Arc::new(Field::new("run_ends", DataType::Int16, false));
        let field = Field::new("runs", DataType::RunEndEncoded(ends, child.clone()), false);
        assert!(ScalarList::leaf_type(&child).is_some());
        assert!(numeric_list::numeric_input(&field));
        assert_eq!(ScalarList::leaf_type(&field), None);
    }
}
