pub use crate::cell::{ListValue, TimeBins};
use crate::cell::Storage;
use std::{borrow::Cow, fmt, ops::Range};
#[cfg(feature = "arrow")]
use std::sync::Arc;

#[cfg(feature = "arrow")]
use arrow_array::{Array, ArrayRef, Float32Array, Float64Array, UnionArray};
#[cfg(feature = "arrow")]
use arrow_schema::{DataType, Field, UnionMode};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use {rtdb_value::error::{Anomaly, Result}, crate::{list_value_step, logical::{LogicalType, ScalarType, TimeUnit}, time_bins::{bins_over, covered}, cell::Value}};
#[cfg(feature = "arrow")]
use crate::{scalar_list::ScalarList, numeric_list::{self, NumericCell, NumericList, NumericListBuilder}};

#[derive(Clone, Copy)]
pub enum ListView<'a> {
    Values(&'a [Value]),
    #[cfg(feature = "arrow")]
    F32(&'a Float32Array),
    #[cfg(feature = "arrow")]
    F64(&'a Float64Array),
    #[cfg(feature = "arrow")]
    Union(&'a UnionArray),
    #[cfg(feature = "arrow")]
    Numeric(&'a NumericList),
    #[cfg(feature = "arrow")]
    Scalars(&'a ScalarList),
    TimeBins(&'a TimeBins),
}

const NANOS: i128 = 1_000;

impl TimeBins {
    /// The bounds count nanoseconds and lie in the range of 64-bit microseconds. The width and the origin count microseconds.
    fn new(lower: i128, upper: i128, width: i64, origin: i64) -> Result<Self> {
        let overflow = || Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "Time bins exceed the timestamp or list bounds");
        let wide = i128::from(width);
        let (first, length) = bins_over(lower, upper, wide * NANOS, i128::from(origin) * NANOS);
        let first = first / NANOS;
        i64::try_from(first + length * wide).map_err(|_| overflow())?;
        let first = i64::try_from(first).map_err(|_| overflow())?;
        let length = i32::try_from(length).map_err(|_| overflow())? as u32;
        let split = |bound: i128| Ok::<_, Anomaly>((
            i64::try_from(bound.div_euclid(NANOS)).map_err(|_| overflow())?, bound.rem_euclid(NANOS) as u16,
        ));
        let ((lower, past_lower), (upper, past_upper)) = (split(lower)?, split(upper)?);
        Ok(Self { lower, upper, first, width, length, past_lower, past_upper })
    }

    fn boundary(self, index: usize) -> i64 {
        (i128::from(self.first) + i128::from(self.width) * index as i128) as i64
    }

    fn value(self, index: usize) -> Value {
        let from = self.boundary(index);
        let to = self.boundary(index + 1);
        let nanos = |micros: i64, past: u16| i128::from(micros) * NANOS + i128::from(past);
        let (lower, upper) = (nanos(self.lower, self.past_lower), nanos(self.upper, self.past_upper));
        let (start, end) = covered(nanos(from, 0), nanos(to, 0), lower, upper);
        // Whole microseconds are divided as such, which keeps every digit of the weight that they have had.
        let unit = list_value_step::time_bins_unit(self.past_lower, self.past_upper);
        let (overlap, duration) = ((end - start) / unit, (upper - lower) / unit);
        let time = |value| Value::instant(value, TimeUnit::Microsecond, "UTC");
        Value::Struct(crate::ordered::StructFields::from([
            ("_from".into(), time(from)),
            ("_to".into(), time(to)),
            ("_weight".into(), Value::F64(overlap as f64 / duration as f64)),
        ]))
    }

    pub fn element_type() -> LogicalType {
        let time = LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
        });
        LogicalType::Struct(crate::ordered::StructFields::from([
            ("_from".into(), time.clone()),
            ("_to".into(), time),
            ("_weight".into(), LogicalType::Scalar(ScalarType::F64)),
        ]))
    }
}

#[derive(Clone, Copy, Debug)]
pub enum FloatComponent {
    Null,
    F32(f32),
    F64(f64),
}

#[cfg(feature = "arrow")]
impl FloatComponent {
    fn read(array: &dyn Array, index: usize) -> Option<Self> {
        if array.is_null(index) || array.data_type() == &DataType::Null {
            return Some(Self::Null);
        }
        if let Some(values) = array.as_any().downcast_ref::<Float32Array>() {
            return Some(Self::F32(values.value(index)));
        }
        array.as_any().downcast_ref::<Float64Array>().map(|values| Self::F64(values.value(index)))
    }
}

impl Serialize for FloatComponent {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        // The indices are the discriminants used by Value's derived Serialize implementation.
        match self {
            Self::Null => serializer.serialize_unit_variant("Value", 1, "Null"),
            Self::F32(value) => serializer.serialize_newtype_variant("Value", 12, "F32", &value.to_bits()),
            Self::F64(value) => serializer.serialize_newtype_variant("Value", 13, "F64", &value.to_bits()),
        }
    }
}

pub struct FloatListSlice<'a> {
    view: ListView<'a>,
    range: Range<usize>,
}

impl Serialize for FloatListSlice<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut sequence = serializer.serialize_seq(Some(self.range.len()))?;
        for index in self.range.clone() {
            let component = self.view.typed_float(index)
                .ok_or_else(|| <S::Error as serde::ser::Error>::custom("A float list holds a value that is no float"))?;
            sequence.serialize_element(&component)?;
        }
        sequence.end()
    }
}

impl<'a> ListView<'a> {
    pub fn len(self) -> usize {
        match self {
            Self::Values(values) => values.len(),
            #[cfg(feature = "arrow")]
            Self::F32(values) => values.len(),
            #[cfg(feature = "arrow")]
            Self::F64(values) => values.len(),
            #[cfg(feature = "arrow")]
            Self::Union(values) => values.len(),
            #[cfg(feature = "arrow")]
            Self::Numeric(values) => values.array().len(),
            #[cfg(feature = "arrow")]
            Self::Scalars(values) => values.array().len(),
            Self::TimeBins(bins) => bins.length as usize,
        }
    }

    pub fn is_empty(self) -> bool { self.len() == 0 }

    pub fn is_float(self) -> bool {
        match self {
            #[cfg(feature = "arrow")]
            Self::F32(_) | Self::F64(_) | Self::Union(_) => true,
            _ => false,
        }
    }

    pub fn float_slice(self, range: Range<usize>) -> Option<FloatListSlice<'a>> {
        list_value_step::float_slice_valid(self.is_float(), range.start, range.end, self.len())
            .then_some(FloatListSlice { view: self, range })
    }

    #[cfg(feature = "arrow")]
    fn typed_float_in_numeric(values: &NumericList, index: usize) -> Option<FloatComponent> {
        let array = values.array();
        if let Some(union) = array.as_any().downcast_ref::<UnionArray>() {
            FloatComponent::read(union.child(union.type_id(index)).as_ref(), union.value_offset(index))
        } else {
            FloatComponent::read(array.as_ref(), index)
        }
    }

    fn typed_float_in_values(values: &[Value], index: usize) -> Option<FloatComponent> {
        match values.get(index)? {
            Value::Null => Some(FloatComponent::Null),
            Value::F32(value) => Some(FloatComponent::F32(*value)),
            Value::F64(value) => Some(FloatComponent::F64(*value)),
            _ => None,
        }
    }

    pub fn typed_float(self, index: usize) -> Option<FloatComponent> {
        if !list_value_step::index_in_bounds(index, self.len()) { return None; }
        match self {
            #[cfg(feature = "arrow")]
            Self::F32(values) => FloatComponent::read(values, index),
            #[cfg(feature = "arrow")]
            Self::F64(values) => FloatComponent::read(values, index),
            #[cfg(feature = "arrow")]
            Self::Union(values) => FloatComponent::read(values.child(values.type_id(index)).as_ref(), values.value_offset(index)),
            #[cfg(feature = "arrow")]
            Self::Numeric(values) => Self::typed_float_in_numeric(values, index),
            #[cfg(feature = "arrow")]
            Self::Scalars(_) => None,
            Self::TimeBins(_) => None,
            Self::Values(values) => Self::typed_float_in_values(values, index),
        }
    }
}

impl<'a> ListView<'a> {
    pub fn get(self, index: usize) -> Option<Cow<'a, Value>> {
        if !list_value_step::index_in_bounds(index, self.len()) { return None; }
        Some(match self {
            Self::Values(values) => Cow::Borrowed(values.get(index)?),
            #[cfg(feature = "arrow")]
            Self::Numeric(values) => Cow::Owned(values.value(index)),
            #[cfg(feature = "arrow")]
            Self::Scalars(values) => Cow::Owned(values.value(index)),
            Self::TimeBins(bins) => Cow::Owned(bins.value(index)),
            #[cfg(feature = "arrow")]
            Self::F32(_) | Self::F64(_) | Self::Union(_) => Cow::Owned(self.numeric_component(index).into_value()),
        })
    }

    pub fn utf8(self, index: usize) -> Option<&'a str> {
        match self {
            Self::Values(values) => match values.get(index)? { Value::Utf8(text) => Some(text), _ => None },
            #[cfg(feature = "arrow")]
            Self::Scalars(values) if list_value_step::index_in_bounds(index, self.len()) => values.utf8(index),
            _ => None,
        }
    }

    pub fn binary(self, index: usize) -> Option<&'a [u8]> {
        match self {
            Self::Values(values) => match values.get(index)? { Value::Binary(bytes) => Some(bytes), _ => None },
            #[cfg(feature = "arrow")]
            Self::Scalars(values) if list_value_step::index_in_bounds(index, self.len()) => values.binary(index),
            _ => None,
        }
    }

    #[cfg(feature = "arrow")]
    pub fn is_packed_numeric(self) -> bool { !matches!(self, Self::Values(_) | Self::Scalars(_) | Self::TimeBins(_)) }

    #[cfg(feature = "arrow")]
    fn union_numeric_component(values: &UnionArray, index: usize) -> NumericCell {
        let child = values.child(values.type_id(index));
        let offset = values.value_offset(index);
        if child.is_null(offset) { return NumericCell::Null; }
        if let Some(values) = child.as_any().downcast_ref::<Float32Array>() { return NumericCell::F32(values.value(offset)); }
        if let Some(values) = child.as_any().downcast_ref::<Float64Array>() { return NumericCell::F64(values.value(offset)); }
        NumericCell::Null
    }

    #[cfg(feature = "arrow")]
    #[allow(clippy::expect_used, clippy::indexing_slicing, clippy::panic, reason = "Only a list that `is_packed_numeric`, and an index below its length, are asked for.")]
    pub fn numeric_component(self, index: usize) -> NumericCell {
        match self {
            Self::F32(values) => if values.is_null(index) { NumericCell::Null } else { NumericCell::F32(values.value(index)) },
            Self::F64(values) => if values.is_null(index) { NumericCell::Null } else { NumericCell::F64(values.value(index)) },
            Self::Union(values) => Self::union_numeric_component(values, index),
            Self::Numeric(values) => values.numeric_component(index),
            Self::Values(values) => NumericCell::from_value(&values[index]).expect("numeric component"),
            Self::Scalars(_) | Self::TimeBins(_) => panic!("expected a numeric list"),
        }
    }

    #[cfg(feature = "arrow")]
    pub fn float_component(self, index: usize) -> Option<f64> {
        list_value_step::read_float(self.is_float(), || self.numeric_component(index).as_f64())
    }

    /// Reads a finite component using SQL's cosine operand rules.
    pub fn cosine_component(self, index: usize) -> Option<f64> {
        let value = match self {
            Self::Values(values) => crate::numeric::number(values.get(index)?),
            #[cfg(feature = "arrow")]
            Self::Numeric(values) if index < self.len() => values.numeric_component(index).as_f64(),
            #[cfg(feature = "arrow")]
            _ => self.float_component(index),
            #[cfg(not(feature = "arrow"))]
            _ => None,
        };
        value.filter(|value| value.is_finite())
    }

    #[allow(clippy::expect_used, reason = "`get` answers every index below the length.")]
    pub fn iter(self) -> impl ExactSizeIterator<Item = Cow<'a, Value>> + Clone + 'a {
        (0..self.len()).map(move |index| self.get(index).expect("index in list"))
    }
}

impl ListValue {
    /// Retains only the interval geometry until a caller asks for a bin. The bounds count nanoseconds, the width and the
    /// origin microseconds. A bound past the range of 64-bit microseconds is refused.
    pub fn time_bins(lower: i128, upper: i128, width: i64, origin: i64) -> Result<Self> {
        if !list_value_step::time_bins_width_valid(width) {
            return Err(Anomaly::from_code(rtdb_value::errors::INVALID_TEMPORAL_RANGE, "Time bin width must be positive"));
        }
        for bound in [lower, upper] {
            i64::try_from(bound.div_euclid(NANOS)).map_err(|_| Anomaly::from_code(rtdb_value::errors::OVERFLOW_ERROR, "Time bins exceed the timestamp or list bounds"))?;
        }
        if !list_value_step::time_bins_range_nonempty(lower, upper) {
            return Ok(Self(Storage::Values(Vec::new())));
        }
        Ok(Self(Storage::TimeBins(TimeBins::new(lower, upper, width, origin)?)))
    }
}

#[cfg(feature = "arrow")]
impl ListValue {
    fn entity_id_field_valid(field: &Field) -> bool {
        match field.data_type() {
            DataType::Union(fields, UnionMode::Dense) => {
                field.metadata().is_empty() && fields.iter().all(|(_, field)| entity_id_scalar(field).is_some())
            }
            _ => entity_id_scalar(field).is_some(),
        }
    }

    /// Retains a non-null canonical ID column, including the original signed integer widths.
    pub fn from_entity_id_arrow(field: Arc<Field>, values: ArrayRef) -> Option<Self> {
        let valid = Self::entity_id_field_valid(&field);
        if !list_value_step::entity_id_arrow_admissible(valid, field.data_type() == values.data_type(), values.logical_null_count()) {
            return None;
        }
        if Self::supports_numeric_arrow(&field) {
            Self::from_numeric_arrow(field, values)
        } else {
            match Self::from_scalar_arrow(field, values) {
                Ok(list) => list,
                Err(_) => None,
            }
        }
    }

    /// Builds a list from fallible cells, keeping a packable numeric input in typed storage.
    pub fn try_from_cells(cells: impl Iterator<Item = Result<Value>>) -> Result<Self> {
        let mut builder = ListBuilder::with_capacity(cells.size_hint().0);
        for cell in cells { builder.push(cell?); }
        Ok(builder.finish())
    }

    /// Builds a non-null list of binary byte slices. A list that [`list_value_step::packs_binary_slices`] admits goes
    /// directly into packed Arrow storage, without a `Vec<u8>` and a boxed `Value` for each element.
    pub fn from_binary_slices<'a>(items: impl ExactSizeIterator<Item = &'a [u8]> + Clone) -> Self {
        static BINARY_ITEM: std::sync::OnceLock<Arc<Field>> = std::sync::OnceLock::new();
        let count = items.len();
        if !list_value_step::packs_binary_slices(count) {
            return Self(Storage::Values(items.map(|item| Value::Binary(item.to_vec())).collect()));
        }
        let total_bytes: usize = items.clone().map(<[u8]>::len).sum();
        let mut builder = arrow_array::builder::BinaryBuilder::with_capacity(count, total_bytes);
        for item in items {
            builder.append_value(item);
        }
        let field = Arc::clone(BINARY_ITEM.get_or_init(|| Arc::new(Field::new("item", DataType::Binary, false))));
        Self(Storage::Scalars(ScalarList { field, array: Arc::new(builder.finish()), scalar: Some(ScalarType::Binary) }))
    }

    pub fn from_f32(values: Float32Array) -> Self { Self(Storage::F32(Arc::new(values))) }
    pub fn from_f64(values: Float64Array) -> Self { Self(Storage::F64(Arc::new(values))) }

    pub fn supports_float_union(data_type: &DataType) -> bool {
        use list_value_step::FloatLeg;
        let DataType::Union(fields, mode) = data_type else { return false; };
        list_value_step::admits_float_union(*mode == UnionMode::Dense, || {
            fields.iter().try_fold(false, |seen, (_, field)| {
                let leg = match field.data_type() {
                    DataType::Float32 | DataType::Float64 => FloatLeg::Float,
                    DataType::Null => FloatLeg::Null,
                    _ => FloatLeg::Other,
                };
                list_value_step::float_union_leg(seen, field.metadata().is_empty(), leg)
            })
        })
    }

    pub fn supports_numeric_arrow(field: &Field) -> bool { numeric_list::supported(field) }

    pub fn observed_numeric_type(field: &Field, array: &dyn Array, range: std::ops::Range<usize>) -> Option<LogicalType> {
        list_value_step::observed_numeric_range_valid(
            range.start, range.end, array.len(), field.data_type() == array.data_type(), Self::supports_numeric_arrow(field),
        ).then(|| numeric_list::observed_type_in(field, array, range))
    }

    pub fn from_numeric_arrow(field: Arc<Field>, values: ArrayRef) -> Option<Self> {
        if field.data_type() != values.data_type() { return None; }
        if field.metadata().is_empty() {
            if let Some(array) = values.as_any().downcast_ref::<Float32Array>() {
                return Some(Self::from_f32(array.clone()));
            }
            if let Some(array) = values.as_any().downcast_ref::<Float64Array>() {
                return Some(Self::from_f64(array.clone()));
            }
            if let Some(array) = values.as_any().downcast_ref::<UnionArray>()
                && let Some(list) = Self::from_float_union(array.clone())
            {
                return Some(list);
            }
        }
        NumericList::new(field, values).map(|values| Self(Storage::Numeric(values)))
    }

    /// The list, or nothing where another storage has to hold it. A local time outside the calendar is refused.
    pub fn from_scalar_arrow(field: Arc<Field>, values: ArrayRef) -> Result<Option<Self>> {
        Ok(ScalarList::new(field, values)?.map(|values| Self(Storage::Scalars(values))))
    }

    pub fn from_float_union(values: UnionArray) -> Option<Self> {
        Self::supports_float_union(values.data_type()).then(|| Self(Storage::Union(Arc::new(values))))
    }
}

impl ListValue {
    pub fn view(&self) -> ListView<'_> {
        match &self.0 {
            Storage::Values(values) => ListView::Values(values),
            #[cfg(feature = "arrow")]
            Storage::F32(values) => ListView::F32(values),
            #[cfg(feature = "arrow")]
            Storage::F64(values) => ListView::F64(values),
            #[cfg(feature = "arrow")]
            Storage::Union(values) => ListView::Union(values),
            #[cfg(feature = "arrow")]
            Storage::Numeric(values) => ListView::Numeric(values),
            #[cfg(feature = "arrow")]
            Storage::Scalars(values) => ListView::Scalars(values),
            Storage::TimeBins(bins) => ListView::TimeBins(bins),
        }
    }

    pub fn get(&self, index: usize) -> Option<Cow<'_, Value>> { self.view().get(index) }
}

#[cfg(feature = "arrow")]
impl ListValue {
    fn slice_scalar_list(values: &ScalarList, offset: usize, length: usize) -> Option<Self> {
        let slice = values.slice(offset, length);
        let is_union = matches!(slice.array().data_type(), DataType::Union(..));
        if list_value_step::scalar_slice_all_null(is_union, slice.array().null_count(), length) {
            Self::from_numeric_arrow(Arc::new(Field::new("null", DataType::Null, true)), Arc::new(arrow_array::NullArray::new(length)))
        } else {
            Some(Self(Storage::Scalars(slice)))
        }
    }

    pub fn slice_packed(&self, offset: usize, length: usize) -> Option<Self> {
        match &self.0 {
            Storage::F32(values) => Some(Self::from_f32(values.slice(offset, length))),
            Storage::F64(values) => Some(Self::from_f64(values.slice(offset, length))),
            Storage::Union(values) => Self::from_float_union(values.slice(offset, length)),
            Storage::Numeric(values) => Some(Self(Storage::Numeric(values.slice(offset, length)))),
            Storage::Scalars(values) => Self::slice_scalar_list(values, offset, length),
            Storage::Values(_) | Storage::TimeBins(_) => None,
        }
    }

    pub fn array(&self) -> Option<&dyn Array> {
        match &self.0 {
            Storage::Values(_) | Storage::TimeBins(_) => None,
            Storage::F32(values) => Some(values.as_ref()),
            Storage::F64(values) => Some(values.as_ref()),
            Storage::Union(values) => Some(values.as_ref()),
            Storage::Numeric(values) => Some(values.array().as_ref()),
            Storage::Scalars(values) => Some(values.array().as_ref()),
        }
    }
}

impl ListValue {
    pub fn len(&self) -> usize { self.view().len() }
    pub fn is_empty(&self) -> bool { self.view().is_empty() }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = Cow<'_, Value>> + Clone { self.view().iter() }

    #[cfg(feature = "arrow")]
    pub fn packed_column(&self) -> Option<(Arc<Field>, ArrayRef)> {
        let array: ArrayRef = match &self.0 {
            Storage::Values(_) | Storage::TimeBins(_) => return None,
            Storage::F32(array) => array.clone(),
            Storage::F64(array) => array.clone(),
            Storage::Union(array) => array.clone(),
            Storage::Numeric(values) => return Some((Arc::clone(values.field()), Arc::clone(values.array()))),
            Storage::Scalars(values) => return Some((Arc::clone(values.field()), Arc::clone(values.array()))),
        };
        Some((Arc::new(Field::new("value", array.data_type().clone(), array.is_nullable())), array))
    }

    #[cfg(feature = "arrow")]
    pub fn admit_signed(&mut self) {
        match &mut self.0 {
            Storage::Numeric(values) => values.admit_signed(),
            Storage::Scalars(values) => values.admit_signed(),
            _ => (),
        }
    }

    pub fn values_mut(&mut self) -> Option<&mut Vec<Value>> {
        match &mut self.0 { Storage::Values(values) => Some(values), _ => None }
    }

    pub fn into_values(self) -> Vec<Value> {
        if let Storage::Values(values) = self.0 { return values; }
        #[cfg(feature = "arrow")]
        if let Storage::F32(values) = self.0 {
            return values.iter().map(|value| value.map_or(Value::Null, Value::F32)).collect();
        }
        #[cfg(feature = "arrow")]
        if let Storage::F64(values) = self.0 {
            return values.iter().map(|value| value.map_or(Value::Null, Value::F64)).collect();
        }
        self.iter().map(Cow::into_owned).collect()
    }

    pub fn retained_payload_bytes(&self) -> Result<usize> {
        let overflow = || Anomaly::from_code(rtdb_value::errors::VALUE_SIZE_OVERFLOW, "Retained value memory exceeds usize");
        match &self.0 {
            Storage::Values(values) => {
                let inline = list_value_step::retained_inline_bytes(values.capacity(), std::mem::size_of::<Value>()).ok_or_else(overflow)?;
                values.iter().try_fold(inline, |bytes, value| list_value_step::retained_bytes_add(bytes, value.heap_bytes()?).ok_or_else(overflow))
            }
            #[cfg(feature = "arrow")]
            Storage::F32(values) => Ok(values.get_array_memory_size()),
            #[cfg(feature = "arrow")]
            Storage::F64(values) => Ok(values.get_array_memory_size()),
            #[cfg(feature = "arrow")]
            Storage::Union(values) => Ok(values.get_array_memory_size()),
            #[cfg(feature = "arrow")]
            Storage::Numeric(values) => list_value_step::retained_bytes_add(values.array().get_array_memory_size(), values.field().size()).ok_or_else(overflow),
            #[cfg(feature = "arrow")]
            Storage::Scalars(values) => list_value_step::retained_bytes_add(values.array().get_array_memory_size(), values.field().size()).ok_or_else(overflow),
            Storage::TimeBins(_) => Ok(0),
        }
    }

    #[cfg(feature = "arrow")]
    fn packed_scalar_element_type(scalar: ScalarType, length: usize, nulls: usize) -> LogicalType {
        match list_value_step::packed_element_kind(length, nulls) {
            list_value_step::PackedElementKind::Empty => LogicalType::Nothing,
            list_value_step::PackedElementKind::AllNull => LogicalType::Null,
            list_value_step::PackedElementKind::MaybeScalar => LogicalType::Scalar(scalar).maybe(),
            list_value_step::PackedElementKind::Scalar => LogicalType::Scalar(scalar),
        }
    }

    pub fn element_type(&self) -> LogicalType {
        match &self.0 {
            Storage::Values(values) => {
                let types = values.iter().map(Value::logical_type).collect::<Vec<_>>();
                LogicalType::join_all(&types)
            }
            #[cfg(feature = "arrow")]
            Storage::Numeric(values) => values.observed_type(),
            #[cfg(feature = "arrow")]
            Storage::Scalars(values) => values.observed_type(),
            Storage::TimeBins(_) => TimeBins::element_type(),
            #[cfg(feature = "arrow")]
            Storage::F32(values) => Self::packed_scalar_element_type(ScalarType::F32, values.len(), values.null_count()),
            #[cfg(feature = "arrow")]
            Storage::F64(values) => Self::packed_scalar_element_type(ScalarType::F64, values.len(), values.null_count()),
            #[cfg(feature = "arrow")]
            Storage::Union(values) => {
                let field = Field::new("", values.data_type().clone(), false);
                numeric_list::observed_numeric_type(&field, values.as_ref())
            },
        }
    }
}

#[cfg(feature = "arrow")]
fn entity_id_plain_scalar(data_type: &DataType) -> Option<ScalarType> {
    match data_type {
        DataType::Utf8 => Some(ScalarType::Utf8),
        DataType::Int8 => Some(ScalarType::I8),
        DataType::Int16 => Some(ScalarType::I16),
        DataType::Int32 => Some(ScalarType::I32),
        DataType::Int64 => Some(ScalarType::I64),
        _ => None,
    }
}

#[cfg(feature = "arrow")]
fn entity_id_scalar(field: &Field) -> Option<ScalarType> {
    let extension = match field.metadata().get(crate::extension::EXTENSION_NAME_KEY) {
        None => return field.metadata().is_empty().then(|| entity_id_plain_scalar(field.data_type())).flatten(),
        Some(name) => crate::extension::ExtensionType::from_name(name)?,
    };
    match (field.data_type(), extension) {
        (DataType::Utf8, crate::extension::ExtensionType::Keyword) => Some(ScalarType::Keyword),
        (DataType::FixedSizeBinary(16), crate::extension::ExtensionType::Uuid) => Some(ScalarType::Uuid),
        _ => None,
    }
}

#[cfg(feature = "arrow")]
fn is_packable_numeric_value(value: &Value) -> bool {
    matches!(value, Value::Null | Value::F16(_) | Value::F32(_) | Value::F64(_)
        | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_)
        | Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_) | Value::Decimal(_))
}

#[cfg(feature = "arrow")]
fn pack_numeric_values(values: Vec<Value>) -> ListValue {
    if let Some(packed) = numeric_list::pack(&values)
        && let Some(list) = ListValue::from_numeric_arrow(Arc::clone(packed.field()), Arc::clone(packed.array()))
    {
        list
    } else {
        ListValue(Storage::Values(values))
    }
}

#[cfg(feature = "arrow")]
fn pack_f32_values(values: &[Value]) -> ListValue {
    ListValue::from_f32(values.iter().map(|v| match v { Value::F32(x) => Some(*x), _ => None }).collect())
}

#[cfg(feature = "arrow")]
fn pack_f64_values(values: &[Value]) -> ListValue {
    ListValue::from_f64(values.iter().map(|v| match v { Value::F64(x) => Some(*x), _ => None }).collect())
}

#[cfg(feature = "arrow")]
fn all_f32_or_null(values: &[Value]) -> bool {
    values.iter().all(|v| matches!(v, Value::F32(_) | Value::Null))
}

#[cfg(feature = "arrow")]
fn all_f64_or_null(values: &[Value]) -> bool {
    values.iter().all(|v| matches!(v, Value::F64(_) | Value::Null))
}

#[cfg(feature = "arrow")]
fn classify_pack_kind(values: &[Value]) -> list_value_step::ListPackKind {
    let first = values.iter().find(|value| !matches!(value, Value::Null));
    let is_f32 = matches!(first, Some(Value::F32(_)));
    let is_f64 = matches!(first, Some(Value::F64(_)));
    list_value_step::list_pack_kind(
        is_f32,
        all_f32_or_null(values),
        is_f64,
        all_f64_or_null(values),
        values.iter().all(is_packable_numeric_value),
    )
}

impl From<Vec<Value>> for ListValue {
    fn from(values: Vec<Value>) -> Self {
        #[cfg(not(feature = "arrow"))]
        { Self(Storage::Values(values)) }
        #[cfg(feature = "arrow")]
        match classify_pack_kind(&values) {
            list_value_step::ListPackKind::AllF32 => pack_f32_values(&values),
            list_value_step::ListPackKind::AllF64 => pack_f64_values(&values),
            list_value_step::ListPackKind::PackedNumeric => pack_numeric_values(values),
            list_value_step::ListPackKind::GenericValues => Self(Storage::Values(values)),
        }
    }
}

#[cfg(feature = "arrow")]
pub struct ListBuilder(BuildingList);

#[cfg(feature = "arrow")]
enum BuildingList {
    Empty(usize),
    Numeric(NumericListBuilder),
    Values(Vec<Value>),
    Mixed { prefix: ListValue, tail: Vec<Value> },
}

#[cfg(feature = "arrow")]
impl ListBuilder {
    pub fn with_capacity(size: usize) -> Self {
        Self(BuildingList::Empty(size))
    }

    pub fn push(&mut self, value: Value) {
        if matches!(&self.0, BuildingList::Empty(_) | BuildingList::Numeric(_))
            && list_value_step::numeric_push_step(NumericCell::from_value(&value), |cell| self.try_push_numeric(cell))
        {
            return;
        }
        match &mut self.0 {
            BuildingList::Empty(cap) => {
                let cap = *cap;
                let mut values = Vec::with_capacity(cap.max(1));
                values.push(value);
                self.0 = BuildingList::Values(values);
            }
            BuildingList::Values(values) | BuildingList::Mixed { tail: values, .. } => values.push(value),
            BuildingList::Numeric(builder) => {
                let builder = std::mem::replace(builder, NumericListBuilder::new(0));
                self.0 = BuildingList::Mixed { prefix: finish_numeric(builder), tail: vec![value] };
            }
        }
    }

    pub fn try_push_numeric(&mut self, value: NumericCell) -> bool {
        match &mut self.0 {
            BuildingList::Empty(cap) => {
                let mut builder = NumericListBuilder::new(*cap);
                if builder.push(value).is_some() {
                    self.0 = BuildingList::Numeric(builder);
                    true
                } else {
                    false
                }
            }
            BuildingList::Numeric(builder) => builder.push(value).is_some(),
            BuildingList::Values(_) | BuildingList::Mixed { .. } => false,
        }
    }

    pub fn push_numeric(&mut self, value: NumericCell) {
        if !self.try_push_numeric(value) { self.push(value.into_value()); }
    }

    pub fn push_f32(&mut self, value: f32) {
        self.push_numeric(NumericCell::F32(value));
    }

    pub fn push_f64(&mut self, value: f64) {
        self.push_numeric(NumericCell::F64(value));
    }

    pub fn finish(self) -> ListValue {
        match self.0 {
            BuildingList::Empty(_) => ListValue(Storage::Values(Vec::new())),
            BuildingList::Values(values) => ListValue(Storage::Values(values)),
            BuildingList::Numeric(builder) => finish_numeric(builder),
            BuildingList::Mixed { prefix, mut tail } => {
                let prefix_len = prefix.len();
                tail.reserve_exact(prefix_len);
                tail.extend(prefix.iter().map(Cow::into_owned));
                tail.rotate_right(prefix_len);
                ListValue(Storage::Values(tail))
            }
        }
    }
}

#[cfg(feature = "arrow")]
#[allow(clippy::expect_used, reason = "The builder made every field with its array, and losing the cells it took would be a wrong answer.")]
fn finish_numeric(builder: NumericListBuilder) -> ListValue {
    let array = builder.finish().expect("validated numeric components");
    ListValue::from_numeric_arrow(Arc::clone(array.field()), Arc::clone(array.array()))
        .expect("constructed numeric buffer")
}

impl fmt::Debug for ListValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_list().entries(self.iter()).finish()
    }
}

impl PartialEq for ListValue {
    fn eq(&self, other: &Self) -> bool {
        if !list_value_step::list_lengths_equal(self.len(), other.len()) { return false; }
        let (left, right) = (self.view(), other.view());
        #[cfg(feature = "arrow")]
        if list_value_step::both_packed_numeric(left.is_packed_numeric(), right.is_packed_numeric()) {
            return (0..left.len()).all(|index| left.numeric_component(index) == right.numeric_component(index));
        }
        left.iter().zip(right.iter()).all(|(left, right)| left == right)
    }
}

impl Serialize for ListValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let view = self.view();
        if let Some(floats) = view.float_slice(0..view.len()) {
            return floats.serialize(serializer);
        }
        let mut sequence = serializer.serialize_seq(Some(view.len()))?;
        for index in 0..view.len() {
            if let Some(component) = view.typed_float(index) {
                sequence.serialize_element(&component)?;
            } else {
                let value = view.get(index).ok_or_else(|| <S::Error as serde::ser::Error>::custom("A list is shorter than its length"))?;
                sequence.serialize_element(&value)?;
            }
        }
        sequence.end()
    }
}

impl<'de> Deserialize<'de> for ListValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        Vec::<Value>::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(feature = "arrow")]
#[test]
fn packed_list_serialization_retains_the_value_tags_and_float_bits() {
    let raw = vec![Value::F32(-0.0), Value::Null, Value::F64(f64::from_bits(0xfff8_0000_0000_4321))];
    let packed = ListValue::from(raw.clone());
    let view = packed.view();
    assert!(matches!(view, ListView::Union(_)));
    let expected = serde_json::to_vec(&raw).unwrap();
    assert_eq!(serde_json::to_vec(&packed).unwrap(), expected);
    assert_eq!(serde_json::to_vec(&view.float_slice(1..3).unwrap()).unwrap(), serde_json::to_vec(&raw[1..]).unwrap());
}

#[cfg(feature = "arrow")]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_strings_read_back_in_order_on_both_sides_of_the_packing_bound() {
        let items: [&[u8]; 4] = [b"a", b"", b"ccc", b"dd"];
        for count in 0..=items.len() {
            let list = ListValue::from_binary_slices(items.iter().copied().take(count));
            assert_eq!(matches!(list.0, Storage::Scalars(_)), count > 2);
            let expected: Vec<_> = items.iter().take(count).map(|item| Value::Binary(item.to_vec())).collect();
            assert_eq!(list.into_values(), expected);
        }
    }

    #[test]
    fn only_plain_dense_unions_with_a_float_use_float_storage() {
        let accepts = |mode, left, right| {
            let fields = arrow_schema::UnionFields::try_new([3, 7], [left, right]).unwrap();
            ListValue::supports_float_union(&DataType::Union(fields, mode))
        };
        let null = Field::new("null", DataType::Null, true);
        let single = Field::new("single", DataType::Float32, false);
        let double = Field::new("double", DataType::Float64, true);
        let annotated = null.clone().with_metadata(std::collections::HashMap::from([("key".to_owned(), "value".to_owned())]));
        assert!(accepts(UnionMode::Dense, single.clone(), null.clone()));
        assert!(accepts(UnionMode::Dense, null.clone(), double.clone()));
        assert!(accepts(UnionMode::Dense, single.clone(), double.clone()));
        assert!(!accepts(UnionMode::Sparse, single.clone(), double.clone()));
        assert!(!accepts(UnionMode::Dense, null.clone(), null));
        assert!(!accepts(UnionMode::Dense, single, annotated));
        assert!(!accepts(UnionMode::Dense, Field::new("int", DataType::Int32, false), double));
    }

    #[test]
    fn packed_float_reads_preserve_nulls_and_materialize_the_original_widths() {
        let raw = vec![Value::F32(-0.0), Value::Null, Value::F64(2.5)];
        let packed = ListValue::from(raw.clone());
        assert_eq!(packed.view().float_component(0).map(f64::to_bits), Some((-0.0f64).to_bits()));
        assert_eq!(packed.view().float_component(1), None);
        assert_eq!(packed.view().float_component(2), Some(2.5));
        assert_eq!(packed.into_values(), raw);
        assert_eq!(ListView::Values(&raw).float_component(0), None);
        assert_eq!(ListView::Values(&[]).float_component(0), None);
    }

    #[test]
    fn a_rejected_numeric_append_leaves_the_value_for_the_unpacked_list() {
        assert!(!list_value_step::numeric_push_step(None::<u8>, |_| panic!()));
        assert!(!list_value_step::numeric_push_step(Some(5), |cell| cell != 5));
        assert!(list_value_step::numeric_push_step(Some(5), |cell| cell == 5));

        let mut builder = ListBuilder::with_capacity(0);
        builder.push(Value::Utf8("first".into()));
        builder.push(Value::I32(7));
        assert_eq!(builder.finish().into_values(), vec![Value::Utf8("first".into()), Value::I32(7)]);
    }

    #[test]
    fn wave4_mixed_builder_retains_packed_prefix_until_row_export() {
        let mut builder = ListBuilder::with_capacity(4);
        builder.push(Value::F32(-0.0));
        builder.push(Value::Null);
        builder.push(Value::Utf8("text".into()));
        builder.push(Value::F32(1.0));
        let BuildingList::Mixed { prefix, tail } = &builder.0 else { panic!("expected a split builder"); };
        assert!(matches!(prefix.view(), ListView::F32(_)));
        assert_eq!(prefix.get(1).as_deref(), Some(&Value::Null));
        assert_eq!(tail, &[Value::Utf8("text".into()), Value::F32(1.0)]);
        assert_eq!(serde_json::to_vec(&builder.finish()).unwrap(),
            serde_json::to_vec(&[Value::F32(-0.0), Value::Null, Value::Utf8("text".into()), Value::F32(1.0)]).unwrap());
    }
}
