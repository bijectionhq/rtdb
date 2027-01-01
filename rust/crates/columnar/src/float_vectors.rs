use std::{borrow::Borrow, sync::Arc};

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, FixedSizeListArray, ListArray, NullArray, UnionArray,
    builder::{Float32Builder, Float64Builder, PrimitiveBuilder}, types::{Float32Type, Float64Type},
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, UnionFields};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{list_value::{FloatComponent, ListValue, ListView}, logical::{ListKind, LogicalType, ScalarType}, value::Value}};

use crate::{charge_step, size_error, values::layout_error};
use crate::union_places::{FloatNull, float_null};
use crate::values_funded::values_funded_step as step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float_vectors_step;

pub struct PackedFloatColumn {
    pub array: ArrayRef,
    pub field: Arc<arrow_schema::Field>,
    pub logical: LogicalType,
    pub reservation: Arc<MemoryReservation>,
}

pub fn float_vector_kind(value: &Value) -> Option<ListKind> {
    let (list, kind) = match value {
        Value::List(list) => (list, ListKind::List),
        Value::FixedSizeList(list) =>
            (list, ListKind::FixedSizeList(float_vectors_step::fixed_width(list.len())?)),
        _ => return None,
    };
    float_vectors_step::admitted(kind, float_elements(list))
}

fn float_elements(list: &ListValue) -> bool {
    match list.view() {
        ListView::Scalars(_) | ListView::TimeBins(_) => false,
        view @ ListView::Values(values) => typed_values(view, values.len()),
        ListView::Numeric(_) => list.element_type().legs().iter().all(numeric_float),
        ListView::F32(_) | ListView::F64(_) | ListView::Union(_) => true,
    }
}

fn typed_values(view: ListView<'_>, length: usize) -> bool {
    (0..length).all(|index| view.typed_float(index).is_some())
}

fn numeric_float(leg: &LogicalType) -> bool {
    float_vectors_step::numeric_leg(*leg == LogicalType::Null, matches!(leg, LogicalType::Scalar(ScalarType::F32 | ScalarType::F64)))
}

fn float_extent(values: &[impl Borrow<Value>], fixed: Option<usize>) -> Result<Option<(LogicalType, usize)>> {
    let mut logical = LogicalType::Nothing;
    let mut count = 0usize;
    for value in values.iter().map(Borrow::borrow) {
        let holds = match value {
            Value::Null => None,
            Value::List(list) | Value::FixedSizeList(list) => Some(list.len()),
            _ => return Ok(None),
        };
        count = step::summed(count, step::list_slots(holds, fixed)).ok_or_else(size_error)?;
        logical = logical.join(&value.logical_type());
    }
    Ok(Some((logical, count)))
}

enum FloatLayout<'a> {
    Single,
    Double,
    Dense(&'a UnionFields),
    Null,
}

impl<'a> FloatLayout<'a> {
    fn from_list(field: &'a Field) -> Option<(&'a Arc<Field>, Self)> {
        let item = match field.data_type() {
            DataType::List(item) | DataType::FixedSizeList(item, _) => item,
            _ => return None,
        };
        Some((item, Self::child_layout(item)?))
    }

    fn child_layout(item: &'a Field) -> Option<Self> {
        Some(match item.data_type() {
            DataType::Float32 => Self::Single,
            DataType::Float64 => Self::Double,
            DataType::Null => Self::Null,
            DataType::Union(fields, _) => Self::Dense(fields),
            _ => return None,
        })
    }

    fn build(self, components: impl Iterator<Item = Result<FloatComponent>>, count: usize) -> Result<ArrayRef> {
        match self {
            Self::Single => primitive_child::<Float32Type>(components, count, single_component),
            Self::Double => primitive_child::<Float64Type>(components, count, double_component),
            Self::Dense(fields) => dense_child(fields, components, count),
            Self::Null => Ok(Arc::new(NullArray::new(count))),
        }
    }
}
fn single_component(component: FloatComponent) -> Result<Option<f32>> {
    match component {
        FloatComponent::F32(value) => Ok(Some(value)),
        FloatComponent::Null => Ok(None),
        FloatComponent::F64(_) => Err(layout_error()),
    }
}

fn double_component(component: FloatComponent) -> Result<Option<f64>> {
    match component {
        FloatComponent::F64(value) => Ok(Some(value)),
        FloatComponent::Null => Ok(None),
        FloatComponent::F32(_) => Err(layout_error()),
    }
}


fn primitive_child<T: ArrowPrimitiveType>(
    components: impl Iterator<Item = Result<FloatComponent>>, count: usize,
    extract: impl Fn(FloatComponent) -> Result<Option<T::Native>>,
) -> Result<ArrayRef> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(count);
    for component in components {
        builder.append_option(extract(component?)?);
    }
    Ok(Arc::new(builder.finish()))
}

fn float_components(value: &Value, fixed: Option<usize>) -> impl Iterator<Item = Result<FloatComponent>> + '_ {
    let view = value.list_view();
    let len = step::list_slots(view.map(|view| view.len()), fixed);
    (0..len).map(move |index| {
        view.map_or(Ok(FloatComponent::Null), |view| view.typed_float(index).ok_or_else(layout_error))
    })
}

fn float_offsets(values: &[impl Borrow<Value>], capacity: usize) -> Result<OffsetBuffer<i32>> {
    let mut offsets = Vec::with_capacity(capacity);
    offsets.push(0);
    let (mut end, mut children) = (0, 0usize);
    for value in values {
        let value: &Value = value.borrow();
        let len = step::list_slots(value.list_view().map(|view| view.len()), None);
        children = step::summed(children, len).ok_or_else(size_error)?;
        end = crate::values_funded::list_end(end, children)?;
        offsets.push(end);
    }
    Ok(OffsetBuffer::new(ScalarBuffer::from(offsets)))
}

fn float_rows(
    item: &Arc<Field>, dense: bool, width: Option<i32>,
    values: &[impl Borrow<Value>], offset_count: usize, child: ArrayRef,
) -> Result<ArrayRef> {
    let nulls = row_nulls(values);
    // XTDB's union field is non-nullable even when one of its selected legs is null.
    let construction_item = if dense {
        Arc::new(item.as_ref().clone().with_nullable(true))
    } else {
        Arc::clone(item)
    };
    if let Some(width) = width {
        Ok(Arc::new(FixedSizeListArray::try_new_with_length(construction_item, width, child, nulls, values.len()).map_err(arrow_error)?))
    } else {
        let offsets = float_offsets(values, offset_count)?;
        Ok(Arc::new(ListArray::try_new(construction_item, offsets, child, nulls).map_err(arrow_error)?))
    }
}

fn row_nulls(values: &[impl Borrow<Value>]) -> Option<NullBuffer> {
    let cells = values.iter().map(Borrow::borrow);
    cells.clone().any(Value::is_null)
        .then(|| NullBuffer::from(cells.map(|value| float_vectors_step::valid_row(value.is_null())).collect::<Vec<_>>()))
}

pub fn pack_float_vectors(
    values: &[impl Borrow<Value>], kind: ListKind, memory: &Arc<MemoryBudget>,
) -> Result<Option<PackedFloatColumn>> {
    let width = match kind { ListKind::FixedSizeList(width) => Some(width), _ => None };
    let fixed = width.map(|width| width as usize);
    let Some((logical, count)) = float_extent(values, fixed)? else { return Ok(None); };
    pack_extent(values, logical, count, width, memory)
}

fn pack_extent(values: &[impl Borrow<Value>], logical: LogicalType, count: usize, width: Option<i32>, memory: &Arc<MemoryBudget>) -> Result<Option<PackedFloatColumn>> {
    let fixed = width.map(|width| width as usize);
    let field = Arc::new(crate::to_field("value", &logical)?);
    let Some((item, layout)) = FloatLayout::from_list(&field) else { return Ok(None); };
    let dense = matches!(&layout, FloatLayout::Dense(_));
    let (bound, offset_count) = charge_step::packed_floats(count, values.len(), field.size(), dense)
        .ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bound)?;
    let components = values.iter().map(Borrow::borrow).flat_map(|value| float_components(value, fixed));
    let child = layout.build(components, count)?;
    let array = float_rows(item, dense, width, values, offset_count, child)?;
    let array = restore_metadata(array, &field)?;
    let retained = charge_step::retained_column(array.get_array_memory_size(), field.size()).ok_or_else(size_error)?;
    let custody = crate::memory::sole_charge(&mut reservation)?;
    custody.settle_to(retained)?;
    Ok(Some(PackedFloatColumn { array, field, logical, reservation }))
}

fn restore_metadata(array: ArrayRef, field: &Field) -> Result<ArrayRef> {
    let same_type = array.data_type() == field.data_type();
    Ok(match float_vectors_step::metadata(array, same_type) {
        Ok(array) => array,
        Err(array) => {
            let data = array.to_data().into_builder().data_type(field.data_type().clone()).build().map_err(arrow_error)?;
            arrow_array::make_array(data)
        }
    })
}

struct FloatChildren {
    singles: (i8, Float32Builder),
    doubles: (i8, Float64Builder),
    null: FloatNull,
}

impl FloatChildren {
    fn append(&mut self, component: FloatComponent) -> i8 {
        let (f32_id, f32s) = &mut self.singles;
        let (f64_id, f64s) = &mut self.doubles;
        match component {
            FloatComponent::F32(value) => {
                f32s.append_value(value);
                float_vectors_step::component_tag(true, *f32_id, *f64_id)
            }
            FloatComponent::F64(value) => {
                f64s.append_value(value);
                float_vectors_step::component_tag(false, *f32_id, *f64_id)
            }
            FloatComponent::Null => self.append_null(),
        }
    }

fn append_null(&mut self) -> i8 {
    let (f32_id, f32s) = &mut self.singles;
    let (f64_id, f64s) = &mut self.doubles;
    match self.null {
            FloatNull::Leg(null_id) => null_id,
            // A null fixed-size row still occupies child slots in the first union leg.
            FloatNull::Pad32 => {
                f32s.append_null();
                *f32_id
            }
                FloatNull::Pad64 => {
                    f64s.append_null();
                    *f64_id
                }
        }
    }

    fn finish(mut self, fields: &UnionFields, places: &crate::UnionPlaces) -> Result<Vec<ArrayRef>> {
        fields.iter().map(|(id, field)| -> Result<ArrayRef> {
            Ok(match field.data_type() {
                DataType::Float32 => Arc::new(self.singles.1.finish()),
                DataType::Float64 => Arc::new(self.doubles.1.finish()),
                DataType::Null => Arc::new(NullArray::new(places.leg_rows(id as usize).ok_or_else(layout_error)?)),
                _ => return Err(layout_error()),
            })
        }).collect()
    }
}

fn dense_child(
    fields: &UnionFields, components: impl Iterator<Item = Result<FloatComponent>>, count: usize,
) -> Result<ArrayRef> {
    let id = |ty: &DataType| fields.iter().find_map(|(id, field)| float_vectors_step::match_tag(field.data_type() == ty, id));
    let f32_id = float_vectors_step::required_tag(id(&DataType::Float32)).map_err(|()| layout_error())?;
    let f64_id = float_vectors_step::required_tag(id(&DataType::Float64)).map_err(|()| layout_error())?;
    let padding_id = fields.iter().next().ok_or_else(layout_error)?.0;
    let mut children = FloatChildren {
        singles: (f32_id, Float32Builder::with_capacity(count)),
        doubles: (f64_id, Float64Builder::with_capacity(count)),
        null: float_null(id(&DataType::Null), padding_id == f32_id),
    };
    let mut places = crate::UnionPlaces::new(crate::parts::id_count(fields));
    let mut tags = Vec::with_capacity(count);
    let mut offsets = Vec::with_capacity(count);
    for component in components {
        let tag = children.append(component?);
        tags.push(tag);
        offsets.push(places.place(tag as usize).ok_or_else(|| Anomaly::from_code(crate::errors::UNION_OFFSET_OVERFLOW, "Union child exceeds i32 offsets"))?);
    }
    let children = children.finish(fields, &places)?;
    Ok(Arc::new(UnionArray::try_new(fields.clone(), tags.into(), Some(offsets.into()), children).map_err(arrow_error)?))
}

fn arrow_error(error: arrow_schema::ArrowError) -> Anomaly {
    Anomaly::from_code(crate::errors::RTDB_INVALID_ARROW, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mixed_list_must_decode_every_float() {
        let floats = Value::list(vec![Value::F32(0.5), Value::Null, Value::F64(0.25)]);
        let mixed = Value::list(vec![Value::F64(1.0), Value::I64(0)]);
        assert_eq!(float_vector_kind(&floats), Some(ListKind::List));
        assert_eq!(float_vector_kind(&mixed), None);
        assert_eq!(float_vector_kind(&Value::Set(vec![Value::F32(1.0)])), None);
    }

    #[test]
    fn hidden_rows_spend_only_the_fixed_padding_in_both_passes() {
        let empty = Value::FixedSizeList(Vec::<Value>::new().into());
        let pair = Value::FixedSizeList(vec![Value::F32(1.0), Value::F32(2.0)].into());
        let values = [pair, Value::Null, empty, Value::Null];
        for (fixed, expected) in [(Some(2), 6), (None, 2)] {
            assert_eq!(float_extent(&values, fixed).unwrap().unwrap().1, expected);
            let components = values.iter().flat_map(|value| float_components(value, fixed)).collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(components.len(), expected);
            assert_eq!(components.iter().filter(|component| matches!(component, FloatComponent::Null)).count(), expected - 2);
        }
        let offsets = float_offsets(&values, values.len() + 1).unwrap();
        assert_eq!(&offsets[..], &[0, 2, 2, 2, 2]);
    }

    #[test]
    fn a_primitive_float_child_refuses_the_other_width() {
        assert!(FloatLayout::Single.build([Ok(FloatComponent::F64(1.0))].into_iter(), 1).is_err());
        assert!(FloatLayout::Double.build([Ok(FloatComponent::F32(1.0))].into_iter(), 1).is_err());
    }

    #[test]
    fn sparse_tags_count_nulls_and_float_padding_in_their_own_children() {
        use FloatComponent::{F32, F64, Null};
        for explicit in [false, true] {
            let mut ids = vec![19, 5];
            let mut fields = vec![Field::new("f64", DataType::Float64, true), Field::new("f32", DataType::Float32, true)];
            if explicit {
                ids.push(9);
                fields.push(Field::new("null", DataType::Null, true));
            }
            let fields = UnionFields::try_new(ids, fields).unwrap();
            let components = [Null, F32(1.0), F64(2.0), Null];
            let child = dense_child(&fields, components.into_iter().map(Ok), components.len()).unwrap();
            let union = child.as_any().downcast_ref::<UnionArray>().unwrap();
            assert_eq!(union.child(5).len(), 1);
            assert_eq!(union.child(19).len(), if explicit { 1 } else { 3 });
            let null_tag = if explicit { 9 } else { 19 };
            assert_eq!(union.type_id(0), null_tag);
            assert_eq!(union.type_id(3), null_tag);
            assert_eq!(union.value_offset(3), if explicit { 1 } else { 2 });
            if explicit { assert_eq!(union.child(9).len(), 2); }
        }
    }
}
