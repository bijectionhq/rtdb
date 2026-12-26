use std::{borrow::Borrow, sync::Arc};

use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, NullArray, UnionArray,
    builder::{ArrayBuilder, Float32Builder, Float64Builder}};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, UnionFields};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, list_value::{FloatComponent, ListView}, logical::{ListKind, LogicalType, ScalarType}, value::Value};

use crate::{charge_step, size_error, values::layout_error};
use crate::union_places::{FloatNull, float_null};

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
            (list, ListKind::FixedSizeList(i32::try_from(list.len()).ok()?)),
        _ => return None,
    };
    let eligible = match list.view() {
        ListView::Scalars(_) | ListView::TimeBins(_) => false,
        ListView::Values(values) => values.iter().all(|value| matches!(value, Value::Null | Value::F32(_) | Value::F64(_))),
        ListView::Numeric(_) => list.element_type().legs().iter().all(|leg| {
            matches!(leg, LogicalType::Null | LogicalType::Scalar(ScalarType::F32 | ScalarType::F64))
        }),
        _ => true,
    };
    eligible.then_some(kind)
}

pub fn pack_float_vectors(
    values: &[impl Borrow<Value>], kind: ListKind, memory: &Arc<MemoryBudget>,
) -> Result<Option<PackedFloatColumn>> {
    let mut logical = LogicalType::Nothing;
    let mut count = 0usize;
    let width = match kind { ListKind::FixedSizeList(width) => Some(width), _ => None };
    let cells = values.iter().map(Borrow::borrow);
    for value in cells.clone() {
        let length = if value.is_null() {
            width.unwrap_or(0) as usize
        } else if let Value::List(list) | Value::FixedSizeList(list) = value {
            list.len()
        } else {
            return Ok(None);
        };
        count = count.checked_add(length).ok_or_else(size_error)?;
        logical = logical.join(&value.logical_type());
    }
    let field = Arc::new(crate::to_field("value", &logical)?);
    let item = match field.data_type() {
        DataType::List(item) | DataType::FixedSizeList(item, _) => item,
        _ => return Ok(None),
    };
    let union = match item.data_type() {
        DataType::Float32 | DataType::Float64 | DataType::Null => None,
        DataType::Union(fields, _) => Some(fields),
        _ => return Ok(None),
    };
    let (bound, offset_count) = charge_step::packed_floats(count, values.len(), field.size(), union.is_some())
        .ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bound)?;

    let components = cells.clone().flat_map(|value| {
        let view = value.list_view();
        let len = view.map_or(width.unwrap_or(0) as usize, |view| view.len());
        (0..len).map(move |index| {
            view.map_or(Ok(FloatComponent::Null), |view| view.typed_float(index).ok_or_else(layout_error))
        })
    });
    let child: ArrayRef = match item.data_type() {
        DataType::Float32 => {
            let mut builder = Float32Builder::with_capacity(count);
            for component in components {
                builder.append_option(match component? {
                    FloatComponent::F32(value) => Some(value),
                    FloatComponent::Null => None,
                    _ => return Err(layout_error()),
                });
            }
            Arc::new(builder.finish())
        }
        DataType::Float64 => {
            let mut builder = Float64Builder::with_capacity(count);
            for component in components {
                builder.append_option(match component? {
                    FloatComponent::F64(value) => Some(value),
                    FloatComponent::Null => None,
                    _ => return Err(layout_error()),
                });
            }
            Arc::new(builder.finish())
        }
        DataType::Union(fields, _) => dense_child(fields, components, count)?,
        DataType::Null => Arc::new(NullArray::new(count)),
        _ => return Err(layout_error()),
    };
    let nulls = cells.clone().any(Value::is_null)
        .then(|| NullBuffer::from(cells.clone().map(|value| !value.is_null()).collect::<Vec<_>>()));
    // XTDB's union field is non-nullable even when one of its selected legs is null.
    let construction_item = if union.is_some() {
        Arc::new(item.as_ref().clone().with_nullable(true))
    } else {
        Arc::clone(item)
    };
    let array: ArrayRef = if let Some(width) = width {
        Arc::new(FixedSizeListArray::try_new_with_length(construction_item, width, child, nulls, values.len()).map_err(arrow_error)?)
    } else {
        let mut offsets = Vec::with_capacity(offset_count);
        offsets.push(0);
        let (mut end, mut children) = (0, 0usize);
        for value in cells {
            let len = value.list_view().map_or(0, |view| view.len());
            children = children.checked_add(len).ok_or_else(size_error)?;
            end = crate::values_funded::list_end(end, children)?;
            offsets.push(end);
        }
        Arc::new(ListArray::try_new(construction_item, OffsetBuffer::new(ScalarBuffer::from(offsets)), child, nulls).map_err(arrow_error)?)
    };
    let array = if array.data_type() == field.data_type() {
        array
    } else {
        let data = array.to_data().into_builder().data_type(field.data_type().clone()).build().map_err(arrow_error)?;
        arrow_array::make_array(data)
    };
    let retained = charge_step::retained_column(array.get_array_memory_size(), field.size()).ok_or_else(size_error)?;
    let custody = crate::memory::sole_charge(&mut reservation)?;
    custody.settle_to(retained)?;
    Ok(Some(PackedFloatColumn { array, field, logical, reservation }))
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
                *f32_id
            }
            FloatComponent::F64(value) => {
                f64s.append_value(value);
                *f64_id
            }
            FloatComponent::Null => match self.null {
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
            },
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
    let id = |ty: &DataType| fields.iter().find_map(|(id, field)| (field.data_type() == ty).then_some(id));
    let f32_id = id(&DataType::Float32).ok_or_else(layout_error)?;
    let f64_id = id(&DataType::Float64).ok_or_else(layout_error)?;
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
    use arrow_schema::Field;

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
