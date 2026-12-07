use std::sync::Arc;

use arrow_array::{Array, ArrayRef, NullArray, PrimitiveArray, builder::PrimitiveBuilder, types::{ArrowPrimitiveType}};
use arrow_schema::{DataType, Field};
use rtdb_value::{list_value::ListValue, error::Result};

use super::SchemaKind;

pub(super) fn collect<T: ArrowPrimitiveType>(count: usize, cells: impl IntoIterator<Item = Result<Option<T::Native>>>) -> Result<ListValue> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(count);
    for cell in cells { builder.append_option(cell?); }
    Ok(pack_primitive(builder.finish()))
}

pub(super) fn pack_primitive<T: ArrowPrimitiveType>(array: PrimitiveArray<T>) -> ListValue {
    let name = primitive_name(array.data_type()).expect("Connect numeric primitive");
    if array.null_count() == array.len() {
        return pack(Field::new("null", DataType::Null, true), Arc::new(NullArray::new(array.len())));
    }
    let field = Field::new(name, array.data_type().clone(), array.null_count() != 0);
    pack(field, Arc::new(array))
}

fn primitive_name(data_type: &DataType) -> Option<&'static str> {
    Some(match data_type {
        DataType::Int8 => "i8", DataType::Int16 => "i16", DataType::Int32 => "i32", DataType::Int64 => "i64",
        DataType::UInt8 => "u8", DataType::UInt16 => "u16", DataType::UInt32 => "u32", DataType::UInt64 => "u64",
        DataType::Float16 => "f16", DataType::Float32 => "f32", DataType::Float64 => "f64",
        DataType::Null => "null",
        _ => return None,
    })
}

pub(super) fn pack(field: Field, array: ArrayRef) -> ListValue {
    ListValue::from_numeric_arrow(Arc::new(field), array).expect("validated numeric array layout")
}

pub(super) fn primitive_type(kind: &SchemaKind) -> Option<DataType> {
    Some(match kind {
        SchemaKind::I8 => DataType::Int8,
        SchemaKind::I16 => DataType::Int16,
        SchemaKind::I32 => DataType::Int32,
        SchemaKind::I64 => DataType::Int64,
        SchemaKind::F32 => DataType::Float32,
        SchemaKind::F64 => DataType::Float64,
        _ => return None,
    })
}

pub(super) fn plain_matches(list: &ListValue, kind: &SchemaKind, optional: bool) -> bool {
    let Some(array) = list.array() else { return false; };
    let Some(expected) = primitive_type(kind) else { return false; };
    array.is_empty() || (optional && *array.data_type() == DataType::Null)
        || (*array.data_type() == expected && (optional || array.null_count() == 0))
}
