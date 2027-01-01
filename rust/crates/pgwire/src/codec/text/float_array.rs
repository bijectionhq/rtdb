use std::sync::Arc;

use arrow_array::{
    ArrayRef, Float32Array, Float64Array, ListArray, PrimitiveArray,
    builder::PrimitiveBuilder,
    types::{ArrowPrimitiveType, Float32Type, Float64Type},
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::FieldRef;
use {rtdb_storage_encoding::{list_value::ListValue, value::Value}, rtdb_value::error::Result};

use super::{float32, float};
use super::super::{
    Format, PgType, arrays::{BinaryElements, visit_array}, invalid,
};

pub(crate) fn read(ty: PgType, format: Format, bytes: &[u8], item: FieldRef) -> Result<ListArray> {
    let values: ArrayRef = match elements(ty, format, bytes)? {
        FloatElements::Real(values) => Arc::new(values),
        FloatElements::Double(values) => Arc::new(values),
    };
    let end = i32::try_from(values.len()).map_err(invalid)?;
    ListArray::try_new(item, OffsetBuffer::new(vec![0, end].into()), values, None).map_err(invalid)
}

pub(crate) fn read_value(ty: PgType, format: Format, bytes: &[u8]) -> Result<Value> {
    let list = match elements(ty, format, bytes)? {
        FloatElements::Real(values) => ListValue::from_f32(values),
        FloatElements::Double(values) => ListValue::from_f64(values),
    };
    Ok(Value::List(list))
}

enum FloatElements {
    Real(Float32Array),
    Double(Float64Array),
}

fn elements(ty: PgType, format: Format, bytes: &[u8]) -> Result<FloatElements> {
    match ty {
        PgType::Float4s => components::<Float32Type>(format, bytes, ty, float32, |bytes| {
            Ok(f32::from_be_bytes(bytes.try_into().map_err(invalid)?))
        }).map(FloatElements::Real),
        PgType::Float8s => components::<Float64Type>(format, bytes, ty, float, |bytes| {
            Ok(f64::from_be_bytes(bytes.try_into().map_err(invalid)?))
        }).map(FloatElements::Double),
        _ => Err(invalid("A float array reader needs a float array type")),
    }
}

fn components<T: ArrowPrimitiveType>(
    format: Format,
    bytes: &[u8],
    ty: PgType,
    parse: impl Fn(&str) -> Result<T::Native>,
    decode: impl Fn(&[u8]) -> Result<T::Native>,
) -> Result<PrimitiveArray<T>> {
    match format {
        Format::Text => {
            let mut values = PrimitiveBuilder::<T>::with_capacity(0);
            visit_array(std::str::from_utf8(bytes).map_err(invalid)?, |value| {
                values.append_option(value.as_deref().map(&parse).transpose()?);
                Ok(())
            })?;
            let values = values.finish();
            i32::try_from(values.len()).map_err(invalid)?;
            Ok(values)
        }
        Format::Binary => BinaryElements::read(bytes, ty)?.primitive::<T>(decode),
    }
}

#[cfg(test)]
mod tests {
    use super::read;
    use super::super::super::Format;
    use arrow_array::{Array, cast::AsArray, types::Float32Type};
    use arrow_schema::DataType;
    use rtdb_columnar::ArrowCell;
    use rtdb_budget::memory::MemoryBudget;
    use super::super::super::PgType;
    use std::sync::Arc;

    #[test]
    fn value_reader_keeps_the_primitive_child_width_nulls_and_nan_bits() {
        use rtdb_storage_encoding::list_value::ListView;
        let text = super::read_value(PgType::Float4s, Format::Text, b"{-0,NULL,1.25}").unwrap();
        let Some(ListView::F32(values)) = text.list_view() else { panic!("expected REALs") };
        assert_eq!(values.value(0).to_bits(), (-0.0f32).to_bits());
        assert!(values.is_null(1));
        assert_eq!(values.value(2), 1.25);
        let bytes = [1i32, 1, 701, 3, 1, 8, i32::MIN, 0, -1, 8, 0x7ff0_0000, 42]
            .into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
        let binary = super::read_value(PgType::Float8s, Format::Binary, &bytes).unwrap();
        let Some(ListView::F64(values)) = binary.list_view() else { panic!("expected DOUBLEs") };
        assert_eq!(values.value(0).to_bits(), (-0.0f64).to_bits());
        assert!(values.is_null(1));
        assert_eq!(values.value(2).to_bits(), 0x7ff0_0000_0000_002a);
    }

    #[test]
    fn float_array_codecs_keep_nulls_and_exact_binary_components() {
        let memory = MemoryBudget::new(1 << 20);
        let ty = PgType::Float4s;
        let logical = ty.logical_type().unwrap();
        let field = rtdb_columnar::to_field("vector", &logical).unwrap();
        let DataType::List(item) = field.data_type() else {
            panic!()
        };
        let text = read(
            ty,
            Format::Text,
            b"[0:2]={ -0, NULL, NaN }",
            Arc::clone(item),
        )
        .unwrap();
        let values = text.values().as_primitive::<Float32Type>();
        assert_eq!(values.value(0).to_bits(), (-0.0f32).to_bits());
        assert!(values.is_null(1));
        assert!(values.value(2).is_nan());
        let binary = [1, 1, 700, 3, 1, 4, i32::MIN, -1, 4, 0x7fa0_0001];
        let bytes = binary
            .into_iter()
            .flat_map(i32::to_be_bytes)
            .collect::<Vec<_>>();
        let array = read(ty, Format::Binary, &bytes, Arc::clone(item)).unwrap();
        let cell = ArrowCell {
            field: &field,
            array: &array,
            row: 0,
        };
        let encoded = super::super::super::encode_arrow(
            ty,
            Format::Binary,
            &logical,
            cell,
            &Default::default(),
            &memory,
        )
        .unwrap()
        .unwrap();
        assert_eq!(encoded.as_slice(), bytes);
        for (word, value) in [(0, 2), (1, 2), (2, 701), (3, i32::MAX), (3, -1), (5, -2), (8, 5)] {
            let mut malformed = bytes.clone();
            malformed[4 * word..4 * word + 4].copy_from_slice(&i32::to_be_bytes(value));
            assert!(read(ty, Format::Binary, &malformed, Arc::clone(item)).is_err(), "word {word} is {value}");
        }
        assert!(read(ty, Format::Binary, &[bytes.as_slice(), &[0]].concat(), Arc::clone(item)).is_err());
        for malformed in [
            b"{{1,2}}".as_slice(),
            b"[1:3]={1}",
            b"{1,}",
            br#"{1"2"}"#,
            br#"{"1"2}"#,
            b"",
        ] {
            assert!(read(ty, Format::Text, malformed, Arc::clone(item)).is_err());
        }
        let mut multidimensional = bytes;
        multidimensional[3] = 2;
        assert!(read(ty, Format::Binary, &multidimensional, Arc::clone(item)).is_err());
    }

    #[test]
    fn float8_array_uses_standard_empty_binary_header() {
        let memory = MemoryBudget::new(1 << 20);
        let ty = PgType::Float8s;
        let logical = ty.logical_type().unwrap();
        let field = rtdb_columnar::to_field("vector", &logical).unwrap();
        let DataType::List(item) = field.data_type() else {
            panic!()
        };
        let array = read(ty, Format::Text, b"{}", Arc::clone(item)).unwrap();
        assert_eq!(array.values().data_type(), &DataType::Float64);
        let cell = ArrowCell {
            field: &field,
            array: &array,
            row: 0,
        };
        let bytes = super::super::super::encode_arrow(
            ty,
            Format::Binary,
            &logical,
            cell,
            &Default::default(),
            &memory,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            bytes.as_slice(),
            [0i32, 0, 701]
                .into_iter()
                .flat_map(i32::to_be_bytes)
                .collect::<Vec<_>>()
        );
        assert!(
            read(ty, Format::Binary, bytes.as_slice(), Arc::clone(item))
                .unwrap()
                .values()
                .is_empty()
        );
    }
}
