use std::sync::Arc;

use arrow_array::{
    ListArray,
    builder::{ArrayBuilder, ListBuilder, PrimitiveBuilder},
    types::{ArrowPrimitiveType, Float32Type, Float64Type},
};
use arrow_schema::FieldRef;
use rtdb_value::{array_text::visit_array_elements, list_value::ListValue, error::Result, value::Value};

use crate::{
    Format, PgType, bind::{float32, float64}, codec_step, invalid,
};

#[path = "float_array_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod float_array_step;
use float_array_step::Header;

pub(crate) fn read(ty: PgType, format: Format, bytes: &[u8], item: FieldRef) -> Result<ListArray> {
    match ty {
        PgType::Float4s => read_list::<Float32Type>(format, bytes, item, 700, float32, |bytes| {
            Ok(f32::from_be_bytes(bytes.try_into().map_err(invalid)?))
        }),
        PgType::Float8s => read_list::<Float64Type>(format, bytes, item, 701, float64, |bytes| {
            Ok(f64::from_be_bytes(bytes.try_into().map_err(invalid)?))
        }),
        _ => Err(invalid("A float array reader needs a float array type")),
    }
}

fn read_list<T: ArrowPrimitiveType>(
    format: Format,
    bytes: &[u8],
    item: FieldRef,
    oid: i32,
    parse: impl Fn(&str) -> Result<T::Native>,
    decode: impl Fn(&[u8]) -> Result<T::Native>,
) -> Result<ListArray> {
    let values = PrimitiveBuilder::<T>::with_capacity(0);
    let mut list = ListBuilder::with_capacity(values, 1).with_field(item);
    match format {
        Format::Text => {
            let text = std::str::from_utf8(bytes).map_err(invalid)?.trim();
            let (text, count) = parse_text_bounds(text)?;
            let inner = text
                .strip_prefix('{')
                .and_then(|text| text.strip_suffix('}'))
                .ok_or_else(|| invalid("PostgreSQL array must be one-dimensional"))?;
            if !inner.trim().is_empty() {
                visit_array_elements(text, true, |value| {
                    list.values()
                        .append_option(value.map(|value| parse(value.trim())).transpose()?);
                    Ok(())
                })?;
            }
            if count.is_some_and(|count| count != list.values().len()) {
                return Err(invalid("PostgreSQL array bounds do not match its element count"));
            }
        }
        Format::Binary => visit_binary(bytes, oid, |bytes| {
            list.values().append_option(bytes.map(&decode).transpose()?);
            Ok(())
        })?,
    }
    i32::try_from(list.values().len()).map_err(invalid)?;
    list.append(true);
    Ok(list.finish())
}

fn parse_text_bounds(text: &str) -> Result<(&str, Option<usize>)> {
    let Some(bounds) = text.strip_prefix('[') else { return Ok((text, None)); };
    let (bounds, contents) = bounds.split_once(']').ok_or_else(|| invalid("Invalid PostgreSQL array bounds"))?;
    let contents = contents.trim_start().strip_prefix('=').ok_or_else(|| invalid("PostgreSQL array must be one-dimensional"))?;
    let (lower, upper) = bounds.split_once(':').ok_or_else(|| invalid("Invalid PostgreSQL array bounds"))?;
    let lower: i32 = lower.trim().parse().map_err(invalid)?;
    let upper: i32 = upper.trim().parse().map_err(invalid)?;
    let count = codec_step::float_array_bounds_count(lower, upper)
        .ok_or_else(|| invalid("Invalid PostgreSQL array bounds"))?;
    Ok((contents.trim(), Some(count)))
}

fn visit_binary(
    mut input: &[u8],
    oid: i32,
    mut visit: impl FnMut(Option<&[u8]>) -> Result<()>,
) -> Result<()> {
    let count = read_count(&mut input, oid)?;
    if !codec_step::binary_array_count_fits(count, input.len()) {
        return Err(invalid("Binary array count exceeds remaining bytes"));
    }
    for _ in 0..count {
        visit(read_element(&mut input)?)?;
    }
    if float_array_step::has_trailing(input.len()) {
        return Err(invalid("Trailing bytes in PostgreSQL binary value"));
    }
    Ok(())
}

fn integer(input: &mut &[u8]) -> Result<i32> {
    let (bytes, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("Truncated PostgreSQL binary value"))?;
    *input = rest;
    Ok(i32::from_be_bytes(*bytes))
}

/// Reads the header of an array of `oid` elements and returns how many follow.
fn read_count(input: &mut &[u8], oid: i32) -> Result<usize> {
    let dimensions = integer(input)?;
    let flags = integer(input)?;
    let same_element = integer(input)? == oid;
    match float_array_step::header(dimensions, flags, same_element) {
        Header::Empty => Ok(0),
        Header::OneDimension => read_dimension(input),
        Header::OtherElement => Err(invalid("Unsupported binary array element OID")),
        Header::UnknownFlags => Err(invalid("Invalid binary array flags")),
        Header::ManyDimensions => Err(invalid("PostgreSQL array must be one-dimensional")),
    }
}

fn read_dimension(input: &mut &[u8]) -> Result<usize> {
    let count = integer(input)?;
    let lower = integer(input)?;
    if !float_array_step::bounds_hold(count, lower) {
        return Err(invalid("Invalid PostgreSQL array bounds"));
    }
    usize::try_from(count).map_err(invalid)
}

/// The bytes of the next element, or `None` for a null.
fn read_element<'a>(input: &mut &'a [u8]) -> Result<Option<&'a [u8]>> {
    let length = integer(input)?;
    if float_array_step::is_null(length) {
        return Ok(None);
    }
    let length = usize::try_from(length).map_err(invalid)?;
    let (bytes, rest) = input
        .split_at_checked(length)
        .ok_or_else(|| invalid("Truncated PostgreSQL binary value"))?;
    *input = rest;
    Ok(Some(bytes))
}

pub(crate) fn read_value(ty: PgType, format: Format, bytes: &[u8]) -> Result<Value> {
    let field = rtdb_columnar::to_field("", &ty.logical_type().ok_or_else(|| invalid("A float array reader needs a float array type"))?)?;
    let arrow_schema::DataType::List(item) = field.data_type() else {
        return Err(invalid("A float array needs a list layout"));
    };
    let array = read(ty, format, bytes, Arc::clone(item))?;
    Ok(Value::List(
        ListValue::from_numeric_arrow(Arc::clone(item), Arc::clone(array.values()))
            .ok_or_else(|| invalid("A float array needs numeric elements"))?,
    ))
}

#[cfg(test)]
mod tests {
    use super::read;
    use crate::Format;
    use arrow_array::{Array, cast::AsArray, types::Float32Type};
    use arrow_schema::DataType;
    use rtdb_columnar::ArrowCell;
    use rtdb_budget::memory::MemoryBudget;
    use crate::PgType;
    use std::sync::Arc;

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
        let encoded = crate::encode_arrow(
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
        let bytes = crate::encode_arrow(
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
