//! An unannotated, homogeneous numeric child needs one layout check and one traversal.

use std::io::Write;
use std::ops::Range;

use arrow_array::Array;
use arrow_schema::Field;
use rtdb_columnar::{Cells, Raw};

use super::{ArrayElement, ArrayWriter, Format, PgType, Result, arrow_step, size_error};
use super::super::{holds_floats, output_w29_step};

pub(super) struct NumericElements<'a> {
    ty: PgType,
    cells: Cells<'a>,
    rows: Range<usize>,
    present: usize,
}

impl<'a> NumericElements<'a> {
    pub(super) fn open(ty: PgType, field: &Field, array: &'a dyn Array, rows: Range<usize>) -> Option<Self> {
        let storage = field.data_type();
        if !field.metadata().is_empty() || storage != array.data_type() || rows.start > rows.end || rows.end > array.len() {
            return None;
        }
        match ty {
            PgType::Int4s | PgType::Int8s if storage.is_integer() => {}
            PgType::Float4s | PgType::Float8s if storage.is_integer() || storage.is_floating() => {}
            _ => return None,
        }
        let cells = Cells::open(array).ok()??;
        // The checked page covers every validity bit, including any offset of the child itself.
        let present = match array.nulls() {
            Some(mask) if !rows.is_empty() => {
                mask.buffer().count_set_bits_offset(mask.offset().checked_add(rows.start)?, rows.len())
            }
            _ => rows.len(),
        };
        Some(Self { ty, cells, rows, present })
    }

    pub(super) fn bound(&self) -> Result<usize> {
        let count = self.rows.len();
        let payload = arrow_step::fixed_array_payload(count, self.present).ok_or_else(size_error)?;
        arrow_step::array_bytes(payload, count, holds_floats(self.ty)).ok_or_else(size_error)
    }

    pub(super) fn binary_len(&self) -> Result<usize> {
        let wide = matches!(self.ty, PgType::Int8s | PgType::Float8s);
        let empty = output_w29_step::omits_dimension(holds_floats(self.ty), self.rows.len());
        arrow_step::numeric_array_bytes(self.rows.len(), self.present, wide, empty).ok_or_else(size_error)
    }

    pub(super) fn write(self, format: Format, scratch: &mut String, output: &mut impl Write) -> Result<()> {
        let count = self.rows.len();
        let mut writer = ArrayWriter::begin(self.ty, format, count, self.present != count, scratch, output)?;
        self.cells.visit(self.rows.map(Some), |value| {
            writer.push(|element| match value? {
                Some(raw) => typed_numeric_element(element, raw).ok_or_else(size_error),
                None => Ok(ArrayElement::Null),
            })
        })?;
        writer.finish()?;
        Ok(())
    }
}

pub(super) fn typed_numeric_element(element: PgType, raw: Raw<'_>) -> Option<ArrayElement<'static>> {
    Some(match (element, raw) {
        (PgType::Float4, Raw::F16(value)) => ArrayElement::Float4(value.to_f32()),
        (PgType::Float4, Raw::F32(value)) => ArrayElement::Float4(value),
        (PgType::Float4, Raw::F64(value)) => ArrayElement::Float4(value as f32),
        (PgType::Float8, Raw::F16(value)) => ArrayElement::Float8(value.to_f64()),
        (PgType::Float8, Raw::F32(value)) => ArrayElement::Float8(f64::from(value)),
        (PgType::Float8, Raw::F64(value)) => ArrayElement::Float8(value),
        (element, raw) => {
            let integer = raw.unsigned().map(i128::from).or_else(|| raw.signed().map(i128::from))?;
            match element {
                PgType::Int4 | PgType::Int8 => ArrayElement::Integer(integer),
                PgType::Float4 => ArrayElement::Float4(integer as f32),
                PgType::Float8 => ArrayElement::Float8(integer as f64),
                _ => return None,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::{Float32Array, Int32Array, ListArray, UInt64Array};
    use arrow_buffer::OffsetBuffer;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::ArrowCell;
    use rtdb_storage_encoding::value::Value;

    use super::*;
    use crate::codec::{ArrowWrite, CellScratch, SessionEnvironment, encode_arrow, encode_value, write_arrow_cell};

    #[test]
    fn sliced_validity_controls_only_the_selected_lengths_null_flag_and_charge() {
        let child = Int32Array::from(vec![
            Some(777), None, Some(12), Some(-34), Some(9), None, None, Some(8), None, Some(55),
        ]).slice(1, 8);
        let item = Field::new("item", child.data_type().clone(), true);
        let offsets = OffsetBuffer::from_lengths([1, 2, 2, 1, 2, 0]);
        let lists = ListArray::new(Arc::new(item), offsets, Arc::new(child), None);
        let field = Field::new("values", lists.data_type().clone(), false);
        let logical = rtdb_columnar::from_field(&field).unwrap();
        let env = SessionEnvironment::default();
        for row in 0..lists.len() {
            let cell = ArrowCell { field: &field, array: &lists, row };
            let (item, child, range) = cell.sequence_range().unwrap();
            let value = rtdb_columnar::read_value(&field, &lists, row).unwrap();
            for ty in [PgType::Int4s, PgType::Int8s, PgType::Float4s, PgType::Float8s] {
                let numbers = NumericElements::open(ty, item, child, range.clone()).unwrap();
                let bound = super::super::array_bound(ty, cell, range.len()).unwrap();
                assert_eq!(numbers.bound().unwrap(), bound);
                let memory = MemoryBudget::new(bound);
                for format in [Format::Binary, Format::Text] {
                    let expected = encode_value(ty, format, &value, &env).unwrap();
                    if format == Format::Binary { assert_eq!(numbers.binary_len().unwrap(), expected.len()); }
                    let mut out = Vec::new();
                    let mut scratch = CellScratch::new(&memory);
                    let hold = memory.reserve(1).unwrap();
                    let error = write_arrow_cell(ty, format, cell, &env, &mut scratch, &mut out).err().unwrap();
                    assert!(error.is_memory_exhausted());
                    assert!(out.is_empty());
                    drop(hold);
                    let result = write_arrow_cell(ty, format, cell, &env, &mut scratch, &mut out).unwrap();
                    assert!(matches!(result, ArrowWrite::Written));
                    assert_eq!(out, expected);
                    assert_eq!(memory.used_bytes(), 0);
                    let retained = encode_arrow(ty, format, &logical, cell, &env, &memory).unwrap().unwrap();
                    assert_eq!(retained.as_slice(), expected.as_slice());
                    assert_eq!(memory.used_bytes(), bound);
                    drop(retained);
                    assert_eq!(memory.used_bytes(), 0);
                }
            }
        }
    }

    #[test]
    fn flat_arrays_preserve_unsigned_width_refusal_and_float_payload_bits() {
        let values = UInt64Array::from(vec![u64::MAX]);
        let field = Field::new("x", values.data_type().clone(), false);
        let numbers = NumericElements::open(PgType::Int8s, &field, &values, 0..1).unwrap();
        let error = numbers.write(Format::Binary, &mut String::new(), &mut Vec::new()).unwrap_err();
        let expected = encode_value(PgType::Int8, Format::Binary, &Value::U64(u64::MAX), &SessionEnvironment::default());
        assert_eq!(error, expected.unwrap_err());
        let tagged = field.with_metadata([("label", "value")]);
        assert!(NumericElements::open(PgType::Int8s, &tagged, &values, 0..1).is_none());

        let values = Float32Array::from(vec![-0.0, f32::from_bits(0x7fa0_1234)]);
        let field = Field::new("x", values.data_type().clone(), false);
        assert!(NumericElements::open(PgType::Int8s, &field, &values, 0..2).is_none());
        let numbers = NumericElements::open(PgType::Float4s, &field, &values, 0..2).unwrap();
        let mut out = Vec::new();
        numbers.write(Format::Binary, &mut String::new(), &mut out).unwrap();
        let words = [1i32, 0, 700, 2, 1, 4, i32::MIN, 4, 0x7fa0_1234];
        assert_eq!(out, words.into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>());
    }
}
