//! A homogeneous child needs one layout check and one traversal of its present values.

use std::io::Write;
use std::ops::Range;

use arrow_array::{Array, StringArray, cast::AsArray};
use arrow_buffer::bit_iterator::BitSliceIterator;
use arrow_schema::{DataType, Field};
use rtdb_columnar::{Cells, Raw};

use super::{ArrayElement, ArrayWriter, Format, PgType, Result, arrow_step, size_error};
use super::super::{holds_floats, output_w29_step};

pub(super) struct FlatElements<'a> {
    layout: Layout,
    cells: Cells<'a>,
    rows: Range<usize>,
    present: usize,
}

#[derive(Clone, Copy)]
enum Layout {
    Numeric(PgType),
    Text { visible: usize },
}

impl Layout {
    fn ty(self) -> PgType {
        match self {
            Self::Numeric(ty) => ty,
            Self::Text { .. } => PgType::Texts,
        }
    }
}

impl<'a> FlatElements<'a> {
    pub(super) fn open(ty: PgType, field: &Field, array: &'a dyn Array, rows: Range<usize>) -> Option<Self> {
        let storage = field.data_type();
        if storage != array.data_type() {
            return None;
        }
        let (start, end) = arrow_step::selected_range(rows.start, rows.end, array.len())?;
        let rows = start..end;
        if ty == PgType::Texts && storage == &DataType::Utf8 {
            if !field.metadata().is_empty()
                && field.extension_type_name() != Some(rtdb_storage_encoding::extension::ExtensionType::Keyword.name())
            {
                return None;
            }
            let (present, visible) = text_extent(array.as_string_opt::<i32>()?, &rows)?;
            let cells = Cells::open(array).ok()??;
            return Some(Self { layout: Layout::Text { visible }, cells, rows, present });
        }
        if !field.metadata().is_empty() { return None; }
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
        Some(Self { layout: Layout::Numeric(ty), cells, rows, present })
    }

    pub(super) fn bound(&self) -> Result<usize> {
        let count = self.rows.len();
        let payload = match self.layout {
            Layout::Numeric(_) => arrow_step::fixed_array_payload(count, self.present),
            Layout::Text { visible } => arrow_step::text_array_payload(count, visible),
        }.ok_or_else(size_error)?;
        arrow_step::array_bytes(payload, count, holds_floats(self.layout.ty())).ok_or_else(size_error)
    }

    pub(super) fn binary_len(&self) -> Result<usize> {
        let count = self.rows.len();
        let empty = output_w29_step::omits_dimension(holds_floats(self.layout.ty()), count);
        match self.layout {
            Layout::Numeric(ty) => {
                let wide = matches!(ty, PgType::Int8s | PgType::Float8s);
                arrow_step::numeric_array_bytes(count, self.present, wide, empty)
            }
            Layout::Text { visible } => arrow_step::array_frame_bytes(count, visible, empty),
        }.ok_or_else(size_error)
    }

    pub(super) fn write(self, format: Format, scratch: &mut String, output: &mut impl Write) -> Result<()> {
        let count = self.rows.len();
        let mut writer = ArrayWriter::begin(self.layout.ty(), format, count, self.present != count, scratch, output)?;
        self.cells.visit(self.rows.map(Some), |value| {
            writer.push(|element| -> Result<ArrayElement<'a>> {
                match value? {
                    Some(Raw::Text(text)) if element == PgType::Text => Ok(ArrayElement::Text(text)),
                    Some(raw) => typed_numeric_element(element, raw).ok_or_else(size_error),
                    None => Ok(ArrayElement::Null),
                }
            })
        })?;
        writer.finish()?;
        Ok(())
    }
}

/// An Arrow null may have a nonempty offset span.
/// Measure one pair of offsets per run of present values, relative to the selected rows.
fn text_extent(values: &StringArray, rows: &Range<usize>) -> Option<(usize, usize)> {
    if let Some(empty) = arrow_step::empty_text_extent(rows.start, rows.end) { return Some(empty); }
    let offsets = values.value_offsets().get(rows.start..=rows.end)?;
    let bytes = |start: usize, end: usize| {
        usize::try_from(offsets.get(end)?.checked_sub(*offsets.get(start)?)?).ok()
    };
    let Some(mask) = values.nulls() else { return Some((rows.len(), bytes(0, rows.len())?)) };
    let start = mask.offset().checked_add(rows.start)?;
    if start.checked_add(rows.len())? > mask.validity().len().saturating_mul(8) { return None; }
    let mut runs = BitSliceIterator::new(mask.validity(), start, rows.len());
    runs.try_fold((0usize, 0usize), |(present, visible), (first, last)| {
        Some((present.checked_add(last.checked_sub(first)?)?, visible.checked_add(bytes(first, last)?)?))
    })
}

pub(super) fn typed_numeric_element(element: PgType, raw: Raw<'_>) -> Option<ArrayElement<'static>> {
    let target = match element {
        PgType::Int4 => arrow_step::NumericTarget::Int4,
        PgType::Int8 => arrow_step::NumericTarget::Int8,
        PgType::Float4 => arrow_step::NumericTarget::Float4,
        PgType::Float8 => arrow_step::NumericTarget::Float8,
        _ => arrow_step::NumericTarget::Other,
    };
    let is_float = matches!(raw, Raw::F16(_) | Raw::F32(_) | Raw::F64(_));
    Some(match arrow_step::numeric_element_kind(target, is_float) {
        arrow_step::NumericElement::Float4 => match raw {
            Raw::F16(value) => ArrayElement::Float4(value.to_f32()),
            Raw::F32(value) => ArrayElement::Float4(value),
            Raw::F64(value) => ArrayElement::Float4(value as f32),
            raw => ArrayElement::Float4(raw.unsigned().map(i128::from).or_else(|| raw.signed().map(i128::from))? as f32),
        },
        arrow_step::NumericElement::Float8 => match raw {
            Raw::F16(value) => ArrayElement::Float8(value.to_f64()),
            Raw::F32(value) => ArrayElement::Float8(f64::from(value)),
            Raw::F64(value) => ArrayElement::Float8(value),
            raw => ArrayElement::Float8(raw.unsigned().map(i128::from).or_else(|| raw.signed().map(i128::from))? as f64),
        },
        arrow_step::NumericElement::Integer => {
            let integer = raw.unsigned().map(i128::from).or_else(|| raw.signed().map(i128::from))?;
            ArrayElement::Integer(integer)
        }
        arrow_step::NumericElement::Unsupported => return None,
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
    fn text_extents_omit_hidden_bytes_and_respect_both_the_child_and_list_offsets() {
        use arrow_buffer::NullBuffer;

        let all = StringArray::from(vec!["prefix", "lead", "α", "hidden", "", "\\\"", "NULL", "hidden-end", "after"]);
        assert_eq!(text_extent(&all, &(2..5)), Some((3, 8)));
        let valid = NullBuffer::from(vec![true, true, true, false, true, true, true, false, true]);
        let child = StringArray::new(all.offsets().clone(), all.values().clone(), Some(valid)).slice(1, 7);
        assert_eq!(text_extent(&child, &(1..6)), Some((4, 8)));
        assert_eq!(text_extent(&child, &(6..7)), Some((0, 0)));
        let item = Field::new("item", DataType::Utf8, true);
        let offsets = OffsetBuffer::from_lengths([1, 5, 1, 0]);
        let lists = ListArray::new(Arc::new(item), offsets, Arc::new(child), None);
        assert_flat_output(&lists, &[PgType::Texts]);
    }

    #[test]
    fn only_keyword_and_plain_text_use_the_flat_text_reader() {
        use rtdb_storage_encoding::id::Keyword;

        let array = StringArray::from(vec!["key/name"]);
        let keyword = Value::Keyword(Keyword::from_name("key/name"));
        let field = rtdb_columnar::to_field("item", &keyword.logical_type()).unwrap();
        for format in [Format::Text, Format::Binary] {
            let flat = FlatElements::open(PgType::Texts, &field, &array, 0..1).unwrap();
            let mut out = Vec::new();
            flat.write(format, &mut String::new(), &mut out).unwrap();
            let list = Value::list(vec![keyword.clone()]);
            assert_eq!(out, encode_value(PgType::Texts, format, &list, &SessionEnvironment::default()).unwrap());
        }
        let tagged = field.with_metadata([("ARROW:extension:name", "unknown")]);
        assert!(FlatElements::open(PgType::Texts, &tagged, &array, 0..1).is_none());
    }

    #[test]
    fn sliced_validity_controls_only_the_selected_lengths_null_flag_and_charge() {
        let child = Int32Array::from(vec![
            Some(777), None, Some(12), Some(-34), Some(9), None, None, Some(8), None, Some(55),
        ]).slice(1, 8);
        let item = Field::new("item", child.data_type().clone(), true);
        let offsets = OffsetBuffer::from_lengths([1, 2, 2, 1, 2, 0]);
        let lists = ListArray::new(Arc::new(item), offsets, Arc::new(child), None);
        assert_flat_output(&lists, &[PgType::Int4s, PgType::Int8s, PgType::Float4s, PgType::Float8s]);
    }

    fn assert_flat_output(lists: &ListArray, types: &[PgType]) {
        let field = Field::new("values", lists.data_type().clone(), false);
        let logical = rtdb_columnar::from_field(&field).unwrap();
        let env = SessionEnvironment::default();
        for row in 0..lists.len() {
            let cell = ArrowCell { field: &field, array: lists, row };
            let (item, child, range) = cell.sequence_range().unwrap();
            let value = rtdb_columnar::read_value(&field, lists, row).unwrap();
            for &ty in types {
                let flat = FlatElements::open(ty, item, child, range.clone()).unwrap();
                let bound = super::super::array_bound(ty, cell, range.len()).unwrap();
                assert_eq!(flat.bound().unwrap(), bound);
                let memory = MemoryBudget::new(bound);
                for format in [Format::Binary, Format::Text] {
                    let expected = encode_value(ty, format, &value, &env).unwrap();
                    if format == Format::Binary { assert_eq!(flat.binary_len().unwrap(), expected.len()); }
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
        let numbers = FlatElements::open(PgType::Int8s, &field, &values, 0..1).unwrap();
        let error = numbers.write(Format::Binary, &mut String::new(), &mut Vec::new()).unwrap_err();
        let expected = encode_value(PgType::Int8, Format::Binary, &Value::U64(u64::MAX), &SessionEnvironment::default());
        assert_eq!(error, expected.unwrap_err());
        let tagged = field.with_metadata([("label", "value")]);
        assert!(FlatElements::open(PgType::Int8s, &tagged, &values, 0..1).is_none());

        let values = Float32Array::from(vec![-0.0, f32::from_bits(0x7fa0_1234)]);
        let field = Field::new("x", values.data_type().clone(), false);
        assert!(FlatElements::open(PgType::Int8s, &field, &values, 0..2).is_none());
        let numbers = FlatElements::open(PgType::Float4s, &field, &values, 0..2).unwrap();
        let mut out = Vec::new();
        numbers.write(Format::Binary, &mut String::new(), &mut out).unwrap();
        let words = [1i32, 0, 700, 2, 1, 4, i32::MIN, 4, 0x7fa0_1234];
        assert_eq!(out, words.into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>());
    }
}
