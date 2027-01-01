//! PostgreSQL row and Transit value encoding, with charged storage.

use super::*;
use crate::codec::{PrimitiveColumn, PrimitivePayload};
use bytes::{BufMut, Bytes, BytesMut};

pub(super) fn decode_transit_argument(
    name: &str,
    bytes: &[u8],
    memory: &Arc<MemoryBudget>,
) -> Result<(arrow_schema::Field, arrow_array::ArrayRef, Arc<rtdb_budget::memory::MemoryReservation>)> {
    let decoded = crate::codec::transit::TransitCodec::decode_json_in(bytes, memory)?;
    let logical = decoded.value().logical_type();
    let field = rtdb_columnar::to_field(name, &logical)?;
    // The column holds its own charge until the one for the argument stands.
    let column = rtdb_columnar::copy_funded_column_refs(&logical, &[decoded.value()], memory)?;
    let array = Arc::clone(column.array());
    let charge = memory.reserve(
        array
            .get_array_memory_size()
            .checked_add(256)
            .ok_or_else(|| protocol("Transit parameter exceeds addressable memory"))?,
    )?;
    Ok((field, array, charge))
}

/// The array borrow ends with the delivery chunk, even when the portal keeps its layout.
pub(super) enum ResultColumn<'a> {
    Primitive(PrimitiveColumn<'a>),
    Cell { encoder: CellEncoder<'a>, field: &'a arrow_schema::Field, array: &'a dyn arrow_array::Array },
}

impl<'a> ResultColumn<'a> {
    pub(super) fn bind(
        encoder: CellEncoder<'a>, field: &'a arrow_schema::Field, array: &'a dyn arrow_array::Array,
    ) -> Self {
        match PrimitiveColumn::bind(encoder.pg_type(), encoder.format(), field, array) {
            Some(values) => Self::Primitive(values),
            None => Self::Cell { encoder, field, array },
        }
    }

    pub(super) fn write(
        &self, row: usize, scratch: &mut CellScratch<'_>, out: &mut DataRow,
    ) -> Result<()> {
        match self {
            Self::Primitive(values) => {
                let present = values.emit(row, &mut scratch.float, |value| out.primitive(value))?;
                if present { Ok(()) } else { out.null_cell() }
            }
            Self::Cell { encoder, field, array } => {
                let cell = rtdb_columnar::ArrowCell { field, array: *array, row };
                write_cell(encoder, cell, scratch, out)
            }
        }
    }
}

pub(super) fn write_cell(
    encoder: &CellEncoder<'_>,
    cell: rtdb_columnar::ArrowCell<'_>,
    scratch: &mut CellScratch<'_>,
    out: &mut DataRow,
) -> Result<()> {
    if encoder.pg_type() == PgType::Transit {
        if cell.is_null()? {
            return out.null_cell();
        }
        let mut payload = DataRowPayload::new(out, true);
        crate::codec::transit::write_arrow_json(&mut payload, cell)?;
        return payload.finish();
    }
    let mut payload = DataRowPayload::new(out, encoder.pg_type() != PgType::Numeric);
    if encoder.write_cell(cell, scratch, &mut payload)? {
        payload.finish()
    } else {
        payload.row.null_cell()
    }
}

pub(super) struct DataRow {
    pub(super) bytes: BytesMut,
    reservation: Arc<MemoryReservation>,
}

impl DataRow {
    pub(super) fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { bytes: BytesMut::new(), reservation: memory.reserve(256)? })
    }

    /// Reuse the storage only once the transport has taken the preceding frame.
    pub(super) fn begin(&mut self, count: u16) -> Result<()> {
        self.bytes.clear();
        // The header, count and every length word are present even for an all-null row.
        self.reserve(7 + 4 * usize::from(count))?;
        self.bytes.extend_from_slice(b"D\0\0\0\0");
        self.bytes.extend_from_slice(&count.to_be_bytes());
        Ok(())
    }

    pub(super) fn frame(&mut self) -> Result<&[u8]> {
        let (_, message) = self.bytes.split_first_mut().ok_or_else(|| protocol("Missing row tag"))?;
        let length = i32::try_from(message.len()).map_err(|_| protocol("Output message too large"))?;
        let prefix = message.first_chunk_mut::<4>().ok_or_else(|| protocol("Missing row length"))?;
        *prefix = length.to_be_bytes();
        Ok(&self.bytes)
    }

    fn reserve(&mut self, additional: usize) -> Result<()> {
        let overflow = || protocol("Result row allocation overflow");
        let needed = self.bytes.len().checked_add(additional).ok_or_else(overflow)?;
        if self.bytes.capacity() >= needed { return Ok(()); }
        self.grow(needed)
    }

    fn grow(&mut self, needed: usize) -> Result<()> {
        let overflow = || protocol("Result row allocation overflow");
        let current = self.bytes.capacity();
        let maximum = current.checked_mul(2).ok_or_else(overflow)?.max(needed).max(32);
        let lease = Arc::get_mut(&mut self.reservation)
            .ok_or_else(|| protocol("A result row's charge is shared"))?;
        lease.cover(maximum.checked_add(current).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?)?;
        // BytesMut has no fallible reserve. Its unsplit allocation transfers to Vec and back intact.
        let mut storage: Vec<u8> = std::mem::take(&mut self.bytes).into();
        let growth = storage.try_reserve_exact(maximum - storage.len());
        self.bytes = Bytes::from(storage).into();
        lease.settle_to(self.bytes.capacity().checked_add(256).ok_or_else(overflow)?)?;
        growth.map_err(|_| overflow())
    }

    pub(super) fn null_cell(&mut self) -> Result<()> {
        self.reserve(4)?;
        self.bytes.extend_from_slice(&(-1i32).to_be_bytes());
        Ok(())
    }

    fn primitive(&mut self, value: PrimitivePayload<'_>) -> Result<()> {
        if let PrimitivePayload::Bytes(bytes) = value {
            return self.cell(bytes);
        }
        let length = value.byte_len()?;
        self.cell_prefix(length)?;
        let mut output = (&mut self.bytes).limit(length).writer();
        value.write_to(&mut output)?;
        if output.get_ref().has_remaining_mut() {
            return Err(protocol("Incomplete primitive result"));
        }
        Ok(())
    }

    fn cell_prefix(&mut self, bytes: usize) -> Result<()> {
        let length = i32::try_from(bytes).map_err(|_| protocol("Value too large"))?;
        self.reserve(bytes.checked_add(4).ok_or_else(|| protocol("Value too large"))?)?;
        self.bytes.extend_from_slice(&length.to_be_bytes());
        Ok(())
    }

    pub(super) fn cell(&mut self, bytes: &[u8]) -> Result<()> {
        self.cell_prefix(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

struct DataRowPayload<'a> {
    row: &'a mut DataRow,
    start: usize,
    defer_errors: bool,
    error: Option<Anomaly>,
}

impl<'a> DataRowPayload<'a> {
    fn new(row: &'a mut DataRow, defer_errors: bool) -> Self {
        let start = row.bytes.len();
        Self { row, start, defer_errors, error: None }
    }

    fn finish(self) -> Result<()> {
        if let Some(error) = self.error {
            return Err(error);
        }
        // The first write puts a length before the payload.
        let Some((prefix, payload)) = self.row.bytes.get_mut(self.start..)
            .and_then(|cell| cell.split_first_chunk_mut::<4>())
        else {
            return self.row.cell(b"");
        };
        *prefix = i32::try_from(payload.len()).map_err(|_| protocol("Value too large"))?.to_be_bytes();
        Ok(())
    }
}

impl std::io::Write for DataRowPayload<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.error.is_none() {
            let result = if self.row.bytes.len() == self.start {
                self.row.cell(bytes)
            } else {
                self.row.reserve(bytes.len()).map(|()| self.row.bytes.extend_from_slice(bytes))
            };
            if let Err(error) = result {
                if !self.defer_errors {
                    return Err(std::io::Error::other(error));
                }
                self.error = Some(error);
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_arrays_keep_sliced_validity_and_wire_bytes_in_both_formats() {
        let memory = MemoryBudget::new(1 << 20);
        let environment = SessionEnvironment::default();
        let mut scratch = CellScratch::new(&memory);
        scratch.float.reserve(64);
        let allocation = scratch.float.as_ptr();
        let mut out = DataRow::new(&memory).unwrap();
        for (ty, value) in [
            (PgType::Int2, Value::I8(-128)),
            (PgType::Int4, Value::I16(i16::MIN)),
            (PgType::Int8, Value::I32(i32::MAX)),
            (PgType::Int8, Value::I64(i64::MIN)),
            (PgType::Int2, Value::U8(u8::MAX)),
            (PgType::Int4, Value::U16(u16::MAX)),
            (PgType::Int8, Value::U32(u32::MAX)),
            (PgType::Int8, Value::U64(i64::MAX as u64)),
            (PgType::Bool, Value::Bool(false)),
            (PgType::Text, Value::Utf8("é".into())),
            (PgType::Bytes, Value::Binary(vec![0, 0xff])),
            (PgType::Bytes, Value::FixedSizeBinary(vec![9, 0, 1])),
            (PgType::Uuid, Value::Uuid([42; 16])),
            (PgType::Float4, Value::F16(0x8000)),
            (PgType::Float8, Value::F16(1)),
            (PgType::Float4, Value::F32(f32::from_bits(0x7fc0_1345))),
            (PgType::Float4, Value::F64(-0.0)),
            (PgType::Float8, Value::F32(1.0 / 3.0)),
            (PgType::Float8, Value::F64(f64::from_bits(1))),
        ] {
            let logical = value.logical_type().maybe();
            let field = rtdb_columnar::to_field("v", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, &[value.clone(), Value::Null, value.clone()]).unwrap();
            let slice = array.slice(1, 2);
            for format in [Format::Binary, Format::Text] {
                let encoder = CellEncoder::new(ty, format, &logical, &environment);
                let bound = ResultColumn::bind(encoder, &field, slice.as_ref());
                assert!(matches!(bound, ResultColumn::Primitive(_)), "{ty:?}");
                out.bytes.clear();
                bound.write(0, &mut scratch, &mut out).unwrap();
                bound.write(1, &mut scratch, &mut out).unwrap();
                let payload = crate::codec::encode_value(ty, format, &value, &environment).unwrap();
                if let (Format::Binary, ResultColumn::Primitive(column)) = (format, &bound) {
                    assert!(column.emit(1, &mut scratch.float, |cell| {
                        let PrimitivePayload::Bytes(bytes) = cell else { panic!("fragmented binary primitive") };
                        assert_eq!(bytes, payload.as_slice());
                        Ok(())
                    }).unwrap());
                }
                assert_eq!(&out.bytes[..4], &(-1i32).to_be_bytes());
                assert_eq!(&out.bytes[4..8], &(payload.len() as i32).to_be_bytes());
                assert_eq!(&out.bytes[8..], payload.as_slice());
                assert_eq!(scratch.float.as_ptr(), allocation);
            }
        }
        assert!(!scratch.float.is_empty());
    }

    #[test]
    fn primitive_delivery_lends_even_empty_values_and_never_offers_null_or_out_of_range_bytes() {
        use arrow_array::{Int64Array, StringArray, UInt64Array};
        use arrow_schema::{DataType, Field};

        let mut scratch = String::new();
        let text = StringArray::from(vec![Some("é"), Some(""), None]);
        let field = Field::new("s", DataType::Utf8, true);
        for format in [Format::Binary, Format::Text] {
            let column = PrimitiveColumn::bind(PgType::Text, format, &field, &text).unwrap();
            for row in [0, 1] {
                assert!(column.emit(row, &mut scratch, |cell| {
                    let PrimitivePayload::Bytes(bytes) = cell else { panic!() };
                    assert!(std::ptr::eq(bytes, text.value(row).as_bytes()));
                    Ok(())
                }).unwrap());
            }
            assert!(!column.emit(2, &mut scratch, |_| panic!()).unwrap());

            let numbers = Int64Array::from(vec![i64::MAX]);
            let field = Field::new("n", DataType::Int64, false);
            let column = PrimitiveColumn::bind(PgType::Int2, format, &field, &numbers).unwrap();
            let error = column.emit(0, &mut scratch, |_| panic!()).unwrap_err();
            assert_eq!(crate::error::state(&error), "22003");

            let numbers = UInt64Array::from(vec![u64::MAX]);
            let field = Field::new("unsigned", DataType::UInt64, false);
            let column = PrimitiveColumn::bind(PgType::Int8, format, &field, &numbers).unwrap();
            let error = column.emit(0, &mut scratch, |_| panic!()).unwrap_err();
            let expected = crate::codec::integer_in_range(PgType::Int8, i128::from(u64::MAX)).unwrap_err();
            assert_eq!(error, expected);
        }
    }

    #[test]
    fn default_columns_keep_the_session_dialect_and_annotated_text_keeps_its_codec() {
        for (setting, expected) in [
            (None, PgType::Json), (Some("Json-LD"), PgType::JsonLd), (Some("JSON_ld"), PgType::JsonLd),
            (Some("TraNSit"), PgType::Transit), (Some("jsonld"), PgType::Json),
        ] {
            assert_eq!(SessionEnvironment::fallback_for(setting), expected);
        }
        let value = Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("topic/é"));
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("k", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, &[value]).unwrap();
        let environment = SessionEnvironment::default();
        let encoder = CellEncoder::new(PgType::Keyword, Format::Text, &logical, &environment);
        let bound = ResultColumn::bind(encoder, &field, array.as_ref());
        assert!(matches!(bound, ResultColumn::Cell { .. }));
    }

    #[test]
    fn signed_integer_text_reserves_the_sign_and_all_digits_before_emitting_the_length() {
        let memory = MemoryBudget::new(288);
        let mut row = DataRow::new(&memory).unwrap();
        let write = |row: &mut DataRow, value: i64| -> Result<()> {
            let field = arrow_schema::Field::new("n", arrow_schema::DataType::Int64, false);
            let array = arrow_array::Int64Array::from(vec![value]);
            let reader = PrimitiveColumn::bind(PgType::Int8, Format::Text, &field, &array).unwrap();
            assert!(reader.emit(0, &mut String::new(), |payload| {
                let PrimitivePayload::Bytes(bytes) = payload else { panic!("expected complete digits") };
                row.cell(bytes)
            })?);
            Ok(())
        };
        let powers = (0..=18).flat_map(|exponent| {
            let power = 10i64.pow(exponent);
            [power - 1, power, -power + 1, -power]
        });
        for value in [i64::MIN, i64::MAX].into_iter().chain(powers) {
            let expected = value.to_string();
            row.begin(1).unwrap();
            write(&mut row, value).unwrap();
            let frame = row.frame().unwrap();
            assert_eq!(&frame[7..11], &(expected.len() as i32).to_be_bytes());
            assert_eq!(&frame[11..], expected.as_bytes());
            let owned = crate::codec::encode_value(
                PgType::Int8, Format::Text, &Value::I64(value), &SessionEnvironment::default(),
            ).unwrap();
            assert_eq!(owned, expected.as_bytes());
        }
        row.begin(2).unwrap();
        row.cell(&[0; 16]).unwrap();
        let before = row.bytes.len();
        assert!(write(&mut row, -10).unwrap_err().is_memory_exhausted());
        assert_eq!(row.bytes.len(), before);
        write(&mut row, 0).unwrap();
        assert_eq!(&row.frame().unwrap()[before..], &[0, 0, 0, 1, b'0']);
    }

    #[test]
    fn bytea_text_fits_one_growth_and_refuses_a_larger_field_before_its_prefix() {
        let bytes: Vec<_> = (0..=u8::MAX).cycle().take(512).collect();
        let expected = format!("\\x{}", bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>());
        let memory = MemoryBudget::new(1400);
        let mut row = DataRow::new(&memory).unwrap();
        row.begin(1).unwrap();
        row.primitive(PrimitivePayload::Hex(&bytes)).unwrap();
        let frame = row.frame().unwrap();
        assert_eq!(&frame[7..11], &(expected.len() as i32).to_be_bytes());
        assert_eq!(&frame[11..], expected.as_bytes());
        let address = row.bytes.as_ptr();
        row.begin(1).unwrap();
        let before = row.bytes.len();
        assert!(row.primitive(PrimitivePayload::Hex(&[0; 1024])).unwrap_err().is_memory_exhausted());
        assert_eq!(row.bytes.len(), before);
        row.primitive(PrimitivePayload::Hex(b"")).unwrap();
        assert_eq!(&row.frame().unwrap()[7..], b"\0\0\0\x02\\x");
        assert_eq!(row.bytes.as_ptr(), address);
        let value = Value::Binary(bytes);
        let owned = crate::codec::encode_value(PgType::Bytes, Format::Text, &value, &SessionEnvironment::default()).unwrap();
        assert_eq!(owned, expected.as_bytes());
    }

    #[test]
    fn shorter_rows_reuse_the_whole_charge_and_omit_the_previous_tail() {
        let memory = MemoryBudget::new(4096);
        let mut row = DataRow::new(&memory).unwrap();
        row.begin(1).unwrap();
        row.cell(&[7; 512]).unwrap();
        assert_eq!(row.frame().unwrap().len(), 523);
        let allocation = row.bytes.as_ptr();
        assert_eq!(memory.used_bytes(), row.bytes.capacity() + 256);
        let held = memory.reserve(memory.available_bytes()).unwrap();

        row.begin(2).unwrap();
        row.null_cell().unwrap();
        row.cell(b"").unwrap();
        assert_eq!(row.frame().unwrap(), b"D\0\0\0\x0e\0\x02\xff\xff\xff\xff\0\0\0\0");
        assert_eq!(row.bytes.as_ptr(), allocation);
        row.begin(1).unwrap();
        assert!(row.cell(&[0; 1024]).unwrap_err().is_memory_exhausted());
        row.begin(0).unwrap();
        assert_eq!(row.frame().unwrap(), b"D\0\0\0\x06\0\0");
        assert_eq!(row.bytes.as_ptr(), allocation);
        drop(held);
        drop(row);
        assert_eq!(memory.used_bytes(), 0);
    }
}
