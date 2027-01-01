//! PostgreSQL row and Transit value encoding, with charged storage.

use super::*;
use bytes::{Bytes, BytesMut};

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

pub(super) fn write_cell(
    encoder: &CellEncoder<'_>,
    cell: rtdb_columnar::ArrowCell<'_>,
    memory: &Arc<MemoryBudget>,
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
    if encoder.write_cell(cell, memory, &mut payload)? {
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

    pub(super) fn cell(&mut self, bytes: &[u8]) -> Result<()> {
        let length = i32::try_from(bytes.len()).map_err(|_| protocol("Value too large"))?;
        self.reserve(bytes.len().checked_add(4).ok_or_else(|| protocol("Value too large"))?)?;
        self.bytes.extend_from_slice(&length.to_be_bytes());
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
