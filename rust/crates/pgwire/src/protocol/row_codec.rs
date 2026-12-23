//! PostgreSQL row and Transit value encoding, with charged storage.

use super::*;

pub(super) fn decode_transit_argument(
    name: &str,
    bytes: &[u8],
    memory: &Arc<MemoryBudget>,
) -> Result<(arrow_schema::Field, arrow_array::ArrayRef, Arc<rtdb_budget::memory::MemoryReservation>)> {
    let bound = bytes
        .len()
        .checked_mul(64)
        .and_then(|n| n.checked_add(8192))
        .ok_or_else(|| protocol("Transit parameter exceeds addressable memory"))?;
    let _scratch = memory.reserve(bound)?;
    let value = rtdb_xtdb_wire::TransitCodec::decode_json(bytes)
        .map_err(rtdb_xtdb_wire::TransitRefusal::into_anomaly)?;
    let logical = value.logical_type();
    let field = rtdb_columnar::to_field(name, &logical)?;
    let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value))?;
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
        rtdb_xtdb_wire::write_arrow_json(&mut payload, cell)?;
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
    pub(super) bytes: Vec<u8>,
    reservation: Arc<MemoryReservation>,
}

impl DataRow {
    pub(super) fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { bytes: Vec::new(), reservation: memory.reserve(256)? })
    }

    pub(super) fn reserve(&mut self, additional: usize) -> Result<()> {
        let overflow = || protocol("Result row allocation overflow");
        let needed = self.bytes.len().checked_add(additional).ok_or_else(overflow)?;
        let current = self.bytes.capacity();
        if current >= needed { return Ok(()); }
        let maximum = current.checked_mul(2).ok_or_else(overflow)?.max(needed).max(32);
        let lease = Arc::get_mut(&mut self.reservation)
            .ok_or_else(|| protocol("A result row's charge is shared"))?;
        lease.grow_to(maximum.checked_add(current).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?)?;
        self.bytes.try_reserve_exact(maximum - self.bytes.len()).map_err(|_| overflow())?;
        lease.shrink_to(self.bytes.capacity().checked_add(256).ok_or_else(overflow)?)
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
