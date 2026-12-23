//! The digest that ties a page of a native query to the pages before it.
//!
//! A page after the first runs the statement again and passes over the rows that were sent. Without a total order a
//! statement may answer in another order: the files, the free memory and the row counts it plans by may have changed. So the
//! continuation seals this digest, and the next page sends a row only if the rows it passed over have the same one. All
//! the pages together are then the answer of the last run (`verification/verus/native_page_cut`).

use arrow_array::RecordBatch;
use rtdb_columnar::ColumnReader;
use rtdb_value::{error::Result, hash::ValueHash, logical::LogicalType};
use sha2::{Digest, Sha256};

/// The rows that went by, in their order, however they were cut into batches.
///
/// Each cell counts by its 64-bit value hash. That finds a changed order; it does not withstand made-up collisions.
#[derive(Default)]
pub(super) struct SentRows(Sha256);

impl SentRows {
    pub(super) fn pass(&mut self, batch: &RecordBatch) -> Result<()> {
        let schema = batch.schema_ref();
        let readers = schema.fields().iter().map(|field| ColumnReader::new(field)).collect::<Result<Vec<_>>>()?;
        for row in 0..batch.num_rows() {
            for (reader, column) in readers.iter().zip(batch.columns()) {
                // A column of the bottom type holds no value to tell rows apart.
                if matches!(reader.logical(), LogicalType::Nothing) { continue; }
                self.0.update(ValueHash::hash_value_64(&reader.read(column.as_ref(), row)?, 0)?.to_be_bytes());
            }
        }
        Ok(())
    }

    pub(super) fn digest(&self) -> [u8; 32] { self.0.clone().finalize().into() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use std::sync::Arc;

    fn rows(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable([
            ("id", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef, false),
            ("name", Arc::new(StringArray::from(names.to_vec())) as ArrayRef, true),
        ]).unwrap()
    }

    fn digest(batches: &[RecordBatch]) -> [u8; 32] {
        let mut sent = SentRows::default();
        for batch in batches { sent.pass(batch).unwrap(); }
        sent.digest()
    }

    #[test]
    fn the_digest_follows_the_rows_and_not_their_batches() {
        let whole = rows(&[1, 2, 3], &[Some("a"), None, Some("c")]);
        assert_eq!(digest(&[whole.clone()]), digest(&[whole.slice(0, 1), whole.slice(1, 2)]));
        assert_ne!(digest(&[whole.clone()]), digest(&[whole.slice(0, 2)]));
        assert_ne!(digest(&[whole]), digest(&[rows(&[1, 3, 2], &[Some("a"), Some("c"), None])]));
    }
}
