//! The digest that ties a page of a native query to the pages before it.
//!
//! A page after the first runs the statement again and passes over the rows that were sent. Without a total order a
//! statement may answer in another order: the files, the free memory and the row counts it plans by may have changed. So the
//! continuation seals this digest, and the next page sends a row only if the rows it passed over have the same one. All
//! the pages together are then the answer of the last run (`verification/verus/native_page_cut`).

use arrow_array::RecordBatch;
use rtdb_columnar::ColumnReader;
use rtdb_value::{error::Result, identity::Identity, logical::LogicalType};
use sha2::{Digest, Sha256};

/// The rows that went by, in their order, however they were cut into batches.
///
/// Each cell counts by the bytes that identify its value (`rtdb_value::identity`), so two rows that SQL calls equal and a
/// client can tell apart, as 0.0 and -0.0, count as two. No short hash stands between a cell and the digest.
#[derive(Default)]
pub(super) struct SentRows(Sha256);

impl SentRows {
    pub(super) fn pass(&mut self, batch: &RecordBatch) -> Result<()> {
        let schema = batch.schema_ref();
        let readers = schema.fields().iter().map(|field| ColumnReader::new(field)).collect::<Result<Vec<_>>>()?;
        for row in 0..batch.num_rows() {
            let mut cells = Identity::new();
            for (reader, column) in readers.iter().zip(batch.columns()) {
                // A column of the bottom type holds no value to tell rows apart.
                if matches!(reader.logical(), LogicalType::Nothing) { continue; }
                reader.read(column.as_ref(), row)?.identify(&mut cells);
            }
            self.0.update(cells.into_bytes());
        }
        Ok(())
    }

    pub(super) fn digest(&self) -> [u8; 32] { self.0.clone().finalize().into() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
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

    /// A page that sent 0.0 and passed over -0.0 on the next run would send 0.0 twice and -0.0 never.
    #[test]
    fn the_digest_tells_the_two_zeros_apart() {
        let zero = |value| RecordBatch::try_from_iter([("x", Arc::new(Float64Array::from(vec![value])) as ArrayRef)]).unwrap();
        assert_ne!(digest(&[zero(0.0)]), digest(&[zero(-0.0)]));
        assert_eq!(digest(&[zero(f64::NAN)]), digest(&[zero(f64::NAN)]));
    }
}
