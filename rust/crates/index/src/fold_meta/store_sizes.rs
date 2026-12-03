use rtdb_types::Result;

use super::FoldMeta;
use crate::store::sizes::{SizeBalance, SizeBucket, SizeDelta};

impl FoldMeta {
    /// The live byte balances of the ordered store, by bucket.
    pub fn store_sizes(&self) -> impl Iterator<Item = (&SizeBucket, &SizeBalance)> {
        self.store_sizes.iter()
    }

    pub(super) fn apply_store_size(&mut self, bucket: SizeBucket, delta: SizeDelta) -> Result<()> {
        let balance = self.store_sizes.get(&bucket).copied().unwrap_or_default().apply(delta)?;
        if balance.is_empty() {
            self.store_sizes.remove(&bucket);
        } else {
            self.store_sizes.insert(bucket, balance);
        }
        Ok(())
    }
}
