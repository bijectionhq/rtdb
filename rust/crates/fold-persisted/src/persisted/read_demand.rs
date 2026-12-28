use std::{collections::BTreeSet, sync::Arc};

use rtdb_catalog::{Admission, Limits, UnpublishedBudget};
use rtdb_storage_encoding::coord::TimedCut as Cut;
use crate::snapshot::ReadBasis;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::error::{Anomaly, Result};
use super::{ReadKey, ReadSet, prefetch};

/// A serving read is not an admitted batch, so it does not draw on the writer's `U`.
/// It takes a budget of its own, sized to the read: past `bytes` the read refuses `Overloaded` before it returns.
pub fn read_admission(bytes: u64) -> Result<Admission> {
    UnpublishedBudget::new(Limits { unpublished_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)
}

/// The admission of the reads that an ordered record needs before it applies. It has no limit, so it refuses no size:
/// the record is in the log, and a database that refuses it never opens again.
pub fn replay_admission() -> Result<Admission> { read_admission(usize::MAX as u64) }

pub async fn read_with_limit(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, at: Cut, bytes: u64,
) -> Result<ReadSet> {
    prefetch(head, storage, keys, at, &mut read_admission(bytes)?).await
}

pub fn basis_ahead() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The requested basis has not applied")
}
