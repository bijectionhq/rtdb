use std::{collections::BTreeSet, sync::Arc};

use crate::catalog::{Admission, Limits, UnpublishedBudget};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::coord::TimedCut as Cut;
use crate::meta::{Visibility};
use crate::snapshot::ReadBasis;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{labels::LabelScope, error::{Anomaly, AnomalyCategory, BusyKind, Kind, Result}, coord::Cut as Basis}, rtdb_budget::memory::MemoryBudget};

use super::{ReadKey, ReadSet, batch_time, prefetch, projected_basis};

/// A serving read is not an admitted batch, so it does not draw on the writer's `U`.
/// It takes a budget of its own, sized to the read: past `bytes` the read refuses `Overloaded` before it returns.
pub fn read_admission(bytes: u64) -> Result<Admission> {
    UnpublishedBudget::new(Limits { unpublished_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)
}

pub async fn read_with_limit(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, at: Cut, bytes: u64,
) -> Result<ReadSet> {
    prefetch(head, storage, keys, at, &mut read_admission(bytes)?).await
}

/// The projected basis `scope` sees at `cut`.
pub async fn projected(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, cut: Cut,
) -> Result<Basis> {
    Ok(Basis::new(cut.basis.database_id(), projected_basis(head, storage, memory, cut, scope).await?))
}

/// The last raw cut at which `scope` sees exactly `projected` batches, so that a projected cursor stands past every
/// batch it cannot see, a restore's cap included. Projection rises with position, so this bisects.
pub async fn source_cut(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, projected: Basis,
) -> Result<Cut> {
    let current = head.cut();
    if projected.database_id() != current.basis.database_id() {
        return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another read scope"));
    }
    let at = |position: u64| async move {
        let basis = Basis::new(current.basis.database_id(), position);
        let cut = if position == current.basis.position() { current } else { Cut { basis, system_time: batch_time(head, storage, position).await? } };
        Ok::<_, Anomaly>((cut, projected_basis(head, storage, memory, cut, scope).await?))
    };
    if at(current.basis.position()).await?.1 < projected.position() { return Err(basis_ahead()); }
    let (mut low, mut high) = (0, current.basis.position());
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if at(middle).await?.1 <= projected.position() { low = middle } else { high = middle - 1 }
    }
    Ok(at(low).await?.0)
}

pub fn basis_ahead() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/basis-ahead", "The requested basis has not applied")
        .with_kind(Kind::Busy(BusyKind::BasisAhead))
}

pub fn visible_to_labels(visibility: Option<&Visibility>, event: &StoredEvent, labels: &LabelScope) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    visibility.and_then(|visibility| visibility.label(cells)).is_some_and(|label| labels.read.contains(label))
}
