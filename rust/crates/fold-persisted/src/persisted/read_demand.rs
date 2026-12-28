use std::{collections::BTreeSet, sync::Arc};

use rtdb_catalog::{Admission, Limits, UnpublishedBudget};
use rtdb_format::event::StoredEvent;
use rtdb_storage_encoding::coord::TimedCut as Cut;
use rtdb_domain::scope::ScopeTagColumn;
use crate::snapshot::ReadBasis;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::coord::Cut as Basis, rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::MemoryBudget};

use crate::HeadState;
use super::{ReadKey, ReadSet, prefetch, projected_basis, surviving_data_time};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod image;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod search;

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

/// The projected basis `scope` sees at `cut`.
pub async fn projected(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, cut: Cut,
) -> Result<Basis> {
    Ok(Basis::new(cut.basis.database_id(), projected_basis(head, storage, memory, cut, scope).await?))
}

/// Where a projected basis lies on the line.
pub enum ScopedCut {
    /// The last cut of the current history at which the scope sees this number. It lies past every batch that the scope
    /// cannot see, and at the cap of a restore that undid the batches after it.
    At(Cut),
    /// A restore undid the batch that this number named. The cut lies in the undone interval.
    Undone(Cut),
}

/// The cut that `projected` names, for a read. Refuses a number whose batch a restore undid as a read at that batch's own
/// position is refused.
pub async fn source_cut(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, projected: Basis,
) -> Result<Cut> {
    match scoped_cut(head, storage, memory, scope, projected).await? {
        ScopedCut::At(cut) => Ok(cut),
        ScopedCut::Undone(cut) => {
            Err(head.meta.undone_in_history(cut.basis.position()).unwrap_or_else(unknown_number))
        }
    }
}

fn unknown_number() -> Anomaly {
    Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The basis names no batch of this read scope")
}

async fn scoped_probe(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, current: Cut, position: u64,
) -> Result<(Cut, u64)> {
    let basis = Basis::new(current.basis.database_id(), position);
    let retained = surviving_data_time(head, storage, basis.version()).await?;
    let system_time = search::clock(position, current.basis.position(), retained, rtdb_value::timestamp::Timestamp::MIN)
        .ok_or_else(|| Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The requested cut is no longer retained"))?;
    let cut = Cut { basis, system_time };
    Ok((cut, projected_basis(head, storage, memory, cut, scope).await?))
}

/// Finds the last cut whose number is at most `projected`. Numbers rise with position, so this bisects. They rise by one,
/// except at the record of a restore: a number between the last one before the record and the record itself is one that the
/// restore took back.
pub async fn scoped_cut(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, projected: Basis,
) -> Result<ScopedCut> {
    let current = head.cut();
    if !search::same_scope(u128::from_be_bytes(projected.database_id()), u128::from_be_bytes(current.basis.database_id())) {
        return Err(Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The basis belongs to another read scope"));
    }
    let at = |position| scoped_probe(head, storage, memory, scope, current, position);
    let target = projected.position();
    let last = current.basis.position();
    if search::ahead(target, at(last).await?.1) { return Err(basis_ahead()); }
    let (mut low, mut high) = (0, last);
    while let Some(middle) = search::probe(low, high) {
        (low, high) = search::narrow(low, high, middle, at(middle).await?.1, target);
    }
    let (cut, number) = at(low).await?;
    match search::resolve(number, target, head.undone_cap(low)) {
        search::Resolution::Gap => Ok(ScopedCut::Undone(cut)),
        search::Resolution::Cap(cap) => Ok(ScopedCut::At(at(cap).await?.0)),
        search::Resolution::Here => Ok(ScopedCut::At(cut)),
    }
}

pub fn basis_ahead() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The requested basis has not applied")
}

pub fn visible_to_labels(visibility: Option<&ScopeTagColumn>, event: &StoredEvent, labels: &ScopeGrant) -> bool {
    let membership = event.operation.document().zip(visibility)
        .and_then(|(cells, column)| column.label(cells))
        .map(|label| labels.read.contains(label));
    image::permits_image(membership)
}
