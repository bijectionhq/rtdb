use std::{collections::BTreeSet, sync::Arc};

use rtdb_catalog::{Admission, Limits, UnpublishedBudget};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_value::labels::Visibility;
use crate::snapshot::ReadBasis;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{labels::LabelScope, error::{Anomaly, Result}, coord::Cut as Basis}, rtdb_budget::memory::MemoryBudget};

use crate::HeadState;
use rtdb_value::timestamp::Timestamp;

#[path = "read_demand_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_demand_step;
use read_demand_step as step;
use super::{ReadKey, ReadSet, prefetch, projected_basis, surviving_data_time};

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
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, cut: Cut,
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
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, projected: Basis,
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

fn search_bounds(projected: Basis, current: Basis) -> Result<(u64, u64)> {
    if !step::same_scope(u128::from_be_bytes(projected.database_id()), u128::from_be_bytes(current.database_id())) {
        return Err(Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The basis belongs to another read scope"));
    }
    Ok((projected.position(), current.position()))
}

/// Finds the last cut whose number is at most `projected`. Numbers rise with position, so this bisects. They rise by one,
/// except at the record of a restore: a number between the last one before the record and the record itself is one that the
/// restore took back.
pub async fn scoped_cut(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &LabelScope, projected: Basis,
) -> Result<ScopedCut> {
    let current = head.cut();
    let (requested, latest) = search_bounds(projected, current.basis)?;
    let at = |position: u64| async move {
        let basis = Basis::new(current.basis.database_id(), position);
        let time = surviving_data_time(head, storage, basis.version()).await?;
        let system_time = step::retained(time.map(|at| at.0), position, latest)
            .map(Timestamp)
            .ok_or_else(|| Anomaly::from_code(crate::errors::BASIS_UNRETAINED, "The requested cut is no longer retained"))?;
        let cut = Cut { basis, system_time };
        Ok::<_, Anomaly>((cut, projected_basis(head, storage, memory, cut, scope).await?))
    };
    if step::ahead(requested, at(latest).await?.1) { return Err(basis_ahead()); }
    let (mut low, mut high) = (0, latest);
    while low < high {
        let middle = step::probe(low, high);
        let accepted = step::at_most(at(middle).await?.1, requested);
        (low, high) = step::narrow(low, high, middle, accepted);
    }
    let (cut, number) = at(low).await?;
    if step::undone(number, requested) { return Ok(ScopedCut::Undone(cut)); }
    match head.undone_cap(low) {
        Some(cap) => Ok(ScopedCut::At(at(cap).await?.0)),
        None => Ok(ScopedCut::At(cut)),
    }
}

pub fn basis_ahead() -> Anomaly {
    Anomaly::from_code(crate::errors::BASIS_AHEAD, "The requested basis has not applied")
}

pub fn visible_to_labels(visibility: Option<&Visibility>, event: &StoredEvent, labels: &LabelScope) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    let label = visibility.and_then(|visibility| visibility.label(cells));
    step::readable(label.map(|label| labels.read.contains(label)))
}
