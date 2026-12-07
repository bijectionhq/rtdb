use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;
use std::collections::BTreeSet;
use super::{inherited_bound, should_withhold};
use super::state::{Erase, ErasureState, Scope, key_name};
use super::arm::CommittedErase;
use super::clip::{EraseProgressError, key_generations};
use super::disposal::live_fork_coverages;

#[derive(Clone, Copy, Debug)]
pub struct TimedErase<'a> {
    pub erase: &'a Erase,
    pub due_micros: i64,
}

pub fn withheld(
    armed: &[TimedErase<'_>],
    inherited: &[InheritedErase],
    cut: u64,
    applied: u64,
    now_micros: i64,
    mut meets: impl FnMut(&Scope) -> bool,
) -> Option<u64> {
    for arm in armed {
        if should_withhold(
            cut,
            applied,
            arm.erase.at,
            now_micros,
            arm.due_micros,
            false,
        ) && meets(&arm.erase.scope)
        {
            return Some(arm.erase.at);
        }
    }
    for arm in inherited {
        if should_withhold(
            cut,
            applied,
            arm.op.origin.position,
            now_micros,
            arm.due_micros,
            true,
        ) && meets(&arm.op.scope)
        {
            return Some(arm.op.origin.position);
        }
    }
    None
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InheritedOp {
    pub origin: CommittedErase,
    pub scope: Scope,
    pub bound: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InheritedErase {
    pub op: InheritedOp,
    pub due_micros: i64,
}

pub fn inherited_for(
    erase: &Erase,
    origin: CommittedErase,
    due_micros: i64,
    fork_at: u64,
    meets_prefix: impl FnOnce(&Scope, u64) -> bool,
) -> Option<InheritedErase> {
    let bound = inherited_bound(erase.bound, fork_at);
    (origin.position == erase.at && meets_prefix(&erase.scope, bound)).then(|| InheritedErase {
        op: InheritedOp {
            origin,
            scope: erase.scope.clone(),
            bound,
        },
        due_micros,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppendRefusal<'a> {
    PendingInherited(&'a InheritedOp),
    UnexpectedInherited,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChangedInheritedErase(pub CommittedErase);

pub fn pull_inherited(
    state: &ErasureState,
    observed: impl IntoIterator<Item = InheritedErase>,
    already_committed: &BTreeSet<CommittedErase>,
) -> Result<ErasureState, ChangedInheritedErase> {
    let mut next = state.clone();
    next.inherited
        .retain(|pending| !already_committed.contains(&pending.op.origin));
    for observed in observed {
        let origin = observed.op.origin;
        if origin.database_id == state.identity || observed.op.bound > origin.position {
            return Err(ChangedInheritedErase(origin));
        }
        let same_coordinate = |other: CommittedErase| {
            other.database_id == origin.database_id && other.position == origin.position
        };
        if already_committed.contains(&origin) {
            continue;
        }
        if already_committed.iter().copied().any(same_coordinate) {
            return Err(ChangedInheritedErase(origin));
        }
        if let Some(pending) = next
            .inherited
            .iter_mut()
            .find(|item| same_coordinate(item.op.origin))
        {
            if observed.op != pending.op {
                return Err(ChangedInheritedErase(origin));
            }
            pending.due_micros = pending.due_micros.max(observed.due_micros);
        } else {
            next.inherited.push(observed);
        }
    }
    Ok(next)
}

pub fn admit_append<'a>(
    pending: &'a [InheritedErase],
    inherited: Option<&InheritedOp>,
) -> Result<(), AppendRefusal<'a>> {
    match (pending.first(), inherited) {
        (None, None) => Ok(()),
        (None, Some(_)) => Err(AppendRefusal::UnexpectedInherited),
        (Some(first), Some(op)) if first.op == *op => Ok(()),
        (Some(first), _) => Err(AppendRefusal::PendingInherited(&first.op)),
    }
}

pub fn fork_domain<DatabaseId: Ord>(
    source: DatabaseId,
    databases: impl IntoIterator<Item = DatabaseId>,
    reaches_scope: impl FnMut(&DatabaseId) -> bool,
) -> BTreeSet<DatabaseId> {
    databases
        .into_iter()
        .filter(reaches_scope)
        .chain(std::iter::once(source))
        .collect()
}

pub fn fork_domain_in_ledger(
    state: &ErasureState,
    ledger: &crate::State,
    edges: &dyn crate::Edges,
) -> Result<BTreeSet<HistoryDatabaseId>, EraseProgressError> {
    if state.identity != ledger.database() {
        return Err(EraseProgressError::InconsistentKeyScope);
    }
    let forks = live_fork_coverages(ledger, edges)?;
    Ok(forks
        .into_iter()
        .filter(|(_, closure)| {
            key_generations(ledger).any(|(generation, _)| {
                closure.contains(key_name(ledger.database(), generation))
            })
        })
        .map(|(database_id, _)| database_id)
        .chain([state.identity])
        .collect())
}

pub fn needs_masking(newest_entry: Option<u64>, masked_through: Option<u64>) -> bool {
    newest_entry > masked_through
}
