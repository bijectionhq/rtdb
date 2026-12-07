use std::collections::{BTreeMap, BTreeSet};
use rtdb_budget::kernel::KeyName;
use super::state::{ErasureState, key_name};

pub fn clip_cut(state: &ErasureState, erase_at: u64, now_micros: i64) -> Option<u64> {
    let arm = state.armed.get(&erase_at)?;
    let due = arm.deadline.acknowledged_at()?;
    if now_micros < due {
        return None;
    }
    arm.rotation()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClipRoot<R> {
    pub root: R,
    pub reaches_pre_rotation: bool,
    pub fork_cut: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClipOp<R> {
    Clip {
        root: R,
        before: u64,
        erased_at: u64,
    },
    RetargetFork {
        root: R,
        rotation: u64,
        inherited_through: u64,
    },
    EndDisposed(R),
}

pub fn clip_plan<R>(
    state: &ErasureState,
    erase_at: u64,
    now_micros: i64,
    live_roots: impl IntoIterator<Item = ClipRoot<R>>,
) -> Option<Vec<ClipOp<R>>> {
    let rotation = clip_cut(state, erase_at, now_micros)?;
    Some(
        live_roots
            .into_iter()
            .filter(|root| root.reaches_pre_rotation)
            .map(|root| match root.fork_cut {
                Some(inherited_through) => ClipOp::RetargetFork {
                    root: root.root,
                    rotation,
                    inherited_through,
                },
                None => ClipOp::Clip {
                    root: root.root,
                    before: rotation,
                    erased_at: erase_at,
                },
            })
            .collect(),
    )
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ClippedErase {
    pub(super) scoped_generations: BTreeSet<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EraseProgressError {
    ClipPending,
    InconsistentKeyScope,
    ReceiptMismatch,
    ForkNeedsRetarget(crate::RootId),
    DirtyRetarget(crate::RootId),
    UnknownForkCoverage(crate::RootId),
    UnknownIntakeCoverage,
    Reclaim(crate::Refusal),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForkRetarget {
    pub replacement: crate::RootId,
    pub target: crate::Target,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EraseClip {
    pub at: u64,
    pub now_micros: i64,
}

/// The fork targets restrict the authenticated rotation checkpoint to each captured prefix.
/// Every possible wrap of erased material is under a generation that preceded the arm.
pub fn clip_in_ledger(
    installed: crate::Installed<'_>,
    state: &ErasureState,
    edges: &dyn crate::Edges,
    plan: EraseClip,
    fork_targets: &BTreeMap<crate::RootId, ForkRetarget>,
) -> Result<(crate::State, ErasureState), EraseProgressError> {
    use {rtdb_budget::kernel::Name, crate::{Owner, Reason}};

    let ledger = installed.state;
    let rotation =
        clip_cut(state, plan.at, plan.now_micros).ok_or(EraseProgressError::ClipPending)?;
    let arm = &state.armed[&plan.at];
    let scoped_generations: BTreeSet<_> = predecessor_generations(ledger, arm.to).collect();
    if state.identity != ledger.database() || !scoped_generations.contains(&arm.from) {
        return Err(EraseProgressError::InconsistentKeyScope);
    }
    let epoch = ledger.epoch().ok_or(EraseProgressError::ClipPending)?;
    let reaches_scoped = |closure: &crate::Reach| {
        scoped_generations
            .iter()
            .any(|&generation| closure.contains(key_name(ledger.database(), generation)))
    };
    let mut next = ledger.clone();
    for (root_id, root) in ledger.roots() {
        let closure = crate::graph::reach_target(ledger, edges, &root.target);
        let reaches_keys = reaches_scoped(&closure);
        let old_cut = root.target.cuts.is_some_and(|cuts| cuts.first() < rotation)
            || root
                .target
                .names
                .iter()
                .any(|name| matches!(name, Name::Cut(cut) if cut.through.0 < rotation));
        if matches!(root.owner, Owner::Fork(_)) && (old_cut || reaches_keys) {
            let replacement = fork_targets
                .get(&root_id)
                .ok_or(EraseProgressError::ForkNeedsRetarget(root_id))?;
            let closure = crate::graph::reach_target(ledger, edges, &replacement.target);
            if replacement.target.cuts.is_none_or(|cuts| {
                cuts.first() < rotation.max(ledger.cut_floor())
                    || cuts.last() != Some(cuts.first())
            }) || !closure.known()
                || reaches_scoped(&closure)
            {
                return Err(EraseProgressError::DirtyRetarget(root_id));
            }
            next = crate::retain(
                next.require_installed(epoch)
                    .map_err(EraseProgressError::Reclaim)?,
                edges,
                root.owner,
                replacement.replacement,
                replacement.target.clone(),
            )
            .map_err(EraseProgressError::Reclaim)?;
            next = crate::release(&next, root_id, Reason::Erased(plan.at))
                .map_err(EraseProgressError::Reclaim)?;
        } else if reaches_keys {
            next = crate::release(&next, root_id, Reason::Erased(plan.at))
                .map_err(EraseProgressError::Reclaim)?;
        }
    }
    next = crate::clip(
        next.require_installed(epoch)
            .map_err(EraseProgressError::Reclaim)?,
        rotation,
        plan.at,
    )
    .map_err(EraseProgressError::Reclaim)?;
    let erasure = record_clip(
        state,
        &next,
        plan.at,
        plan.now_micros,
        scoped_generations.clone(),
    )?;
    for generation in scoped_generations {
        let name = key_name(next.database(), generation);
        let producer = next.allocations[&name].producer;
        next = crate::release_allocation(&next, producer, &name)
            .map_err(EraseProgressError::Reclaim)?;
    }
    Ok((next, erasure))
}

pub struct ClippedLedger<'a> {
    original: &'a crate::State,
    next: crate::State,
}

impl ClippedLedger<'_> {
    pub fn for_snapshot(self, snapshot: &crate::State) -> Option<crate::State> {
        std::ptr::eq(self.original, snapshot).then_some(self.next)
    }
}

pub fn clip_for_commit<'a>(
    installed: crate::Installed<'a>,
    state: &ErasureState,
    edges: &dyn crate::Edges,
    plan: EraseClip,
    forks: &BTreeMap<crate::RootId, ForkRetarget>,
) -> Result<(ClippedLedger<'a>, ErasureState), EraseProgressError> {
    let original = installed.state;
    let (next, erase) = clip_in_ledger(installed, state, edges, plan, forks)?;
    Ok((ClippedLedger { original, next }, erase))
}
pub(super) fn record_clip(
    state: &ErasureState,
    ledger: &crate::State,
    at: u64,
    now_micros: i64,
    scoped_generations: BTreeSet<u64>,
) -> Result<ErasureState, EraseProgressError> {
    let rotation = clip_cut(state, at, now_micros).ok_or(EraseProgressError::ClipPending)?;
    if ledger.cut_floor() < rotation
        || !ledger.roots().any(|(_, root)| {
            matches!(root.owner, crate::Owner::Recovery(_))
                && root
                    .target
                    .cuts
                    .is_some_and(|cuts| cuts.first() >= rotation)
        })
    {
        return Err(EraseProgressError::ClipPending);
    }
    let mut next = state.clone();
    let arm = next
        .armed
        .get_mut(&at)
        .ok_or(EraseProgressError::ClipPending)?;
    let scope = ClippedErase { scoped_generations };
    match &arm.clip {
        Some(prior) if prior != &scope => return Err(EraseProgressError::InconsistentKeyScope),
        Some(_) => (),
        None => arm.clip = Some(scope),
    }
    Ok(next)
}

pub fn key_generations(
    ledger: &crate::State,
) -> impl Iterator<Item = (u64, crate::AllocationStatus)> + '_ {
    ledger
        .allocations
        .iter()
        .filter_map(|(name, allocation)| match name {
            rtdb_budget::kernel::Name::Key(key) if key.domain == ledger.database() => {
                Some((key.generation, allocation.status))
            }
            _ => None,
        })
}

pub(super) fn predecessor_generations(
    ledger: &crate::State,
    successor: u64,
) -> impl Iterator<Item = u64> + '_ {
    let domain = ledger.database();
    ledger
        .allocations
        .range(key_name(domain, 0)..key_name(domain, successor))
        .filter_map(|(name, _)| match name {
            rtdb_budget::kernel::Name::Key(key) => Some(key.generation),
            _ => None,
        })
}

/// The collector still checks each candidate against the current rooted graph.
pub fn clipped_key_candidates(
    state: &ErasureState,
    ledger: &crate::State,
) -> BTreeSet<rtdb_budget::kernel::Name> {
    if state.identity != ledger.database() {
        return BTreeSet::new();
    }
    state
        .armed
        .values()
        .filter_map(|arm| arm.clip.as_ref())
        .flat_map(|clip| clip.scoped_generations.iter())
        .map(|&generation| key_name(ledger.database(), generation))
        .filter(|key| !ledger.is_settled(key))
        .collect()
}

pub fn backup_erased(
    in_domain: bool,
    cut: u64,
    erase_at: u64,
    bound_reached: bool,
    clipped: bool,
) -> bool {
    in_domain && cut < erase_at && (bound_reached || clipped)
}

/// Pass D's series-condemnation grant, constructed only from a `Gone` disposal verdict
/// (Pass L X13-g'').
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CondemnedSeries {
    database: rtdb_budget::kernel::DatabaseId,
}

impl CondemnedSeries {
    pub fn from_gone(database: rtdb_budget::kernel::DatabaseId) -> Self {
        Self { database }
    }

    pub fn database(&self) -> rtdb_budget::kernel::DatabaseId {
        self.database
    }
}

impl rtdb_budget::kernel::RetirementGrant for CondemnedSeries {
    fn condemned_series(&self) -> rtdb_budget::kernel::DatabaseId {
        self.database
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CondemnedKey {
    grant: crate::Grant,
    domain: rtdb_budget::kernel::DatabaseId,
    generation: u64,
}

impl rtdb_budget::kernel::RetirementGrant for CondemnedKey {
    fn condemned_series(&self) -> rtdb_budget::kernel::DatabaseId {
        self.domain
    }
}

impl CondemnedKey {
    pub fn from_committed(
        state: &crate::State,
        grant: crate::Grant,
    ) -> Result<Self, crate::Refusal> {
        let &rtdb_budget::kernel::Name::Key(KeyName { domain, generation }) = grant.name() else {
            return Err(crate::Refusal::InvalidGrant);
        };
        if state.retry_grant(grant.name()).as_ref() != Some(&grant) {
            return Err(crate::Refusal::InvalidGrant);
        }
        Ok(Self {
            grant,
            domain,
            generation,
        })
    }

    pub fn grant(&self) -> &crate::Grant {
        &self.grant
    }
    pub fn domain(&self) -> rtdb_budget::kernel::DatabaseId {
        self.domain
    }
    pub fn generation(&self) -> u64 {
        self.generation
    }
}
