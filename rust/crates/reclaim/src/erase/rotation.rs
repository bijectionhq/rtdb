use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;
use std::collections::{BTreeMap, BTreeSet};
use rtdb_value::id::{Iid, TableRef};
use super::{PublicationDecision, classify_publication};
use super::state::{Erase, ErasureState, key_name};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Rotation {
    pub(super) cut: u64,
    pub(super) generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableCoverage<'a> {
    pub table: &'a TableRef,
    pub first_position: u64,
    pub iid_range: Option<(Iid, Iid)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Summary<'a> {
    Opaque,
    Known(&'a [TableCoverage<'a>]),
}

pub fn tainted(summary: Summary<'_>, erase: &Erase) -> bool {
    match summary {
        Summary::Opaque => true,
        Summary::Known(tables) => tables.iter().any(|coverage| {
            coverage.first_position < erase.bound
                && erase.scope.iids(coverage.table).is_some_and(|iids| {
                    if let Some((lo, hi)) = coverage.iid_range.filter(|(lo, hi)| lo <= hi) {
                        iids.range(lo..=hi).next().is_some()
                    } else {
                        !iids.is_empty()
                    }
                })
        }),
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RotationPlan<N> {
    generation: u64,
    armed: BTreeSet<u64>,
    rewrite: BTreeSet<N>,
    rewrap: BTreeSet<N>,
}

impl<N> RotationPlan<N> {
    pub fn key_generation(&self) -> u64 {
        self.generation
    }

    pub fn rewrite(&self) -> &BTreeSet<N> {
        &self.rewrite
    }

    pub fn rewrap(&self) -> &BTreeSet<N> {
        &self.rewrap
    }
}

pub fn plan_rotation<N: Clone + Ord>(
    state: &ErasureState,
    live: &BTreeMap<N, Summary<'_>>,
) -> Option<RotationPlan<N>> {
    let armed: BTreeSet<_> = state
        .armed
        .values()
        .filter(|arm| arm.rotation.is_none())
        .map(|arm| arm.erase.at)
        .collect();
    if armed.is_empty() {
        return None;
    }
    let (rewrite, rewrap) = live.keys().cloned().partition(|unit| {
        armed
            .iter()
            .any(|at| tainted(live[unit], &state.armed[at].erase))
    });
    Some(RotationPlan {
        generation: state.current,
        armed,
        rewrite,
        rewrap,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ManifestEntry<'a> {
    pub wrapped_under: u64,
    pub summary: Summary<'a>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublishRefusal<'a, N> {
    Tainted(&'a N),
    Uncovered(&'a N),
    StaleGeneration(&'a N),
    StalePlan,
}

pub type PublishRotation<'a, N> = (&'a RotationPlan<N>, &'a BTreeMap<N, BTreeSet<N>>);

pub fn admit_publish<'a, N: Ord>(
    state: &ErasureState,
    manifest: &'a BTreeMap<N, ManifestEntry<'_>>,
    rotation: Option<PublishRotation<'a, N>>,
) -> Result<(), PublishRefusal<'a, N>> {
    for (unit, entry) in manifest {
        let dirty = state
            .armed
            .values()
            .any(|arm| tainted(entry.summary, &arm.erase));
        match classify_publication(state.current, entry.wrapped_under, dirty) {
            PublicationDecision::Admissible => (),
            PublicationDecision::Stale => return Err(PublishRefusal::StaleGeneration(unit)),
            PublicationDecision::Tainted => return Err(PublishRefusal::Tainted(unit)),
        }
    }
    if let Some((plan, replacements)) = rotation {
        if plan.generation != state.current
            || state
                .armed
                .values()
                .filter(|arm| arm.rotation.is_none())
                .map(|arm| arm.erase.at)
                .ne(plan.armed.iter().copied())
        {
            return Err(PublishRefusal::StalePlan);
        }
        for unit in &plan.rewrap {
            if manifest
                .get(unit)
                .is_none_or(|entry| entry.wrapped_under != plan.generation)
            {
                return Err(PublishRefusal::Uncovered(unit));
            }
        }
        for unit in &plan.rewrite {
            if manifest.contains_key(unit)
                || replacements.get(unit).is_none_or(|outputs| {
                    outputs.iter().any(|output| {
                        manifest
                            .get(output)
                            .is_none_or(|entry| entry.wrapped_under != plan.generation)
                    })
                })
            {
                return Err(PublishRefusal::Uncovered(unit));
            }
        }
    }
    Ok(())
}

pub(super) fn record_rotation<'a, N: Ord>(
    state: &ErasureState,
    applied_cut: u64,
    manifest: &'a BTreeMap<N, ManifestEntry<'_>>,
    plan: &'a RotationPlan<N>,
    replacements: &'a BTreeMap<N, BTreeSet<N>>,
) -> Result<ErasureState, PublishRefusal<'a, N>> {
    admit_publish(state, manifest, Some((plan, replacements)))?;
    if plan.armed.last().is_some_and(|at| *at > applied_cut) {
        return Err(PublishRefusal::StalePlan);
    }
    let mut next = state.clone();
    for at in &plan.armed {
        if let Some(arm) = next.armed.get_mut(at) {
            arm.rotation = Some(Rotation {
                cut: applied_cut,
                generation: plan.generation,
            });
        }
    }
    Ok(next)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RotationReadback {
    pub database_id: HistoryDatabaseId,
    pub through: u64,
    pub generation: u64,
    pub manifest: rtdb_budget::kernel::Name,
    pub manifest_digest: rtdb_budget::kernel::Digest,
}

pub fn record_applied_rotation<'a>(
    state: &ErasureState,
    ledger: &crate::State,
    edges: &dyn crate::Edges,
    readback: RotationReadback,
    manifest: &'a BTreeMap<rtdb_budget::kernel::Name, ManifestEntry<'_>>,
    plan: &'a RotationPlan<rtdb_budget::kernel::Name>,
    replacements: &'a BTreeMap<rtdb_budget::kernel::Name, BTreeSet<rtdb_budget::kernel::Name>>,
) -> Result<ErasureState, PublishRefusal<'a, rtdb_budget::kernel::Name>> {
    use {crate::{Cuts, Owner}, rtdb_budget::kernel::Name};

    if state.identity != ledger.database()
        || state.identity != readback.database_id
        || plan.generation != readback.generation
        || ledger.head() < readback.through
        || !matches!(readback.manifest, Name::Obj(..))
        || ledger
            .allocations
            .get(&readback.manifest)
            .and_then(|entry| entry.digest)
            != Some(readback.manifest_digest)
    {
        return Err(PublishRefusal::StalePlan);
    }
    let generation = key_name(ledger.database(), readback.generation);
    let retained = ledger.roots().any(|(_, root)| {
        if !matches!(root.owner, Owner::Recovery(_))
            || root.target.cuts != Some(Cuts::point(readback.through))
        {
            return false;
        }
        let closure = crate::graph::reach_target(ledger, edges, &root.target);
        closure.known() && closure.contains(&readback.manifest) && closure.contains(&generation)
    });
    if !retained {
        return Err(PublishRefusal::StalePlan);
    }
    record_rotation(state, readback.through, manifest, plan, replacements)
}

pub fn retirement_deadline(deadline: rtdb_budget::kernel::EraseBy) -> Option<rtdb_value::timestamp::Timestamp> {
    use {rtdb_value::timestamp::Timestamp, rtdb_budget::kernel::EraseBy};

    match deadline {
        EraseBy::Passed => Some(Timestamp::MIN),
        EraseBy::Due(deadline) => Some(deadline),
        EraseBy::Unknown => None,
    }
}
