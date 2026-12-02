use std::collections::{BTreeMap, BTreeSet};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{DeploymentRecord, MemberId, MemberRecord, MemberState};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementResources {
    pub memory_bytes: u64,
    pub cpu_millis_per_second: u64,
    pub replay_bytes: u64,
}

impl PlacementResources {
    pub fn add(self, demand: Self) -> Option<Self> {
        Some(Self {
            memory_bytes: self.memory_bytes.checked_add(demand.memory_bytes)?,
            cpu_millis_per_second: self.cpu_millis_per_second.checked_add(demand.cpu_millis_per_second)?,
            replay_bytes: self.replay_bytes.checked_add(demand.replay_bytes)?,
        })
    }

    #[cfg(feature = "dynamodb")]
    fn subtract(self, demand: Self) -> Option<Self> {
        Some(Self {
            memory_bytes: self.memory_bytes.checked_sub(demand.memory_bytes)?,
            cpu_millis_per_second: self.cpu_millis_per_second.checked_sub(demand.cpu_millis_per_second)?,
            replay_bytes: self.replay_bytes.checked_sub(demand.replay_bytes)?,
        })
    }

    pub fn fits(self, capacity: Self) -> bool {
        self.memory_bytes <= capacity.memory_bytes && self.cpu_millis_per_second <= capacity.cpu_millis_per_second
            && self.replay_bytes <= capacity.replay_bytes
    }

    pub fn is_positive(self) -> bool {
        self.memory_bytes > 0 && self.cpu_millis_per_second > 0 && self.replay_bytes > 0
    }

    pub fn max(self, other: Self) -> Self {
        Self {
            memory_bytes: self.memory_bytes.max(other.memory_bytes),
            cpu_millis_per_second: self.cpu_millis_per_second.max(other.cpu_millis_per_second),
            replay_bytes: self.replay_bytes.max(other.replay_bytes),
        }
    }

    fn above(self, baseline: Self) -> Self {
        Self {
            memory_bytes: self.memory_bytes.saturating_sub(baseline.memory_bytes),
            cpu_millis_per_second: self.cpu_millis_per_second.saturating_sub(baseline.cpu_millis_per_second),
            replay_bytes: self.replay_bytes.saturating_sub(baseline.replay_bytes),
        }
    }

    pub fn pressure(self, capacity: Self) -> f64 {
        (self.memory_bytes as f64 / capacity.memory_bytes as f64)
            .max(self.cpu_millis_per_second as f64 / capacity.cpu_millis_per_second as f64)
            .max(self.replay_bytes as f64 / capacity.replay_bytes as f64)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementPair {
    pub incarnation: u64,
    pub primary: MemberId,
    pub backup: MemberId,
    pub demand: PlacementResources,
}

impl PlacementPair {
    fn uses(&self, member: &MemberId) -> bool { &self.primary == member || &self.backup == member }
}

#[derive(Clone, Copy)]
struct RouteDemand<'a> {
    pair: &'a PlacementPair,
    primary_zone: &'a str,
}

impl<'a> RouteDemand<'a> {
    fn for_pair(pair: &'a PlacementPair, members: &'a BTreeMap<MemberId, MemberRecord>) -> Option<Self> {
        Some(Self { pair, primary_zone: &members.get(&pair.primary)?.availability_zone })
    }

    fn assignment(self, lost: Option<&str>) -> (&'a MemberId, PlacementResources) {
        let worker = if lost == Some(self.primary_zone) { &self.pair.backup } else { &self.pair.primary };
        (worker, self.pair.demand)
    }

    fn assignments(self, other: Self, lost: Option<&str>) -> [Option<(&'a MemberId, PlacementResources)>; 2] {
        let (worker, demand) = self.assignment(lost);
        let (other_worker, other_demand) = other.assignment(lost);
        if worker == other_worker {
            [Some((worker, demand.max(other_demand))), None]
        } else {
            [Some((worker, demand)), Some((other_worker, other_demand))]
        }
    }

    fn charge(self, previous: Option<Self>, workers: &mut BTreeMap<&'a MemberId, WorkerDemand>) -> Option<()> {
        let Some(previous) = previous else {
            workers.entry(&self.pair.primary).or_default().add_normal(self.pair.demand)?;
            workers.entry(&self.pair.backup).or_default().add_failover(self.primary_zone, self.pair.demand)?;
            return Some(());
        };
        let normal = previous.assignments(self, None);
        let zone = |worker| if worker == &self.pair.primary { self.primary_zone } else { previous.primary_zone };
        for (worker, demand) in normal.into_iter().flatten() {
            workers.entry(worker).or_default().add_normal(demand)?;
        }
        let lost_zones = std::iter::once(previous.primary_zone)
            .chain((self.primary_zone != previous.primary_zone).then_some(self.primary_zone));
        for lost in lost_zones {
            for (worker, demand) in previous.assignments(self, Some(lost)).into_iter().flatten() {
                let surviving = normal.into_iter().flatten().find(|&(current, _)| current == worker && zone(current) != lost)
                    .map_or_else(PlacementResources::default, |(_, normal)| normal);
                workers.entry(worker).or_default().add_failover(lost, demand.above(surviving))?;
            }
        }
        Some(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct WorkerDemand {
    normal: PlacementResources,
    failover: BTreeMap<String, PlacementResources>,
}

impl WorkerDemand {
    fn add_normal(&mut self, demand: PlacementResources) -> Option<()> {
        self.normal = self.normal.add(demand)?;
        Some(())
    }

    fn add_failover(&mut self, lost: &str, demand: PlacementResources) -> Option<()> {
        if demand != PlacementResources::default() {
            match self.failover.get_mut(lost) {
                Some(current) => *current = current.add(demand)?,
                None => { self.failover.insert(lost.to_owned(), demand); }
            }
        }
        Some(())
    }

    pub(crate) fn peak_demand(&self, zone: &str) -> Option<PlacementResources> {
        self.failover.iter().try_fold(self.normal, |largest, (lost, &demand)| {
            let surviving = if zone == lost { PlacementResources::default() } else { self.normal };
            Some(largest.max(surviving.add(demand)?))
        })
    }

    #[cfg(feature = "dynamodb")]
    pub(crate) fn replace(&self, previous: &Self, next: &Self) -> Option<Self> {
        let mut load = self.clone();
        load.normal = load.normal.subtract(previous.normal)?.add(next.normal)?;
        for (lost, &demand) in &previous.failover {
            let current = load.failover.get_mut(lost)?;
            *current = current.subtract(demand)?;
            if *current == PlacementResources::default() {
                load.failover.remove(lost);
            }
        }
        for (lost, &demand) in &next.failover {
            load.add_failover(lost, demand)?;
        }
        Some(load)
    }
}

#[cfg(feature = "dynamodb")]
fn route_charges<'a>(
    stable: Option<&'a PlacementPair>, pending: Option<&'a PlacementPair>, members: &'a BTreeMap<MemberId, MemberRecord>,
) -> Option<BTreeMap<&'a MemberId, WorkerDemand>> {
    let mut charges = BTreeMap::new();
    if let Some(next) = pending.or(stable) {
        let previous = match (stable, pending) {
            (Some(stable), Some(_)) => Some(RouteDemand::for_pair(stable, members)?),
            _ => None,
        };
        RouteDemand::for_pair(next, members)?.charge(previous, &mut charges)?;
    }
    Some(charges)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementTransition {
    pub deployment: String,
    pub operation: Uuid,
    pub next: PlacementPair,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(untagged, deny_unknown_fields)]
pub(crate) enum FundingPin {
    Planned { commitment: [u8; 32], intent: Vec<u8> },
    Legacy([u8; 32]),
}

impl FundingPin {
    fn new(commitment: [u8; 32], intent: Option<Vec<u8>>) -> Result<Self> {
        if commitment == [0; 32] { return Err(contended()); }
        match intent {
            Some(intent) if !intent.is_empty() && intent.len() <= 4096 => Ok(Self::Planned { commitment, intent }),
            Some(_) => Err(contended()),
            None => Ok(Self::Legacy(commitment)),
        }
    }

    pub(crate) fn commitment(&self) -> [u8; 32] {
        match self { Self::Planned { commitment, .. } | Self::Legacy(commitment) => *commitment }
    }

    pub(crate) fn intent(&self) -> Option<&[u8]> {
        match self { Self::Planned { intent, .. } => Some(intent), Self::Legacy(_) => None }
    }
}

#[cfg(feature = "dynamodb")]
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PlacementRoute {
    pub(crate) revision: u64,
    pub(crate) stable: Option<PlacementPair>,
    pub(crate) pending: Option<PlacementTransition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) funding: Option<FundingPin>,
}

#[cfg(feature = "dynamodb")]
impl PlacementRoute {
    pub(crate) fn members(&self) -> impl Iterator<Item = &MemberId> {
        self.stable.iter().chain(self.pending.iter().map(|pending| &pending.next))
            .flat_map(|pair| [&pair.primary, &pair.backup])
    }

    pub(crate) fn charges<'a>(&'a self, members: &'a BTreeMap<MemberId, MemberRecord>) -> Result<BTreeMap<&'a MemberId, WorkerDemand>> {
        route_charges(self.stable.as_ref(), self.pending.as_ref().map(|pending| &pending.next), members)
            .ok_or_else(contended)
    }

    pub(crate) fn capacity_view(
        &self, deployment: &str, default_demand: Option<PlacementResources>, workers: BTreeMap<MemberId, PlacementResources>,
        draining: BTreeSet<MemberId>,
    ) -> PlacementCapacityState {
        PlacementCapacityState {
            revision: self.revision,
            default_demand,
            workers,
            routes: self.stable.iter().map(|pair| (deployment.to_owned(), pair.clone())).collect(),
            draining,
            pending: self.pending.clone(),
            sharded: None,
            migration_demand: None,
            funding: self.funding.clone().map(|funding| (deployment.to_owned(), funding)).into_iter().collect(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementCapacityState {
    pub revision: u64,
    pub default_demand: Option<PlacementResources>,
    pub workers: BTreeMap<MemberId, PlacementResources>,
    pub routes: BTreeMap<String, PlacementPair>,
    pub draining: BTreeSet<MemberId>,
    pub pending: Option<PlacementTransition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sharded: Option<BTreeMap<String, RouteProgress>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) migration_demand: Option<PlacementResources>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) funding: BTreeMap<String, FundingPin>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RouteProgress {
    pub(crate) revision: u64,
    pub(crate) pending: Option<PlacementTransition>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CapacityChange {
    Initialize { demand: PlacementResources },
    Enroll { member: MemberId, capacity: PlacementResources },
    Drain { member: MemberId },
    ForgetWorker { member: MemberId },
    Propose { revision: u64, deployment: String, pair: PlacementPair, operation: Uuid },
    Confirm { revision: u64, epoch: u64 },
    Discard { revision: u64 },
    SettleRoute { deployment: String, revision: u64, operation: Uuid, outcome: RouteOutcome },
    Pin {
        revision: u64, deployment: String, epoch: u64, commitment: [u8; 32],
        #[serde(default, skip_serializing_if = "Option::is_none")]
        intent: Option<Vec<u8>>,
    },
    Forget { revision: u64, deployment: String },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteOutcome {
    Confirm { epoch: u64 },
    Discard,
}

impl CapacityChange {
    pub(crate) fn for_route(self, pending: Option<&PlacementTransition>) -> Result<Self> {
        match self {
            Self::SettleRoute { deployment, operation, revision, outcome } => {
                if !pending.is_some_and(|pending| pending.deployment == deployment && pending.operation == operation) {
                    return Err(contended());
                }
                Ok(match outcome {
                    RouteOutcome::Confirm { epoch } => Self::Confirm { revision, epoch },
                    RouteOutcome::Discard => Self::Discard { revision },
                })
            }
            change => Ok(change),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementAdmission {
    pub revision: u64,
    pub demand: PlacementResources,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedPlacement {
    pub revision: u64,
    pub pair: PlacementPair,
    pub funding: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funding_intent: Option<Vec<u8>>,
}

impl PlacementCapacityState {
    pub(crate) fn committed_placement(&self, deployment: &str, incarnation: u64) -> Option<CommittedPlacement> {
        if self.pending_for(deployment).is_some() { return None; }
        let pair = self.routes.get(deployment).filter(|pair| pair.incarnation == incarnation)?;
        let funding = self.funding.get(deployment);
        Some(CommittedPlacement { revision: self.route_revision(deployment), pair: pair.clone(),
            funding: funding.map(FundingPin::commitment), funding_intent: funding.and_then(FundingPin::intent).map(<[u8]>::to_vec) })
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct WarmPlacement {
    pub record: DeploymentRecord,
    pub demand: PlacementResources,
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct WarmPlacementPage {
    pub placements: Vec<WarmPlacement>,
    pub after: Option<String>,
}

impl PlacementCapacityState {
    pub(crate) fn is_unused(&self) -> bool { self.default_demand.is_none() && self.workers.is_empty() }

    pub fn uses(&self, member: &MemberId) -> bool {
        self.routes.values().any(|pair| pair.uses(member)) || self.transitions().any(|pending| pending.next.uses(member))
    }

    pub fn route_revision(&self, deployment: &str) -> u64 {
        self.sharded.as_ref().map_or(self.revision, |routes| routes.get(deployment).map_or(0, |route| route.revision))
    }

    pub fn is_sharded(&self) -> bool { self.sharded.is_some() }

    pub fn transitions(&self) -> impl Iterator<Item = &PlacementTransition> {
        self.pending.iter().chain(self.sharded.iter().flat_map(|routes| routes.values().filter_map(|route| route.pending.as_ref())))
    }

    pub fn pending_for(&self, deployment: &str) -> Option<&PlacementTransition> {
        self.sharded.as_ref().and_then(|routes| routes.get(deployment)).and_then(|route| route.pending.as_ref())
            .or_else(|| self.pending.as_ref().filter(|pending| pending.deployment == deployment))
    }

    pub fn has_application_funding(&self, deployment: &str) -> bool { self.funding.contains_key(deployment) }

    pub fn settle(&self, pending: &PlacementTransition, outcome: RouteOutcome) -> CapacityChange {
        if self.sharded.is_some() {
            return CapacityChange::SettleRoute {
                revision: self.route_revision(&pending.deployment), deployment: pending.deployment.clone(),
                operation: pending.operation, outcome,
            };
        }
        match outcome {
            RouteOutcome::Confirm { epoch } => CapacityChange::Confirm { revision: self.revision, epoch },
            RouteOutcome::Discard => CapacityChange::Discard { revision: self.revision },
        }
    }

    pub(crate) fn warm_targets(&self, deployment: &str) -> BTreeSet<MemberId> {
        self.routes.get(deployment).map(|pair| &pair.backup).into_iter()
            .chain(self.pending.iter().filter(|pending| pending.deployment == deployment).map(|pending| &pending.next.primary))
            .cloned().collect()
    }

    pub(crate) fn warm_candidates(&self, deployment: &str, incarnation: u64) -> Vec<MemberId> {
        let backup = self.routes.get(deployment).filter(|pair| pair.incarnation == incarnation)
            .map(|pair| &pair.backup);
        let warming = self.pending.as_ref().filter(|pending| {
            pending.deployment == deployment && pending.next.incarnation == incarnation
        }).map(|pending| &pending.next.primary).filter(|member| Some(*member) != backup);
        backup.into_iter().chain(warming)
            .filter(|member| !self.draining.contains(*member)).cloned().collect()
    }

    pub(crate) fn warm_demand(
        &self, record: &DeploymentRecord, member: &MemberId, members: &BTreeMap<MemberId, MemberRecord>, now: i64,
    ) -> Option<PlacementResources> {
        let holder = members.get(record.holder.as_ref()?)?;
        let worker = members.get(member)?;
        if member == &holder.id || !self.workers.contains_key(member) || self.draining.contains(member)
            || record.is_resident_idle() || record.recovery_enrollment_closed || record.serving_residences.is_none()
            || !record.may_hold_on(holder, now) || !record.may_place_on(worker, now)
            || worker.storage_namespaces != record.storage_namespaces
            || holder.engine_version != worker.engine_version
        {
            return None;
        }
        let stable = self.routes.get(&record.id).filter(|pair| pair.incarnation == record.slot_generation)?;
        self.pending.as_ref().filter(|pending| pending.deployment == record.id
            && pending.next.incarnation == record.slot_generation && &pending.next.primary == member).map(|pending| pending.next.demand)
            .or_else(|| (&stable.backup == member).then_some(stable.demand))
    }

    pub(crate) fn admission(
        &self, record: &DeploymentRecord, member: &MemberId, members: &BTreeMap<MemberId, MemberRecord>, now: i64,
    ) -> Option<PlacementAdmission> {
        self.default_demand?;
        let worker = members.get(member).filter(|worker| self.workers.contains_key(member) && record.may_place_on(worker, now))?;
        let matches_storage = |worker: &MemberRecord| record.storage_namespaces.is_none_or(|namespaces| worker.storage_namespaces == Some(namespaces));
        if !matches_storage(worker) { return None; }
        let stable = self.routes.get(&record.id).filter(|pair| pair.incarnation == record.slot_generation)?;
        let next = self.pending.as_ref().filter(|pending| pending.deployment == record.id
            && pending.next.incarnation == record.slot_generation && &pending.next.primary == member
            && (record.active_move(now).is_some_and(|move_| move_.request == pending.operation && &move_.target == member)
                || record.holder.as_ref() == Some(member)));
        let demand = if let Some(pending) = next {
            pending.next.demand
        } else if &stable.primary == member
            || (&stable.backup == member && !members.get(&stable.primary).is_some_and(|primary| {
                record.may_hold_on(primary, now) && matches_storage(primary)
            })) {
            stable.demand
        } else {
            return None;
        };
        Some(PlacementAdmission { revision: self.revision, demand })
    }

    pub fn projected_pressure(
        &self, members: &BTreeMap<MemberId, MemberRecord>, deployment: &str, proposed: &PlacementPair, retain_old: bool,
    ) -> Option<f64> {
        let mut workers = BTreeMap::<&MemberId, WorkerDemand>::new();
        for (id, pair) in self.routes.iter().map(|(id, pair)| (id.as_str(), pair))
            .filter(|(id, _)| *id != deployment).chain(std::iter::once((deployment, proposed)))
        {
            let (next, previous) = if id == deployment {
                (pair, self.routes.get(id).filter(|_| retain_old))
            } else if let Some(pending) = self.pending_for(id) {
                (&pending.next, Some(pair))
            } else {
                (pair, None)
            };
            let previous = match previous { Some(previous) => Some(RouteDemand::for_pair(previous, members)?), None => None };
            RouteDemand::for_pair(next, members)?.charge(previous, &mut workers)?;
        }
        workers.into_iter().try_fold(0_f64, |maximum, (worker, used)| {
            let capacity = *self.workers.get(worker)?;
            let demand = used.peak_demand(&members.get(worker)?.availability_zone)?;
            demand.fits(capacity).then(|| maximum.max(demand.pressure(capacity)))
        })
    }

    pub(crate) fn apply(
        &mut self, change: CapacityChange, records: &BTreeMap<String, Box<DeploymentRecord>>,
        members: &BTreeMap<MemberId, MemberRecord>, now: i64,
    ) -> Result<bool> {
        let next_revision = self.revision.checked_add(1).ok_or_else(contended)?;
        match change.for_route(self.pending.as_ref())? {
            CapacityChange::Initialize { demand } => {
                if self.default_demand == Some(demand) { return Ok(false); }
                if self.default_demand.is_some() || !demand.is_positive() || records.values().any(|record| {
                    record.holder.as_ref().is_some_and(|holder| members.get(holder).is_some_and(|member| record.may_hold_on(member, now)))
                }) {
                    return Err(invalid("Initialize protected placement with a positive default demand before opening any writers"));
                }
                self.default_demand = Some(demand);
            }
            CapacityChange::Enroll { member, capacity } => {
                if self.workers.get(&member) == Some(&capacity) { return Ok(false); }
                if self.workers.contains_key(&member) || !capacity.is_positive() || !members.get(&member).is_some_and(|worker| {
                    worker.may_receive_placements(now) && worker.assigned_writer.is_none()
                        && worker.control_address.is_some() && worker.storage_namespaces.is_some()
                }) {
                    return Err(invalid("A live shared worker may enroll one positive capacity vector per process"));
                }
                self.workers.insert(member, capacity);
                return Ok(true);
            }
            CapacityChange::Drain { member } => {
                if self.default_demand.is_none() || !self.workers.contains_key(&member) {
                    return Err(invalid("The worker has no protected placement enrollment"));
                }
                if !self.draining.insert(member) { return Ok(false); }
                return Ok(true);
            }
            CapacityChange::ForgetWorker { member } => {
                if !self.workers.contains_key(&member) { return Ok(false); }
                if self.uses(&member) || !members.get(&member).is_some_and(|worker| {
                    matches!(worker.state, MemberState::Dead | MemberState::Retired)
                }) {
                    return Err(contended());
                }
                self.workers.remove(&member);
                self.draining.remove(&member);
                return Ok(true);
            }
            CapacityChange::Propose { revision, deployment, pair, operation } => {
                if revision != self.revision || self.pending.is_some() || self.funding.contains_key(&deployment) { return Err(contended()); }
                let record = records.get(&deployment).filter(|record| record.slot_generation == pair.incarnation
                    && record.writer_pool().is_some() && record.active_move(now).is_none()).ok_or_else(contended)?;
                let eligible = |id: &MemberId| members.get(id).is_some_and(|worker| {
                    self.workers.contains_key(id) && !self.draining.contains(id) && record.may_place_on(worker, now)
                        && record.storage_namespaces.is_none_or(|namespaces| worker.storage_namespaces == Some(namespaces))
                });
                if self.default_demand.is_none_or(|floor| !floor.fits(pair.demand))
                    || self.routes.get(&deployment).is_some_and(|old| old.incarnation == pair.incarnation && !old.demand.fits(pair.demand))
                    || !pair.demand.is_positive() || operation.is_nil()
                    || !eligible(&pair.primary) || !eligible(&pair.backup)
                    || members[&pair.primary].availability_zone == members[&pair.backup].availability_zone
                    || members[&pair.primary].engine_version != members[&pair.backup].engine_version
                    || members[&pair.primary].storage_namespaces != members[&pair.backup].storage_namespaces
                {
                    return Err(invalid("Protected placement needs two eligible, compatible workers in distinct zones"));
                }
                let incumbent = record.holder.as_ref().filter(|holder| members.get(*holder)
                    .is_some_and(|worker| record.may_hold_on(worker, now)));
                let move_required = incumbent.is_some_and(|holder| *holder != pair.primary);
                let old = self.routes.get(&deployment);
                if move_required && old.is_none() { return Err(invalid("The incumbent needs a protected route before it can move")); }
                if let Some(old) = old.filter(|old| old.incarnation == pair.incarnation)
                    && incumbent.is_some() && pair.demand != old.demand && pair.primary == old.primary
                {
                    return Err(invalid("Change a running residence's allocation by reopening it on a new primary"));
                }
                if self.projected_pressure(members, &deployment, &pair, move_required).is_none() {
                    return Err(invalid("The change exceeds a worker capacity envelope in a protected failure scenario"));
                }
                if move_required {
                    self.pending = Some(PlacementTransition { deployment, operation, next: pair });
                } else {
                    self.routes.insert(deployment, pair);
                }
            }
            CapacityChange::Confirm { revision, epoch } => {
                let pending = self.pending.as_ref().filter(|_| revision == self.revision).ok_or_else(contended)?;
                if !records.get(&pending.deployment).is_some_and(|record| record.slot_generation == pending.next.incarnation
                    && record.epoch == epoch && record.holder.as_ref() == Some(&pending.next.primary) && !record.is_resident_idle()
                    && members.get(&pending.next.primary).is_some_and(|worker| record.may_hold_on(worker, now)))
                {
                    return Err(contended());
                }
                let pending = self.pending.take().expect("checked above");
                self.routes.insert(pending.deployment, pending.next);
            }
            CapacityChange::Discard { revision } => {
                let pending = self.pending.as_ref().filter(|_| revision == self.revision).ok_or_else(contended)?;
                if records.get(&pending.deployment).is_some_and(|record| record.slot_generation == pending.next.incarnation
                    && (record.active_move(now).is_some_and(|move_| move_.request == pending.operation)
                        || record.holder.as_ref() == Some(&pending.next.primary) && members.get(&pending.next.primary)
                            .is_some_and(|worker| record.may_hold_on(worker, now))))
                {
                    return Err(contended());
                }
                self.pending = None;
            }
            CapacityChange::SettleRoute { .. } => unreachable!("translated for this route"),
            CapacityChange::Pin { revision, deployment, epoch, commitment, intent } => {
                if revision != self.revision || self.pending_for(&deployment).is_some() { return Err(contended()); }
                let requested = FundingPin::new(commitment, intent)?;
                if let Some(existing) = self.funding.get(&deployment) {
                    return if *existing == requested { Ok(false) } else { Err(contended()) };
                }
                let pair = self.routes.get(&deployment).ok_or_else(contended)?;
                let record = records.get(&deployment).filter(|record| record.slot_generation == pair.incarnation
                    && record.epoch == epoch && record.holder.as_ref() == Some(&pair.primary)
                    && record.active_move(now).is_none() && !record.is_resident_idle()
                    && !record.recovery_enrollment_closed).ok_or_else(contended)?;
                if !members.get(&pair.primary).is_some_and(|member| record.may_hold_on(member, now))
                    || !members.get(&pair.backup).is_some_and(|member| record.may_place_on(member, now))
                {
                    return Err(contended());
                }
                self.funding.insert(deployment, requested);
                return Ok(true);
            }
            CapacityChange::Forget { revision, deployment } => {
                if revision != self.revision || self.pending.is_some() { return Err(contended()); }
                if self.routes.get(&deployment).is_some_and(|pair| records.get(&deployment)
                    .is_some_and(|record| record.slot_generation == pair.incarnation && record.writer_pool().is_some()))
                {
                    return Err(contended());
                }
                if self.routes.remove(&deployment).is_none() { return Ok(false); }
                self.funding.remove(&deployment);
            }
        }
        self.revision = next_revision;
        Ok(true)
    }
}

pub(crate) fn contended() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/placement-revision", "The protected placement changed")
}

pub(crate) fn invalid(message: &str) -> Anomaly { Anomaly::incorrect("rtdb.directory/placement-capacity", message) }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Directory, MemberPool, MemberRole, MemberState, MemoryDirectory, StorageNamespaces, claim, now_ms};

    fn vector(bytes: u64) -> PlacementResources {
        PlacementResources { memory_bytes: bytes, cpu_millis_per_second: bytes, replay_bytes: bytes }
    }

    #[test]
    fn warm_candidates_follow_the_requested_incarnation_and_omit_draining_workers() {
        let pair = |incarnation, primary: &str, backup: &str| PlacementPair {
            incarnation, primary: MemberId(primary.into()), backup: MemberId(backup.into()), demand: vector(1),
        };
        let mut state = PlacementCapacityState {
            routes: BTreeMap::from([("app".into(), pair(3, "primary", "backup"))]),
            pending: Some(PlacementTransition {
                deployment: "app".into(), operation: Uuid::new_v4(), next: pair(3, "warming", "primary"),
            }),
            ..PlacementCapacityState::default()
        };
        assert_eq!(state.warm_candidates("app", 3), [MemberId("backup".into()), MemberId("warming".into())]);
        assert!(state.warm_candidates("app", 2).is_empty());
        assert!(state.warm_candidates("another-app", 3).is_empty());
        state.draining.insert(MemberId("backup".into()));
        assert_eq!(state.warm_candidates("app", 3), [MemberId("warming".into())]);
        state.draining.clear();
        state.pending.as_mut().unwrap().next = pair(3, "backup", "primary");
        assert_eq!(state.warm_candidates("app", 3), [MemberId("backup".into())]);
    }

    #[test]
    fn worker_demands_match_explicit_zone_failure_for_every_overlapping_move() {
        let workers = ["a1", "a2", "b", "c"].map(|worker| MemberId(worker.into()));
        let members: BTreeMap<_, _> = workers.iter().zip(["a", "a", "b", "c"]).map(|(id, zone)| {
            let record = MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: None, availability_zone: zone.into(), engine_version: "test".into(),
                lease_expires_at_ms: 0, state: MemberState::Eligible, drain_target_engine: None,
                pool: MemberPool::General, storage_namespaces: None, version: 0,
            };
            (id.clone(), record)
        }).collect();
        let pair = |primary: usize, backup: usize, demand| PlacementPair {
            incarnation: 1, primary: workers[primary].clone(), backup: workers[backup].clone(), demand,
        };
        let mut state = PlacementCapacityState {
            workers: workers.iter().cloned().map(|worker| (worker, vector(100))).collect(), ..Default::default()
        };
        let background = pair(3, 0, PlacementResources { memory_bytes: 37, cpu_millis_per_second: 61, replay_bytes: 29 });
        state.routes.insert("background".into(), background.clone());
        let routes: Vec<_> = (0..workers.len()).flat_map(|primary| (0..workers.len()).filter(move |&backup| primary != backup)
            .map(move |backup| (primary, backup))).collect();
        for &(primary, backup) in &routes {
            let previous = pair(primary, backup, PlacementResources { memory_bytes: 33, cpu_millis_per_second: 52, replay_bytes: 47 });
            state.routes.insert("moving".into(), previous.clone());
            for &(primary, backup) in &routes {
                let next = pair(primary, backup, PlacementResources { memory_bytes: 67, cpu_millis_per_second: 35, replay_bytes: 59 });
                for retain_old in [false, true] {
                    let expected = [None, Some("a"), Some("b"), Some("c")].into_iter().try_fold(0_f64, |maximum, lost| {
                        let destination = |route: &PlacementPair| {
                            if lost == Some(members[&route.primary].availability_zone.as_str()) { route.backup.clone() } else { route.primary.clone() }
                        };
                        let mut moving = BTreeMap::from([(destination(&next), next.demand)]);
                        if retain_old {
                            let demand = moving.entry(destination(&previous)).or_default();
                            *demand = demand.max(previous.demand);
                        }
                        let demand = moving.entry(destination(&background)).or_default();
                        *demand = demand.add(background.demand)?;
                        moving.into_iter().try_fold(maximum, |maximum, (worker, demand)| {
                            let capacity = state.workers[&worker];
                            demand.fits(capacity).then(|| maximum.max(demand.pressure(capacity)))
                        })
                    });
                    assert_eq!(state.projected_pressure(&members, "moving", &next, retain_old), expected,
                        "{previous:?} → {next:?}, retain_old={retain_old}");
                }
            }
        }
    }

    #[tokio::test]
    async fn protected_capacity_keeps_old_routes_until_exact_confirmation() {
        let root = std::env::temp_dir().join(format!("rtdb-placement-{}", Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        MemoryDirectory::initialize(&root).unwrap();
        let directory = MemoryDirectory::open(&root).unwrap();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let mut members = BTreeMap::new();
        for (index, zone) in ["a", "b", "c"].into_iter().enumerate() {
            let id = MemberId(zone.into());
            let record = MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: Some(format!("127.0.0.1:800{index}")), availability_zone: zone.into(),
                engine_version: "test".into(), lease_expires_at_ms: now_ms() + 60_000, state: MemberState::Eligible,
                drain_target_engine: None, pool: MemberPool::General, storage_namespaces: Some(namespaces), version: 0,
            };
            let record = directory.register_member(record).await.unwrap();
            directory.change_capacity(CapacityChange::Enroll { member: id.clone(), capacity: vector(100) }).await.unwrap();
            members.insert(id, record);
        }
        let [a, b, c] = ["a", "b", "c"].map(|id| MemberId(id.into()));
        directory.change_capacity(CapacityChange::Initialize { demand: vector(50) }).await.unwrap();
        let mut app = DeploymentRecord::new("one", "test", now_ms());
        app.storage_namespaces = Some(namespaces);
        app.serving_residences = Some(Vec::new());
        let installed = directory.create_deployment(app).await.unwrap();
        let propose = |revision, pair, operation| CapacityChange::Propose {
            revision, deployment: installed.id.clone(), pair, operation,
        };
        let pair = |primary: &MemberId, backup: &MemberId, amount| PlacementPair {
            incarnation: installed.slot_generation, primary: primary.clone(), backup: backup.clone(), demand: vector(amount),
        };
        let revision = directory.capacity_state().await.unwrap().revision;
        assert!(directory.change_capacity(propose(revision, pair(&a, &b, 101), Uuid::new_v4())).await.is_err());
        directory.change_capacity(propose(revision, pair(&a, &b, 50), Uuid::new_v4())).await.unwrap();
        let admission = directory.capacity_admission(&installed.id, installed.slot_generation, &a).await.unwrap().unwrap();
        assert!(directory.change_capacity(propose(admission.revision, pair(&a, &b, 49), Uuid::new_v4())).await.is_err());
        let second = directory.create_deployment(DeploymentRecord::new("two", "test", now_ms())).await.unwrap();
        assert!(directory.change_capacity(CapacityChange::Propose {
            revision: admission.revision, deployment: second.id.clone(), pair: pair(&c, &a, 75), operation: Uuid::new_v4(),
        }).await.is_err());
        let open = claim(&installed, &a, &members, now_ms()).unwrap();
        assert!(directory.replace_deployment(open.clone(), installed.version).await.into_cas().is_err());
        assert!(directory.claim_with_capacity(open.clone(), installed.version, revision).await.into_cas().is_err());
        let mut held = directory.claim_with_capacity(open, installed.version, admission.revision)
            .await.into_applied().unwrap().unwrap();
        let page = directory.warm_placements(&b, None).await.unwrap();
        assert_eq!(page.placements.iter().map(|warm| warm.record.id.as_str()).collect::<Vec<_>>(), [held.id.as_str()]);
        assert!(page.after.is_none());
        assert!(directory.warm_placements(&a, None).await.unwrap().placements.is_empty());
        let operation = Uuid::new_v4();
        directory.change_capacity(propose(admission.revision, pair(&c, &b, 50), operation)).await.unwrap();
        let pending = directory.capacity_state().await.unwrap();
        assert_eq!(pending.routes[&held.id].primary, a);
        assert!(directory.capacity_admission(&held.id, held.slot_generation, &c).await.unwrap().is_none());
        let mut draining = members[&a].clone();
        draining.state = MemberState::Draining;
        assert!(directory.replace_member(draining, members[&a].version).await.is_err());
        assert!(directory.change_capacity(CapacityChange::Confirm { revision: pending.revision, epoch: held.epoch }).await.is_err());

        drop(directory);
        let directory = MemoryDirectory::open(&root).unwrap();
        assert_eq!(directory.capacity_state().await.unwrap().pending.unwrap().operation, operation);
        assert_eq!(directory.warm_placements(&b, None).await.unwrap().placements.len(), 1);
        assert_eq!(directory.warm_placements(&c, None).await.unwrap().placements.len(), 1);
        held.placement_move = Some(crate::PlacementMove { request: operation, target: c.clone(), expires_at_ms: now_ms() + 60_000 });
        let version = held.version;
        let held = directory.replace_deployment(held, version).await.into_applied().unwrap().unwrap();
        assert!(directory.change_capacity(CapacityChange::Discard { revision: pending.revision }).await.is_err());
        let parked = crate::park(&held, &a, held.epoch).unwrap();
        let parked = directory.replace_deployment(parked, held.version).await.into_applied().unwrap().unwrap();
        let open = claim(&parked, &c, &members, now_ms()).unwrap();
        let ready = directory.claim_with_capacity(open, parked.version, pending.revision).await.into_applied().unwrap().unwrap();
        directory.change_capacity(CapacityChange::Confirm { revision: pending.revision, epoch: ready.epoch }).await.unwrap();
        let settled = directory.capacity_state().await.unwrap();
        assert!(settled.pending.is_none());
        assert_eq!(settled.routes[&held.id].primary, c);
        assert!(!settled.uses(&a));
        assert!(directory.warm_placements(&c, None).await.unwrap().placements.is_empty());
        assert_eq!(directory.warm_placements(&b, None).await.unwrap().placements.len(), 1);

        let pin = |epoch, commitment| CapacityChange::Pin {
            revision: settled.revision, deployment: held.id.clone(), epoch, commitment, intent: Some(vec![1, 2, 3]),
        };
        assert!(directory.change_capacity(pin(ready.epoch - 1, [1; 32])).await.is_err());
        assert!(directory.change_capacity(pin(ready.epoch, [1; 32])).await.unwrap());
        assert!(!directory.change_capacity(pin(ready.epoch, [1; 32])).await.unwrap());
        assert!(directory.change_capacity(pin(ready.epoch, [2; 32])).await.is_err());
        assert_eq!(directory.committed_placement(&held.id, held.slot_generation).await.unwrap().unwrap().funding_intent, Some(vec![1, 2, 3]));
        let different_intent = CapacityChange::Pin { revision: settled.revision, deployment: held.id.clone(), epoch: ready.epoch,
            commitment: [1; 32], intent: Some(vec![4]),
        };
        assert!(directory.change_capacity(different_intent).await.is_err());
        assert!(directory.change_capacity(propose(settled.revision, pair(&c, &a, 50), Uuid::new_v4())).await.is_err());

        let forget_a = CapacityChange::ForgetWorker { member: a.clone() };
        assert!(directory.change_capacity(forget_a.clone()).await.is_err());
        directory.change_capacity(CapacityChange::Drain { member: a.clone() }).await.unwrap();
        let mut retired = members[&a].clone();
        retired.state = MemberState::Retired;
        directory.replace_member(retired, members[&a].version).await.unwrap();
        assert!(directory.change_capacity(forget_a.clone()).await.unwrap());
        assert!(!directory.change_capacity(forget_a).await.unwrap());
        let mut dead = members[&b].clone();
        dead.state = MemberState::Dead;
        directory.replace_member(dead, members[&b].version).await.unwrap();
        assert!(directory.change_capacity(CapacityChange::ForgetWorker { member: b.clone() }).await.is_err());

        drop(directory);
        let directory = MemoryDirectory::open(&root).unwrap();
        let capacity = directory.capacity_state().await.unwrap();
        assert!(!capacity.workers.contains_key(&a));
        assert!(!capacity.draining.contains(&a));
        assert!(capacity.workers.contains_key(&b));
        assert_eq!(capacity.revision, settled.revision);
        assert_eq!(directory.committed_placement(&held.id, held.slot_generation).await.unwrap().unwrap().funding, Some([1; 32]));

        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
    }
}
