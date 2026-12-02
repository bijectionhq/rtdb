use std::collections::{BTreeMap, BTreeSet};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{DeploymentRecord, MemberId, MemberRecord};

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read_replicas: Vec<MemberId>,
    pub demand: PlacementResources,
}

impl PlacementPair {
    fn uses(&self, member: &MemberId) -> bool {
        &self.primary == member || &self.backup == member || self.read_replicas.contains(member)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementTransition {
    pub deployment: String,
    pub operation: Uuid,
    pub next: PlacementPair,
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
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CapacityChange {
    Initialize { demand: PlacementResources },
    Enroll { member: MemberId, capacity: PlacementResources },
    Drain { member: MemberId },
    Propose { revision: u64, deployment: String, pair: PlacementPair, operation: Uuid },
    Confirm { revision: u64, epoch: u64 },
    Discard { revision: u64 },
    Forget { revision: u64, deployment: String },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementAdmission {
    pub revision: u64,
    pub demand: PlacementResources,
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
        self.routes.values().any(|pair| pair.uses(member)) || self.pending.as_ref().is_some_and(|move_| move_.next.uses(member))
    }

    pub(crate) fn warm_targets(&self, deployment: &str) -> BTreeSet<MemberId> {
        self.routes.get(deployment)
            .into_iter()
            .flat_map(|pair| std::iter::once(&pair.backup).chain(pair.read_replicas.iter()))
            .chain(self.pending.iter().filter(|pending| pending.deployment == deployment).map(|pending| &pending.next.primary))
            .cloned().collect()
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
            .or_else(|| (&stable.backup == member || stable.read_replicas.contains(member)).then_some(stable.demand))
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
        &self, members: &BTreeMap<MemberId, MemberRecord>, deployment: &str, pair: &PlacementPair, retain_old: bool,
    ) -> Option<f64> {
        self.project(members, Some((deployment, pair, retain_old)))
    }

    fn project(&self, members: &BTreeMap<MemberId, MemberRecord>, extra: Option<(&str, &PlacementPair, bool)>) -> Option<f64> {
        let zones: BTreeSet<_> = self.workers.keys().filter_map(|id| members.get(id))
            .map(|worker| worker.availability_zone.as_str()).collect();
        let mut maximum = 0.0_f64;
        for failed in std::iter::once(None).chain(zones.into_iter().map(Some)) {
            let destination = |pair: &PlacementPair| {
                let primary = members.get(&pair.primary)?;
                if Some(primary.availability_zone.as_str()) == failed { Some(pair.backup.clone()) } else { Some(pair.primary.clone()) }
            };
            let mut used = BTreeMap::<MemberId, PlacementResources>::new();
            for (id, pair) in &self.routes {
                if extra.is_some_and(|(deployment, _, retain_old)| deployment == id && !retain_old) { continue; }
                let target = destination(pair)?;
                let delta = match extra {
                    Some((deployment, next, _)) if deployment == id && destination(next).as_ref() == Some(&target) => pair.demand.max(next.demand),
                    _ => pair.demand,
                };
                let current = used.entry(target).or_default();
                *current = current.add(delta)?;
            }
            if let Some((id, pair, retain_old)) = extra {
                let target = destination(pair)?;
                let covered = retain_old && self.routes.get(id).and_then(destination).as_ref() == Some(&target);
                if !covered {
                    let current = used.entry(target).or_default();
                    *current = current.add(pair.demand)?;
                }
            }
            for (worker, demand) in used {
                let capacity = *self.workers.get(&worker)?;
                if !demand.fits(capacity) { return None; }
                maximum = maximum.max(demand.pressure(capacity));
            }
        }
        Some(maximum)
    }

    pub(crate) fn apply(
        &mut self, change: CapacityChange, records: &BTreeMap<String, Box<DeploymentRecord>>,
        members: &BTreeMap<MemberId, MemberRecord>, now: i64,
    ) -> Result<bool> {
        let next_revision = self.revision.checked_add(1).ok_or_else(contended)?;
        match change {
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
            CapacityChange::Propose { revision, deployment, pair, operation } => {
                if revision != self.revision || self.pending.is_some() { return Err(contended()); }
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
                let mut seen_replicas = BTreeSet::new();
                for replica in &pair.read_replicas {
                    if replica == &pair.primary || replica == &pair.backup
                        || !seen_replicas.insert(replica)
                        || !eligible(replica)
                        || members[replica].engine_version != members[&pair.primary].engine_version
                        || members[replica].storage_namespaces != members[&pair.primary].storage_namespaces
                    {
                        return Err(invalid("Extra warm read replicas must be distinct eligible compatible workers"));
                    }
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
            CapacityChange::Forget { revision, deployment } => {
                if revision != self.revision || self.pending.is_some() { return Err(contended()); }
                if self.routes.get(&deployment).is_some_and(|pair| records.get(&deployment)
                    .is_some_and(|record| record.slot_generation == pair.incarnation && record.writer_pool().is_some()))
                {
                    return Err(contended());
                }
                if self.routes.remove(&deployment).is_none() { return Ok(false); }
            }
        }
        self.revision = next_revision;
        Ok(true)
    }
}

pub(crate) fn contended() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.directory/placement-revision", "The protected placement changed")
}

fn invalid(message: &str) -> Anomaly { Anomaly::incorrect("rtdb.directory/placement-capacity", message) }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Directory, MemberPool, MemberRole, MemberState, MemoryDirectory, StorageNamespaces, claim, now_ms};

    fn vector(bytes: u64) -> PlacementResources {
        PlacementResources { memory_bytes: bytes, cpu_millis_per_second: bytes, replay_bytes: bytes }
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
            incarnation: installed.slot_generation, primary: primary.clone(), backup: backup.clone(),
            read_replicas: Vec::new(), demand: vector(amount),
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

        drop(directory);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn placement_capacity_admits_extra_read_replicas_in_warm_targets_and_drain() {
        let directory = MemoryDirectory::new();
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let mut members = BTreeMap::new();
        for (id, zone) in [("a", "az-a"), ("b", "az-b"), ("c", "az-c")] {
            let member = MemberRecord {
                id: MemberId(id.into()), role: MemberRole::Node, state: MemberState::Eligible,
                availability_zone: zone.into(), address: format!("127.0.0.1:500{}", id.as_bytes()[0] - b'a'),
                control_address: Some(format!("127.0.0.1:600{}", id.as_bytes()[0] - b'a')),
                lease_expires_at_ms: now_ms() + 60_000, pool: MemberPool::General, assigned_writer: None,
                drain_target_engine: None, engine_version: "1".into(), storage_namespaces: Some(namespaces), version: 1,
            };
            let stored = directory.register_member(member).await.unwrap();
            directory.change_capacity(CapacityChange::Enroll { member: stored.id.clone(), capacity: vector(100) }).await.unwrap();
            members.insert(stored.id.clone(), stored);
        }
        let [a, b, c] = ["a", "b", "c"].map(|id| MemberId(id.into()));
        directory.change_capacity(CapacityChange::Initialize { demand: vector(25) }).await.unwrap();
        let mut app = DeploymentRecord::new("multi-rep", "test", now_ms());
        app.storage_namespaces = Some(namespaces);
        app.serving_residences = Some(Vec::new());
        let installed = directory.create_deployment(app).await.unwrap();

        let rev = directory.capacity_state().await.unwrap().revision;
        let dup = PlacementPair {
            incarnation: installed.slot_generation, primary: a.clone(), backup: b.clone(),
            read_replicas: vec![b.clone()], demand: vector(25),
        };
        assert!(directory.change_capacity(CapacityChange::Propose {
            revision: rev, deployment: installed.id.clone(), pair: dup, operation: Uuid::new_v4(),
        }).await.is_err());

        let valid = PlacementPair {
            incarnation: installed.slot_generation, primary: a.clone(), backup: b.clone(),
            read_replicas: vec![c.clone()], demand: vector(25),
        };
        assert!(directory.change_capacity(CapacityChange::Propose {
            revision: rev, deployment: installed.id.clone(), pair: valid, operation: Uuid::new_v4(),
        }).await.unwrap());
        let admission = directory.capacity_admission(&installed.id, installed.slot_generation, &a).await.unwrap().unwrap();
        let open = claim(&installed, &a, &members, now_ms()).unwrap();
        let _held = directory.claim_with_capacity(open, installed.version, admission.revision)
            .await.into_applied().unwrap().unwrap();

        assert_eq!(directory.warm_placements(&b, None).await.unwrap().placements.len(), 1);
        assert_eq!(directory.warm_placements(&c, None).await.unwrap().placements.len(), 1);
        assert!(directory.warm_placements(&a, None).await.unwrap().placements.is_empty());
        assert!(directory.capacity_state().await.unwrap().uses(&c));
    }
}
