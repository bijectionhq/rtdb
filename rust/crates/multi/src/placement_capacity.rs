use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_directory::{DeploymentRecord, MemberPool, MemberRecord};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Resources {
    memory_bytes: u64,
    cpu_millis_per_second: u64,
    replay_bytes: u64,
}

impl Resources {
    fn add(self, demand: Self) -> Option<Self> {
        Some(Self {
            memory_bytes: self.memory_bytes.checked_add(demand.memory_bytes)?,
            cpu_millis_per_second: self.cpu_millis_per_second.checked_add(demand.cpu_millis_per_second)?,
            replay_bytes: self.replay_bytes.checked_add(demand.replay_bytes)?,
        })
    }

    fn subtract(&mut self, demand: Self) {
        self.memory_bytes -= demand.memory_bytes;
        self.cpu_millis_per_second -= demand.cpu_millis_per_second;
        self.replay_bytes -= demand.replay_bytes;
    }

    fn fits(self, capacity: Self) -> bool {
        self.memory_bytes <= capacity.memory_bytes
            && self.cpu_millis_per_second <= capacity.cpu_millis_per_second
            && self.replay_bytes <= capacity.replay_bytes
    }

    fn is_positive(self) -> bool {
        self.memory_bytes > 0 && self.cpu_millis_per_second > 0 && self.replay_bytes > 0
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Worker {
    zone: String,
    pool: MemberPool,
    engine_version: String,
    capacity: Resources,
}

impl Worker {
    fn matches(&self, member: &MemberRecord) -> bool {
        self.zone == member.availability_zone && self.pool == member.pool && self.engine_version == member.engine_version
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Placement {
    incarnation: u64,
    primary: String,
    backup: String,
    demand: Resources,
}

/// A named primary and a cross-zone backup for each installation in a guarded cell.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementCapacityPlan {
    workers: BTreeMap<String, Worker>,
    installations: BTreeMap<uuid::Uuid, Placement>,
}

impl PlacementCapacityPlan {
    pub(crate) fn for_worker(
        self: Arc<Self>, address: String, zone: &str, pool: MemberPool, engine_version: &str, memory_limit: usize,
    ) -> Result<PlacementCapacity> {
        self.validate()?;
        let worker = self.workers.get(&address).filter(|worker| {
            worker.zone == zone && worker.pool == pool && worker.engine_version == engine_version
                && worker.capacity.memory_bytes <= memory_limit as u64
        }).ok_or_else(|| invalid(format!("Worker {address} does not match the placement plan and its execution-memory limit")))?;
        Ok(PlacementCapacity {
            ledger: Arc::new(Ledger { capacity: worker.capacity, used: Mutex::default() }),
            plan: self, address,
        })
    }

    fn validate(&self) -> Result<()> {
        if self.workers.is_empty() || self.workers.iter().any(|(address, worker)| {
            address.parse::<std::net::SocketAddr>().is_err() || worker.zone.is_empty()
                || worker.engine_version.is_empty() || !worker.capacity.is_positive()
        }) {
            return Err(invalid("Every planned worker needs a fixed socket address, zone, engine and positive capacity"));
        }
        let mut normal = BTreeMap::new();
        let mut recovery = BTreeMap::new();
        for (installation, placement) in &self.installations {
            let (Some(primary), Some(backup)) = (self.workers.get(&placement.primary), self.workers.get(&placement.backup)) else {
                return Err(invalid(format!("{installation} has an unknown primary or backup")));
            };
            if installation.is_nil() || placement.incarnation == 0 || !placement.demand.is_positive()
                || primary.zone == backup.zone || primary.pool != backup.pool || primary.engine_version != backup.engine_version
            {
                return Err(invalid(format!("{installation} needs positive demand and eligible workers in distinct zones")));
            }
            charge(normal.entry(&placement.primary).or_default(), placement.demand, primary.capacity, &placement.primary, None)?;
            charge(recovery.entry((&primary.zone, &placement.backup)).or_default(),
                   placement.demand, backup.capacity, &placement.backup, Some(&primary.zone))?;
        }
        for ((lost_zone, worker), demand) in recovery {
            let mut used = normal.get(worker).copied().unwrap_or_default();
            charge(&mut used, demand, self.workers[worker].capacity, worker, Some(lost_zone))?;
        }
        Ok(())
    }
}

fn charge(used: &mut Resources, demand: Resources, capacity: Resources, worker: &str, lost_zone: Option<&str>) -> Result<()> {
    *used = used.add(demand).filter(|total| total.fits(capacity)).ok_or_else(|| match lost_zone {
        Some(zone) => invalid(format!("Worker {worker} lacks capacity after losing zone {zone}")),
        None => invalid(format!("Worker {worker} lacks capacity in normal operation")),
    })?;
    Ok(())
}

pub(crate) struct PlacementCapacity {
    plan: Arc<PlacementCapacityPlan>,
    address: String,
    ledger: Arc<Ledger>,
}

impl PlacementCapacity {
    pub(crate) fn reserve(
        &self, record: &DeploymentRecord, members: &BTreeMap<rtdb_directory::MemberId, MemberRecord>, now: i64,
    ) -> Result<CapacityGrant> {
        let placement = uuid::Uuid::parse_str(&record.id).ok().and_then(|id| self.plan.installations.get(&id))
            .filter(|placement| placement.incarnation == record.incarnation).ok_or_else(not_planned)?;
        if self.address != placement.primary {
            if self.address != placement.backup {
                return Err(not_planned());
            }
            let primary = &self.plan.workers[&placement.primary];
            if members.values().any(|member| member.control_address.as_deref() == Some(&placement.primary)
                && primary.matches(member) && record.may_hold_on(member, now))
            {
                return Err(not_planned());
            }
        }
        self.ledger.reserve(placement.demand)
    }

    pub(crate) fn is_backup(&self, record: &DeploymentRecord) -> bool {
        uuid::Uuid::parse_str(&record.id).ok().and_then(|id| self.plan.installations.get(&id))
            .is_some_and(|placement| placement.incarnation == record.incarnation && placement.backup == self.address)
    }
}

struct Ledger {
    capacity: Resources,
    used: Mutex<Resources>,
}

impl Ledger {
    fn reserve(self: &Arc<Self>, demand: Resources) -> Result<CapacityGrant> {
        let mut used = self.used.lock();
        *used = used.add(demand).filter(|total| total.fits(self.capacity)).ok_or_else(|| {
            Anomaly::new(AnomalyCategory::Unavailable, crate::control::NODE_UNDER_PRESSURE,
                "The worker has insufficient reserved memory, CPU or replay capacity")
        })?;
        Ok(CapacityGrant { ledger: self.clone(), charged: demand })
    }
}

pub(crate) struct CapacityGrant {
    ledger: Arc<Ledger>,
    charged: Resources,
}

impl CapacityGrant {
    pub(crate) fn replay_complete(&mut self) {
        let replay = Resources { replay_bytes: std::mem::take(&mut self.charged.replay_bytes), ..Resources::default() };
        self.ledger.used.lock().subtract(replay);
    }
}

impl Drop for CapacityGrant {
    fn drop(&mut self) {
        self.ledger.used.lock().subtract(self.charged);
    }
}

pub(crate) fn not_planned() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, crate::control::NOT_CLAIMABLE,
        "The installation is not eligible for this worker's placement capacity")
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.multi/invalid-placement-capacity", message)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn plan() -> PlacementCapacityPlan {
        let capacity = json!({ "memory_bytes": 100, "cpu_millis_per_second": 100, "replay_bytes": 100 });
        let worker = |zone| json!({ "zone": zone, "pool": "general", "engine_version": "1", "capacity": capacity });
        let demand = json!({ "memory_bytes": 50, "cpu_millis_per_second": 50, "replay_bytes": 50 });
        serde_json::from_value(json!({
            "workers": {
                "127.0.0.1:2001": worker("east"), "127.0.0.1:2002": worker("east"),
                "127.0.0.1:2003": worker("west"), "127.0.0.1:2004": worker("south"),
            },
            "installations": {
                "00000000-0000-0000-0000-000000000001": {
                    "incarnation": 1, "primary": "127.0.0.1:2001", "backup": "127.0.0.1:2003", "demand": demand
                },
                "00000000-0000-0000-0000-000000000002": {
                    "incarnation": 1, "primary": "127.0.0.1:2004", "backup": "127.0.0.1:2003", "demand": demand
                },
                "00000000-0000-0000-0000-000000000003": {
                    "incarnation": 1, "primary": "127.0.0.1:2003", "backup": "127.0.0.1:2002", "demand": demand
                }
            }
        })).unwrap()
    }

    #[test]
    fn placement_capacity_checks_the_specific_worker_for_each_lost_zone() {
        let healthy = plan();
        healthy.validate().unwrap();
        let mut overloaded = healthy.clone();
        let installation = uuid::Uuid::from_u128(2);
        overloaded.installations.get_mut(&installation).unwrap().primary = "127.0.0.1:2002".into();
        let error = overloaded.validate().unwrap_err().to_string();
        assert!(error.contains("127.0.0.1:2003") && error.contains("east"), "{error}");
        let mut ineligible = healthy.clone();
        ineligible.workers.get_mut("127.0.0.1:2003").unwrap().pool = MemberPool::Isolation;
        assert!(ineligible.validate().is_err());
        let mut undiversified = healthy;
        undiversified.installations.get_mut(&installation).unwrap().primary = "127.0.0.1:2003".into();
        assert!(undiversified.validate().is_err());
    }

    #[test]
    fn placement_capacity_is_atomic_and_releases_replay_separately() {
        let cap = Resources { memory_bytes: 100, cpu_millis_per_second: 100, replay_bytes: 100 };
        let ledger = Arc::new(Ledger { capacity: cap, used: Mutex::default() });
        let demand = Resources { memory_bytes: 30, cpu_millis_per_second: 40, replay_bytes: 60 };
        let mut first = ledger.reserve(demand).unwrap();
        assert!(ledger.reserve(demand).is_err());
        first.replay_complete();
        let second = ledger.reserve(demand).unwrap();
        drop(second);
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..4).map(|_| {
                let ledger = &ledger;
                let barrier = &barrier;
                scope.spawn(move || {
                    let grant = ledger.reserve(demand);
                    barrier.wait();
                    grant.is_ok()
                })
            }).collect();
            assert_eq!(workers.into_iter().map(|worker| worker.join().unwrap()).filter(|ok| *ok).count(), 1);
        });
        drop(first);
        assert_eq!(*ledger.used.lock(), Resources::default());
        assert!(ledger.reserve(cap).is_ok());
    }
}
