//! Pure, deterministic multi-resource Dominant Resource Fairness (DRF) and Deficit Round-Robin (DRR)
//! QoS governor across `(memory_bytes, cpu_work_units, log_append_bytes_per_sec, active_requests)` per [`DatabaseId`].

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Overload, Result};

/// Node-wide capacities across the four governed resource dimensions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceCapacities {
    pub memory_bytes: u64,
    pub cpu_work_units: u64,
    pub log_append_bytes_per_sec: u64,
    pub active_requests: u64,
}

impl ResourceCapacities {
    /// Derives default multi-resource capacities scaled from execution memory.
    pub fn for_memory(memory_bytes: u64) -> Self {
        let memory_bytes = memory_bytes.max(1);
        let scale = (memory_bytes / (64 << 20)).max(1);
        Self {
            memory_bytes,
            cpu_work_units: scale.saturating_mul(1_000),
            log_append_bytes_per_sec: scale.saturating_mul(64 << 20),
            active_requests: scale.saturating_mul(128),
        }
    }
}

impl Default for ResourceCapacities {
    fn default() -> Self {
        Self::for_memory(crate::memory::DEFAULT_EXECUTION_MEMORY_BYTES as u64)
    }
}

/// Multi-resource consumption or request vector across all four governed dimensions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceDemand {
    pub memory_bytes: u64,
    pub cpu_work_units: u64,
    pub log_append_bytes_per_sec: u64,
    pub active_requests: u64,
}

impl ResourceDemand {
    pub const fn request(active_requests: u64) -> Self {
        Self { memory_bytes: 0, cpu_work_units: 0, log_append_bytes_per_sec: 0, active_requests }
    }

    pub const fn saturating_add(self, rhs: Self) -> Self {
        Self {
            memory_bytes: self.memory_bytes.saturating_add(rhs.memory_bytes),
            cpu_work_units: self.cpu_work_units.saturating_add(rhs.cpu_work_units),
            log_append_bytes_per_sec: self.log_append_bytes_per_sec.saturating_add(rhs.log_append_bytes_per_sec),
            active_requests: self.active_requests.saturating_add(rhs.active_requests),
        }
    }

    pub const fn saturating_sub(self, rhs: Self) -> Self {
        Self {
            memory_bytes: self.memory_bytes.saturating_sub(rhs.memory_bytes),
            cpu_work_units: self.cpu_work_units.saturating_sub(rhs.cpu_work_units),
            log_append_bytes_per_sec: self.log_append_bytes_per_sec.saturating_sub(rhs.log_append_bytes_per_sec),
            active_requests: self.active_requests.saturating_sub(rhs.active_requests),
        }
    }

    pub const fn is_zero(self) -> bool {
        self.memory_bytes == 0
            && self.cpu_work_units == 0
            && self.log_append_bytes_per_sec == 0
            && self.active_requests == 0
    }
}

/// Per-tenant QoS policy in a [`QosGovernor`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TenantQos {
    /// Relative DRF/DRR weight (0 is clamped to 1).
    pub weight: u32,
    /// Guaranteed minimum share fraction in `[0.0, 1.0]` of node capacity, even when idle.
    pub min_share: f64,
    /// Maximum burst share fraction in `(0.0, 1.0]` of total node capacity.
    pub max_burst: f64,
}

impl TenantQos {
    pub fn normalized(self) -> Self {
        let weight = self.weight.max(1);
        let min_share = self.min_share.clamp(0.0, 1.0);
        let max_burst = self.max_burst.clamp(min_share.max(0.01), 1.0);
        Self { weight, min_share, max_burst }
    }
}

impl Default for TenantQos {
    fn default() -> Self {
        Self { weight: 1, min_share: 0.0, max_burst: 1.0 }
    }
}

/// Read-only observability view of one tenant inside [`QosGovernor`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TenantQosStats {
    pub tenant: DatabaseId,
    pub qos: TenantQos,
    pub usage: ResourceDemand,
    pub dominant_share: f64,
    pub weighted_dominant_share: f64,
    pub deficit: f64,
    pub admitted: u64,
    pub throttled: u64,
}

#[derive(Debug)]
struct Registration;

#[derive(Clone, Debug)]
struct TenantRecord {
    registration: Arc<Registration>,
    qos: TenantQos,
    usage: ResourceDemand,
    deficit: f64,
    queued: u64,
    admitted: u64,
    throttled: u64,
}

impl TenantRecord {
    fn new(qos: TenantQos) -> Self {
        Self {
            registration: Arc::new(Registration),
            qos,
            usage: ResourceDemand::default(),
            deficit: 0.0,
            queued: 0,
            admitted: 0,
            throttled: 0,
        }
    }
}

/// Pure, deterministic multi-resource DRF + Deficit Round-Robin QoS governor.
#[derive(Clone, Debug)]
pub struct QosGovernor {
    capacities: ResourceCapacities,
    tenants: BTreeMap<DatabaseId, TenantRecord>,
    total_usage: ResourceDemand,
    total_weight: u64,
    drr_ring: VecDeque<DatabaseId>,
    drr_quantum: f64,
}

impl QosGovernor {
    pub fn new(capacities: ResourceCapacities) -> Self {
        Self {
            capacities,
            tenants: BTreeMap::new(),
            total_usage: ResourceDemand::default(),
            total_weight: 0,
            drr_ring: VecDeque::new(),
            drr_quantum: 1.0,
        }
    }

    pub fn capacities(&self) -> ResourceCapacities { self.capacities }
    pub fn active_tenants(&self) -> usize { self.tenants.len() }
    pub fn total_usage(&self) -> ResourceDemand { self.total_usage }

    /// Registers or updates a tenant's QoS policy.
    pub fn register(&mut self, tenant: DatabaseId, qos: TenantQos) {
        let qos = qos.normalized();
        match self.tenants.get_mut(&tenant) {
            Some(entry) => {
                let old = u64::from(entry.qos.weight);
                self.total_weight = self.total_weight.saturating_sub(old).saturating_add(u64::from(qos.weight));
                entry.qos = qos;
            }
            None => {
                self.total_weight = self.total_weight.saturating_add(u64::from(qos.weight));
                self.tenants.insert(tenant, TenantRecord::new(qos));
            }
        }
    }

    /// The tenant's record, registered with the default QoS if it has none.
    fn registered(&mut self, tenant: DatabaseId) -> &mut TenantRecord {
        let total_weight = &mut self.total_weight;
        self.tenants.entry(tenant).or_insert_with(|| {
            let qos = TenantQos::default().normalized();
            *total_weight = total_weight.saturating_add(u64::from(qos.weight));
            TenantRecord::new(qos)
        })
    }

    /// Cleanly deregisters `tenant` (e.g. on park/evict), releasing its tracked resources and removing it from DRR.
    pub fn deregister(&mut self, tenant: DatabaseId) {
        if let Some(entry) = self.tenants.remove(&tenant) {
            self.total_weight = self.total_weight.saturating_sub(u64::from(entry.qos.weight));
            self.total_usage = self.total_usage.saturating_sub(entry.usage);
            self.drr_ring.retain(|id| *id != tenant);
        }
    }

    /// Computes a tenant's DRF dominant share `max_r (usage_r / capacity_r)`.
    pub fn dominant_share(&self, usage: ResourceDemand) -> f64 {
        let c = self.capacities;
        let ratio = |u: u64, cap: u64| if cap == 0 { 0.0 } else { (u as f64) / (cap as f64) };
        ratio(usage.memory_bytes, c.memory_bytes)
            .max(ratio(usage.cpu_work_units, c.cpu_work_units))
            .max(ratio(usage.log_append_bytes_per_sec, c.log_append_bytes_per_sec))
            .max(ratio(usage.active_requests, c.active_requests))
    }

    /// Computes a tenant's normalized weight `w_i / sum(active_weights)`.
    fn normalized_weight(&self, weight: u32) -> f64 {
        let w = f64::from(weight.max(1));
        let sum = (self.total_weight as f64).max(w);
        w / sum
    }

    /// Effective fair-share fraction under `qos`: `max(normalized_weight, min_share)` capped at `1.0`.
    fn fair_fraction(&self, qos: TenantQos) -> f64 {
        self.normalized_weight(qos.weight).max(qos.min_share).min(1.0)
    }

    /// Protected fraction for sibling `other` under contention:
    /// - When `other` is actively using resources or has queued work, protect its full fair share.
    /// - When `other` is completely idle (`usage == 0 && queued == 0`), protect only its explicit `min_share`
    ///   so active siblings can elastically burst into idle headroom!
    fn protected_sibling_fraction(&self, other: &TenantRecord) -> f64 {
        if other.usage.is_zero() && other.queued == 0 {
            other.qos.min_share.min(self.fair_fraction(other.qos))
        } else {
            self.fair_fraction(other.qos)
        }
    }

    /// Attempts to admit `demand` for `tenant`. Auto-registers unknown tenants with default QoS.
    /// Under contention, refuses over-share tenants with a typed `Anomaly` overload before starving
    /// any under-share tenant.
    pub fn admit(&mut self, tenant: DatabaseId, demand: ResourceDemand) -> Result<()> {
        let TenantRecord { qos, usage, .. } = *self.registered(tenant);
        if demand.is_zero() {
            return Ok(());
        }
        let used = self.total_usage;
        let c = self.capacities;
        if demand.memory_bytes > c.memory_bytes - used.memory_bytes
            || demand.log_append_bytes_per_sec > c.log_append_bytes_per_sec - used.log_append_bytes_per_sec
        {
            self.record_throttle(tenant);
            return Err(Anomaly::overloaded(
                Overload::ShareBytes,
                format!("Node resource capacity reached for tenant {tenant}"),
            ));
        }
        if demand.cpu_work_units > c.cpu_work_units - used.cpu_work_units
            || demand.active_requests > c.active_requests - used.active_requests
        {
            self.record_throttle(tenant);
            return Err(Anomaly::overloaded(
                Overload::Connections,
                format!("Node concurrency or CPU capacity reached for tenant {tenant}"),
            ));
        }

        let max_burst = qos.max_burst;
        let next_usage = usage.saturating_add(demand);
        let next_dom = self.dominant_share(next_usage);
        if next_dom > max_burst + 1e-12 {
            self.record_throttle(tenant);
            return Err(Anomaly::overloaded(
                overload_for_demand(demand),
                format!(
                    "Tenant {tenant} exceeded max_burst ({next_dom:.3} > {max_burst:.3})"
                ),
            ));
        }

        let fair_frac = self.fair_fraction(qos);
        if let Some(overload) = self.check_fair_share_contention(tenant, demand, next_usage, fair_frac) {
            self.record_throttle(tenant);
            return Err(Anomaly::overloaded(
                overload,
                format!(
                    "Tenant {tenant} exceeded DRF fair share under contention (dominant_share={next_dom:.3}, fair={fair_frac:.3})"
                ),
            ));
        }

        let entry = self.registered(tenant);
        entry.usage = next_usage;
        entry.admitted = entry.admitted.saturating_add(1);
        self.total_usage = used.saturating_add(demand);
        Ok(())
    }

    fn check_fair_share_contention(
        &self,
        tenant: DatabaseId,
        demand: ResourceDemand,
        next_usage: ResourceDemand,
        fair_frac: f64,
    ) -> Option<Overload> {
        let dims: [(u64, u64, u64, u64, Overload, fn(&ResourceDemand) -> u64); 4] = [
            (demand.memory_bytes, next_usage.memory_bytes, self.total_usage.memory_bytes, self.capacities.memory_bytes, Overload::ShareBytes, |d| d.memory_bytes),
            (demand.log_append_bytes_per_sec, next_usage.log_append_bytes_per_sec, self.total_usage.log_append_bytes_per_sec, self.capacities.log_append_bytes_per_sec, Overload::ShareBytes, |d| d.log_append_bytes_per_sec),
            (demand.cpu_work_units, next_usage.cpu_work_units, self.total_usage.cpu_work_units, self.capacities.cpu_work_units, Overload::Connections, |d| d.cpu_work_units),
            (demand.active_requests, next_usage.active_requests, self.total_usage.active_requests, self.capacities.active_requests, Overload::Connections, |d| d.active_requests),
        ];

        for (req, next_u, total_u, cap, overload, get) in dims {
            if req == 0 || cap == 0 {
                continue;
            }
            let fair_cap = ((cap as f64) * fair_frac).floor() as u64;
            if next_u <= fair_cap {
                // Under-share on this dimension is always admitted!
                continue;
            }
            // Over-share on this dimension: protect active siblings' unused fair shares (and idle siblings' min_share).
            let protected_other: u64 = self.tenants.iter()
                .filter(|&(&id, _)| id != tenant)
                .map(|(_, other)| {
                    let other_floor = ((cap as f64) * self.protected_sibling_fraction(other)).floor() as u64;
                    other_floor.saturating_sub(get(&other.usage))
                })
                .fold(0u64, u64::saturating_add);
            if protected_other > cap - total_u - req {
                return Some(overload);
            }
        }
        None
    }

    fn record_throttle(&mut self, tenant: DatabaseId) {
        if let Some(entry) = self.tenants.get_mut(&tenant) {
            entry.throttled = entry.throttled.saturating_add(1);
        }
    }

    /// Releases previously admitted `demand` for `tenant`.
    pub fn release(&mut self, tenant: DatabaseId, demand: ResourceDemand) {
        if let Some(entry) = self.tenants.get_mut(&tenant) {
            let released = ResourceDemand {
                memory_bytes: demand.memory_bytes.min(entry.usage.memory_bytes),
                cpu_work_units: demand.cpu_work_units.min(entry.usage.cpu_work_units),
                log_append_bytes_per_sec: demand.log_append_bytes_per_sec.min(entry.usage.log_append_bytes_per_sec),
                active_requests: demand.active_requests.min(entry.usage.active_requests),
            };
            entry.usage = entry.usage.saturating_sub(released);
            self.total_usage = self.total_usage.saturating_sub(released);
        }
    }

    /// Enqueues one unit of pending work for `tenant` in the DRF/DRR fair scheduler.
    pub fn enqueue(&mut self, tenant: DatabaseId) {
        let entry = self.registered(tenant);
        let newly_queued = entry.queued == 0;
        entry.queued = entry.queued.saturating_add(1);
        if newly_queued {
            self.drr_ring.push_back(tenant);
        }
    }

    fn weighted_dominant_share(&self, entry: &TenantRecord) -> f64 {
        self.dominant_share(entry.usage) / self.normalized_weight(entry.qos.weight)
    }

    /// Schedules among tenants with the lowest weighted dominant share.
    /// Non-finite costs leave the queue untouched.
    pub fn next_scheduled(&mut self, cost: f64) -> Option<DatabaseId> {
        if !cost.is_finite() {
            return None;
        }
        let cost = cost.max(0.01);
        // A tenant leaves the ring when it is deregistered, so each queued tenant has a record.
        let minimum = self.drr_ring.iter()
            .filter_map(|id| self.tenants.get(id))
            .map(|entry| self.weighted_dominant_share(entry))
            .reduce(f64::min)?;
        let eligible = |gov: &Self, entry: &TenantRecord| gov.weighted_dominant_share(entry) <= minimum + 1e-9;

        // Advance all tied tenants by the same number of whole rounds.
        // Spend outstanding credit first, even when a sibling has a higher share.
        let (index, rounds) = self.drr_ring.iter().enumerate()
            .filter_map(|(index, id)| Some((index, self.tenants.get(id)?)))
            .filter(|&(_, entry)| eligible(self, entry))
            .map(|(index, entry)| {
                let quantum = self.drr_quantum * f64::from(entry.qos.weight);
                let missing = (cost - entry.deficit - 1e-12).max(0.0);
                (index, (missing / quantum).ceil())
            })
            .min_by(|a, b| a.1.total_cmp(&b.1))?;
        if rounds > 0.0 {
            for id in &self.drr_ring {
                if self.tenants.get(id).is_some_and(|entry| eligible(self, entry))
                    && let Some(entry) = self.tenants.get_mut(id)
                {
                    let quantum = self.drr_quantum * f64::from(entry.qos.weight);
                    entry.deficit = (entry.deficit + rounds * quantum).min(f64::MAX);
                }
            }
        }

        let tenant = self.drr_ring.remove(index)?;
        let entry = self.tenants.get_mut(&tenant)?;
        entry.queued -= 1;
        if entry.queued == 0 {
            entry.deficit = 0.0;
        } else {
            entry.deficit = (entry.deficit - cost).max(0.0);
            self.drr_ring.push_back(tenant);
        }
        Some(tenant)
    }

    pub fn stats(&self, tenant: DatabaseId) -> Option<TenantQosStats> {
        let entry = self.tenants.get(&tenant)?;
        let dominant_share = self.dominant_share(entry.usage);
        let weighted_dominant_share = dominant_share / self.normalized_weight(entry.qos.weight);
        Some(TenantQosStats {
            tenant,
            qos: entry.qos,
            usage: entry.usage,
            dominant_share,
            weighted_dominant_share,
            deficit: entry.deficit,
            admitted: entry.admitted,
            throttled: entry.throttled,
        })
    }
}

fn overload_for_demand(demand: ResourceDemand) -> Overload {
    if demand.memory_bytes > 0 || demand.log_append_bytes_per_sec > 0 {
        Overload::ShareBytes
    } else {
        Overload::Connections
    }
}

/// Thread-safe shared wrapper around [`QosGovernor`] for process/node assembly.
#[derive(Debug)]
pub struct SharedQosGovernor {
    inner: Mutex<QosGovernor>,
}

/// RAII lease releasing a tenant's admitted [`ResourceDemand`] on drop.
#[derive(Debug)]
pub struct QosLease {
    governor: Arc<SharedQosGovernor>,
    registration: Arc<Registration>,
    tenant: DatabaseId,
    demand: ResourceDemand,
}

impl Drop for QosLease {
    fn drop(&mut self) {
        self.governor.release(self);
    }
}

impl SharedQosGovernor {
    pub fn new(capacities: ResourceCapacities) -> Arc<Self> {
        Arc::new(Self { inner: Mutex::new(QosGovernor::new(capacities)) })
    }

    pub fn register(&self, tenant: DatabaseId, qos: TenantQos) {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).register(tenant, qos);
    }

    pub fn deregister(&self, tenant: DatabaseId) {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).deregister(tenant);
    }

    pub fn admit_lease(self: &Arc<Self>, tenant: DatabaseId, demand: ResourceDemand) -> Result<QosLease> {
        let mut governor = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        governor.admit(tenant, demand)?;
        let registration = Arc::clone(&governor.registered(tenant).registration);
        Ok(QosLease { governor: Arc::clone(self), registration, tenant, demand })
    }

    pub fn admit_request(self: &Arc<Self>, tenant: DatabaseId) -> Result<QosLease> {
        self.admit_lease(tenant, ResourceDemand::request(1))
    }

    fn release(&self, lease: &QosLease) {
        let mut governor = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if governor.tenants.get(&lease.tenant).is_some_and(|entry| {
            Arc::ptr_eq(&entry.registration, &lease.registration)
        }) {
            governor.release(lease.tenant, lease.demand);
        }
    }

    pub fn stats(&self, tenant: DatabaseId) -> Option<TenantQosStats> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).stats(tenant)
    }

    pub fn active_tenants(&self) -> usize {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).active_tenants()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::error::{BusyKind, Kind};

    fn db(n: u64) -> DatabaseId { DatabaseId::from_log_number(u128::from(n)) }

    #[test]
    fn maximum_capacity_still_enforces_remaining_headroom() {
        let mut gov = QosGovernor::new(ResourceCapacities {
            memory_bytes: u64::MAX,
            cpu_work_units: u64::MAX,
            log_append_bytes_per_sec: u64::MAX,
            active_requests: u64::MAX,
        });
        let full = ResourceDemand {
            memory_bytes: u64::MAX,
            cpu_work_units: u64::MAX,
            log_append_bytes_per_sec: u64::MAX,
            active_requests: u64::MAX,
        };
        gov.admit(db(1), full).unwrap();
        for extra in [
            ResourceDemand { memory_bytes: 1, ..Default::default() },
            ResourceDemand { cpu_work_units: 1, ..Default::default() },
            ResourceDemand { log_append_bytes_per_sec: 1, ..Default::default() },
            ResourceDemand::request(1),
        ] {
            assert!(gov.admit(db(1), extra).is_err());
            gov.release(db(1), extra);
            gov.admit(db(1), extra).unwrap();
            assert_eq!(gov.total_usage(), full);
        }
        gov.release(db(1), full);
        gov.admit(db(2), ResourceDemand::request(1)).unwrap();
        assert!(gov.admit(db(1), ResourceDemand::request(u64::MAX - 1)).is_err());
        assert_eq!(gov.total_usage(), ResourceDemand::request(1));
    }

    #[test]
    fn noisy_neighbor_bursting_10x_cannot_starve_sibling_drf_share() {
        let caps = ResourceCapacities {
            memory_bytes: 1_000,
            cpu_work_units: 100,
            log_append_bytes_per_sec: 10_000,
            active_requests: 20,
        };
        let mut gov = QosGovernor::new(caps);
        gov.register(db(1), TenantQos::default());
        gov.register(db(2), TenantQos::default());

        // Tenant B is active with a small baseline (1 request, 100 memory, 10 cpu, 1000 log bps).
        let b_base = ResourceDemand {
            memory_bytes: 100,
            cpu_work_units: 10,
            log_append_bytes_per_sec: 1_000,
            active_requests: 1,
        };
        gov.admit(db(2), b_base).unwrap();

        // Tenant A attempts to burst 10x on requests & log bandwidth: capped at its 50% fair share!
        let mut a_admitted = 0;
        let mut a_throttled = 0;
        for _ in 0..100 {
            match gov.admit(db(1), ResourceDemand {
                memory_bytes: 0,
                cpu_work_units: 5,
                log_append_bytes_per_sec: 500,
                active_requests: 1,
            }) {
                Ok(()) => a_admitted += 1,
                Err(err) => {
                    assert!(matches!(err.code.kind, Kind::Busy(BusyKind::Overloaded(_))));
                    a_throttled += 1;
                }
            }
        }
        assert_eq!(a_admitted, 10, "A gets its full 50% fair share (10/20 requests, 50/100 cpu, 5000/10000 log)");
        assert_eq!(a_throttled, 90);

        // Tenant B still receives its full remaining 50% fair share across all 4 dimensions!
        gov.admit(db(2), ResourceDemand {
            memory_bytes: 400,
            cpu_work_units: 40,
            log_append_bytes_per_sec: 4_000,
            active_requests: 9,
        }).expect("under-share tenant B must never be starved by tenant A's burst");
        assert_eq!(gov.stats(db(2)).unwrap().usage.active_requests, 10);
    }

    #[test]
    fn uncontended_tenant_bursts_elastically_into_idle_headroom_and_deregistration_frees_weight() {
        let caps = ResourceCapacities {
            memory_bytes: 1_000,
            cpu_work_units: 100,
            log_append_bytes_per_sec: 1_000,
            active_requests: 10,
        };
        let mut gov = QosGovernor::new(caps);
        gov.register(db(1), TenantQos { weight: 1, min_share: 0.0, max_burst: 1.0 });
        gov.register(db(2), TenantQos { weight: 1, min_share: 0.0, max_burst: 1.0 });

        // Because db(2) is completely idle with min_share=0, db(1) can elastically burst to 100% of capacity!
        gov.admit(db(1), ResourceDemand {
            memory_bytes: 900,
            cpu_work_units: 90,
            log_append_bytes_per_sec: 900,
            active_requests: 9,
        }).expect("elastic burst into idle headroom");
        assert_eq!(gov.stats(db(1)).unwrap().dominant_share, 0.9);

        // Deregistering db(1) cleanly releases all tracked usage and removes its weight.
        gov.deregister(db(1));
        assert_eq!(gov.active_tenants(), 1);
        assert_eq!(gov.total_usage(), ResourceDemand::default());
    }

    #[test]
    fn tied_tenants_spend_weighted_deficits_before_starting_another_round() {
        for with_busy_sibling in [false, true] {
            let mut gov = QosGovernor::new(ResourceCapacities::default());
            gov.register(db(1), TenantQos { weight: 3, ..Default::default() });
            for _ in 0..12 {
                gov.enqueue(db(1));
                gov.enqueue(db(2));
            }
            if with_busy_sibling {
                gov.admit(db(3), ResourceDemand::request(1)).unwrap();
                gov.enqueue(db(3));
            }
            let served: Vec<_> = (0..12).map(|_| gov.next_scheduled(1.0).unwrap()).collect();
            assert_eq!(served.iter().filter(|&&id| id == db(1)).count(), 9);
            assert_eq!(served.iter().filter(|&&id| id == db(2)).count(), 3);
        }
    }

    #[test]
    fn scheduling_skips_empty_rounds_and_clears_credit_when_drained() {
        let mut gov = QosGovernor::new(ResourceCapacities::default());
        gov.register(db(1), TenantQos { weight: 3, ..Default::default() });
        gov.enqueue(db(2));
        gov.enqueue(db(1));
        assert_eq!(gov.next_scheduled(f64::INFINITY), None);
        assert_eq!(gov.next_scheduled(f64::NAN), None);
        assert_eq!(gov.next_scheduled(1_000_000_000_000.0), Some(db(1)));
        assert_eq!(gov.stats(db(1)).unwrap().deficit, 0.0);
        assert_eq!(gov.stats(db(2)).unwrap().deficit, 333_333_333_334.0);
        assert_eq!(gov.next_scheduled(1.0), Some(db(2)));
        assert_eq!(gov.stats(db(2)).unwrap().deficit, 0.0);
        assert_eq!(gov.next_scheduled(1.0), None);
    }

    #[test]
    fn deficit_round_robin_and_drf_prevent_burst_starvation() {
        let caps = ResourceCapacities {
            memory_bytes: 1_000,
            cpu_work_units: 100,
            log_append_bytes_per_sec: 1_000,
            active_requests: 100,
        };
        let mut gov = QosGovernor::new(caps);
        gov.register(db(1), TenantQos { weight: 1, min_share: 0.0, max_burst: 1.0 });
        gov.register(db(2), TenantQos { weight: 1, min_share: 0.0, max_burst: 1.0 });

        // Tenant A floods 10 queued tasks; Tenant B enqueues 3.
        for _ in 0..10 { gov.enqueue(db(1)); }
        for _ in 0..3 { gov.enqueue(db(2)); }

        let mut served = Vec::new();
        for _ in 0..6 {
            served.push(gov.next_scheduled(1.0).unwrap());
        }
        // DRR alternates fairly: B gets all 3 of its tasks within the first 6 slots despite A's 10-task burst!
        assert_eq!(served, vec![db(1), db(2), db(1), db(2), db(1), db(2)]);
    }

    #[test]
    fn a_retired_lease_cannot_release_a_reopened_tenants_capacity() {
        let gov = SharedQosGovernor::new(ResourceCapacities {
            memory_bytes: 1_000,
            cpu_work_units: 100,
            log_append_bytes_per_sec: 1_000,
            active_requests: 1,
        });
        let retired = gov.admit_request(db(1)).unwrap();
        gov.deregister(db(1));
        let current = gov.admit_request(db(1)).unwrap();
        drop(retired);
        assert_eq!(gov.stats(db(1)).unwrap().usage.active_requests, 1);
        assert!(gov.admit_request(db(2)).is_err());
        gov.register(db(1), TenantQos::default());
        drop(current);
        assert_eq!(gov.stats(db(1)).unwrap().usage.active_requests, 0);
        assert!(gov.admit_request(db(2)).is_ok());
    }

    #[test]
    fn shared_governor_lease_releases_automatically_on_drop() {
        let gov = SharedQosGovernor::new(ResourceCapacities {
            memory_bytes: 1_000,
            cpu_work_units: 100,
            log_append_bytes_per_sec: 1_000,
            active_requests: 2,
        });
        let l1 = gov.admit_request(db(1)).unwrap();
        let l2 = gov.admit_request(db(1)).unwrap();
        assert!(gov.admit_request(db(1)).is_err());
        drop(l1);
        let l3 = gov.admit_request(db(2)).unwrap();
        drop((l2, l3));
        assert_eq!(gov.stats(db(1)).unwrap().usage.active_requests, 0);
        assert_eq!(gov.stats(db(2)).unwrap().usage.active_requests, 0);
    }
}
