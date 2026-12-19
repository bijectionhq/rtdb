//! Multi-tenant dynamic fair-share memory pool backed by a shared root [`MemoryBudget`].
//!
//! Each active tenant receives a dynamic guaranteed floor `total * weight / sum(active_weights)`
//! plus elastic bursting into unused headroom. Under contention, over-share tenants are refused
//! before any under-share tenant can be starved, and dropping a tenant's budget/reservations
//! cleanly deregisters it on park or eviction.
//!
//! Each tenant's fair share is a quota (Logkeeper `Budget.slots`) inside the root's installed total, and the weighted
//! shares sum within it, so a tenant within its share is never refused by the root (`Budget.quotas_compose`). Every
//! admission here (the burst cap, the fair share, the elastic headroom) decides by `rtdb_value::budget::count_admits`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use rtdb_value::coord::DatabaseId;
use rtdb_value::{budget::count_admits, error::{Anomaly, Result}};

use crate::memory::{FairShareHook, MemoryBudget, MemoryReservation};

/// Per-tenant fair-share configuration inside a [`FairMemoryPool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantMemoryConfig {
    /// Relative share weight (values of 0 are clamped to 1).
    pub weight: u32,
    /// Optional explicit floor in bytes. When `None`, the tenant's full dynamic fair share
    /// `total * weight / sum(active_weights)` is protected from sibling bursts. When `Some(floor)`,
    /// siblings may elastically burst into `fair_share - floor` while this tenant is idle.
    pub min_share_bytes: Option<usize>,
    /// Optional hard burst ceiling in bytes for this tenant.
    pub max_burst_bytes: Option<usize>,
}

impl Default for TenantMemoryConfig {
    fn default() -> Self {
        Self { weight: 1, min_share_bytes: None, max_burst_bytes: None }
    }
}

/// Point-in-time accounting snapshot for one tenant in a [`FairMemoryPool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TenantMemorySnapshot {
    pub tenant: DatabaseId,
    pub weight: u32,
    pub used_bytes: usize,
    pub fair_share_bytes: usize,
    pub refused_count: u64,
    pub handles: usize,
}

#[derive(Debug)]
struct TenantEntry {
    config: TenantMemoryConfig,
    used_bytes: usize,
    handles: usize,
    refused_count: u64,
}

#[derive(Debug, Default)]
struct FairState {
    tenants: BTreeMap<DatabaseId, TenantEntry>,
    total_weight: u64,
    total_tracked_bytes: usize,
}

impl FairState {
    fn fair_share(&self, total_bytes: usize, weight: u32) -> usize {
        let w = u64::from(weight.max(1));
        let sum = self.total_weight.max(w);
        ((total_bytes as u128).saturating_mul(w as u128) / (sum as u128)) as usize
    }

    fn protected_floor(&self, total_bytes: usize, entry: &TenantEntry) -> usize {
        let fair = self.fair_share(total_bytes, entry.config.weight);
        match entry.config.min_share_bytes {
            Some(min_share) => min_share.min(fair),
            None => fair,
        }
    }

    fn protected_other_bytes(&self, total_bytes: usize, exclude: DatabaseId) -> usize {
        self.tenants.iter()
            .filter(|&(&id, _)| id != exclude)
            .map(|(_, entry)| self.protected_floor(total_bytes, entry).saturating_sub(entry.used_bytes))
            .fold(0usize, usize::saturating_add)
    }

    fn available_for(&self, root: &MemoryBudget, tenant: DatabaseId) -> usize {
        let total = root.limit_bytes();
        let total_used = root.used_bytes().max(self.total_tracked_bytes);
        let root_avail = total.saturating_sub(total_used);
        let Some(entry) = self.tenants.get(&tenant) else {
            return root_avail;
        };
        let fair = self.fair_share(total, entry.config.weight);
        let protected_other = self.protected_other_bytes(total, tenant);
        let elastic_headroom = total.saturating_sub(total_used).saturating_sub(protected_other);
        let under_share_room = fair.saturating_sub(entry.used_bytes).min(root_avail);
        let uncapped = under_share_room.max(elastic_headroom).min(root_avail);
        match entry.config.max_burst_bytes {
            Some(cap) => uncapped.min(cap.saturating_sub(entry.used_bytes)),
            None => uncapped,
        }
    }
}

/// Passive dynamic fair-share memory pool coordinating per-database child [`MemoryBudget`]s
/// over one shared root [`MemoryBudget`].
#[derive(Debug)]
pub struct FairMemoryPool {
    root: Arc<MemoryBudget>,
    state: Mutex<FairState>,
}

impl FairMemoryPool {
    pub fn new(root: Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(Self { root, state: Mutex::new(FairState::default()) })
    }

    pub fn root(&self) -> &Arc<MemoryBudget> {
        &self.root
    }

    /// Registers (or attaches to) `tenant` with default equal weight and returns its RAII [`TenantMemoryShare`].
    pub fn tenant(self: &Arc<Self>, tenant: DatabaseId) -> TenantMemoryShare {
        self.tenant_with(tenant, TenantMemoryConfig::default())
    }

    /// Registers (or updates) `tenant` with `config` and returns its RAII [`TenantMemoryShare`].
    pub fn tenant_with(self: &Arc<Self>, tenant: DatabaseId, config: TenantMemoryConfig) -> TenantMemoryShare {
        let weight = config.weight.max(1);
        let normalized = TenantMemoryConfig { weight, ..config };
        {
            let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            let state = &mut *guard;
            match state.tenants.get_mut(&tenant) {
                Some(entry) => {
                    let old_weight = u64::from(entry.config.weight);
                    let new_weight = u64::from(normalized.weight);
                    state.total_weight = state.total_weight.saturating_sub(old_weight).saturating_add(new_weight);
                    entry.config = normalized;
                    entry.handles += 1;
                }
                None => {
                    state.total_weight = state.total_weight.saturating_add(u64::from(normalized.weight));
                    state.tenants.insert(tenant, TenantEntry {
                        config: normalized,
                        used_bytes: 0,
                        handles: 1,
                        refused_count: 0,
                    });
                }
            }
        }
        let hook = Arc::new(TenantFairHook { pool: Arc::clone(self), tenant });
        let budget = self.root.scope_with_fair_hook(hook);
        TenantMemoryShare { pool: Arc::clone(self), tenant, budget }
    }

    /// Convenience returning a per-DB fair-share [`MemoryBudget`] whose drop deregisters `tenant`.
    pub fn tenant_budget(self: &Arc<Self>, tenant: DatabaseId) -> Arc<MemoryBudget> {
        self.tenant(tenant).into_budget()
    }

    /// Updates a registered tenant's fair-share weights/limits dynamically.
    pub fn set_config(&self, tenant: DatabaseId, config: TenantMemoryConfig) {
        let weight = config.weight.max(1);
        let normalized = TenantMemoryConfig { weight, ..config };
        let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = &mut *guard;
        if let Some(entry) = state.tenants.get_mut(&tenant) {
            let old_weight = u64::from(entry.config.weight);
            state.total_weight = state.total_weight.saturating_sub(old_weight).saturating_add(u64::from(weight));
            entry.config = normalized;
        }
    }

    pub fn active_tenants(&self) -> usize {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).tenants.len()
    }

    pub fn fair_share_bytes(&self, tenant: DatabaseId) -> usize {
        let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(entry) = state.tenants.get(&tenant) else { return 0 };
        state.fair_share(self.root.limit_bytes(), entry.config.weight)
    }

    pub fn tenant_used_bytes(&self, tenant: DatabaseId) -> usize {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
            .tenants.get(&tenant).map_or(0, |entry| entry.used_bytes)
    }

    pub fn snapshot(&self) -> Vec<TenantMemorySnapshot> {
        let total = self.root.limit_bytes();
        let state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.tenants.iter().map(|(&tenant, entry)| TenantMemorySnapshot {
            tenant,
            weight: entry.config.weight,
            used_bytes: entry.used_bytes,
            fair_share_bytes: state.fair_share(total, entry.config.weight),
            refused_count: entry.refused_count,
            handles: entry.handles,
        }).collect()
    }

    fn admit_tenant(&self, tenant: DatabaseId, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let total = self.root.limit_bytes();
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let total_used = self.root.used_bytes().max(state.total_tracked_bytes);
        let Some((fair, current_used, max_burst)) = state.tenants.get(&tenant).map(|entry| {
            (state.fair_share(total, entry.config.weight), entry.used_bytes, entry.config.max_burst_bytes)
        }) else {
            return Ok(());
        };
        let Some(next_used) = current_used.checked_add(bytes) else {
            if let Some(entry) = state.tenants.get_mut(&tenant) {
                entry.refused_count += 1;
            }
            return Err(Anomaly::from_code(
                crate::errors::MEMORY_BUDGET_EXCEEDED,
                format!("Tenant {tenant} memory reservation overflowed addressable memory"),
            ));
        };
        if max_burst.is_some_and(|cap| !count_admits(current_used, bytes, cap)) {
            if let Some(entry) = state.tenants.get_mut(&tenant) {
                entry.refused_count += 1;
            }
            return Err(Anomaly::from_code(
                crate::errors::MEMORY_BUDGET_EXCEEDED,
                format!("Tenant {tenant} exceeded its configured max_burst memory limit ({next_used} > {max_burst:?})"),
            ));
        }
        let within_fair_share = count_admits(current_used, bytes, fair);
        if !within_fair_share {
            let protected_other = state.protected_other_bytes(total, tenant);
            let elastic_headroom = total.saturating_sub(total_used).saturating_sub(protected_other);
            if !count_admits(0, bytes, elastic_headroom) {
                if let Some(entry) = state.tenants.get_mut(&tenant) {
                    entry.refused_count += 1;
                }
                return Err(Anomaly::from_code(
                    crate::errors::MEMORY_BUDGET_EXCEEDED,
                    format!(
                        "Tenant {tenant} fair-share memory contention: requested {bytes} bytes (next {next_used} > fair {fair}, protected sibling floors {protected_other}, pool limit {total})"
                    ),
                ));
            }
        }
        if let Some(entry) = state.tenants.get_mut(&tenant) {
            entry.used_bytes = next_used;
            state.total_tracked_bytes = state.total_tracked_bytes.saturating_add(bytes);
        }
        Ok(())
    }

    fn release_tenant(&self, tenant: DatabaseId, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = &mut *guard;
        let remove = if let Some(entry) = state.tenants.get_mut(&tenant) {
            let released = bytes.min(entry.used_bytes);
            entry.used_bytes -= released;
            state.total_tracked_bytes = state.total_tracked_bytes.saturating_sub(released);
            entry.handles == 0 && entry.used_bytes == 0
        } else {
            false
        };
        if remove && let Some(entry) = state.tenants.remove(&tenant) {
            state.total_weight = state.total_weight.saturating_sub(u64::from(entry.config.weight));
        }
    }

    fn deregister_handle(&self, tenant: DatabaseId) {
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let remove = if let Some(entry) = state.tenants.get_mut(&tenant) {
            entry.handles = entry.handles.saturating_sub(1);
            entry.handles == 0 && entry.used_bytes == 0
        } else {
            false
        };
        if remove && let Some(entry) = state.tenants.remove(&tenant) {
            state.total_weight = state.total_weight.saturating_sub(u64::from(entry.config.weight));
        }
    }
}

#[derive(Debug)]
struct TenantFairHook {
    pool: Arc<FairMemoryPool>,
    tenant: DatabaseId,
}

impl FairShareHook for TenantFairHook {
    fn admit(&self, bytes: usize) -> Result<()> {
        self.pool.admit_tenant(self.tenant, bytes)
    }

    fn release(&self, bytes: usize) {
        self.pool.release_tenant(self.tenant, bytes);
    }

    fn available_bytes(&self) -> usize {
        let state = self.pool.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.available_for(&self.pool.root, self.tenant)
    }
}

impl Drop for TenantFairHook {
    fn drop(&mut self) {
        self.pool.deregister_handle(self.tenant);
    }
}

/// Per-tenant handle backed by a [`FairMemoryPool`]. Dropping this handle and its last
/// retained [`MemoryReservation`] automatically deregisters the tenant from the pool.
#[derive(Clone, Debug)]
pub struct TenantMemoryShare {
    pool: Arc<FairMemoryPool>,
    tenant: DatabaseId,
    budget: Arc<MemoryBudget>,
}

impl TenantMemoryShare {
    pub fn tenant(&self) -> DatabaseId { self.tenant }
    pub fn budget(&self) -> &Arc<MemoryBudget> { &self.budget }
    pub fn into_budget(self) -> Arc<MemoryBudget> { self.budget }
    pub fn reserve(&self, bytes: usize) -> Result<Arc<MemoryReservation>> { self.budget.reserve(bytes) }
    pub fn try_reserve(&self, bytes: usize) -> Option<Arc<MemoryReservation>> { self.budget.try_reserve(bytes) }
    pub fn used_bytes(&self) -> usize { self.pool.tenant_used_bytes(self.tenant) }
    pub fn fair_share_bytes(&self) -> usize { self.pool.fair_share_bytes(self.tenant) }
    pub fn available_bytes(&self) -> usize { self.budget.available_bytes() }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn db(n: u64) -> DatabaseId { DatabaseId::from_log_number(u128::from(n)) }

    #[test]
    fn maximum_pool_limit_preserves_sibling_headroom() {
        let pool = FairMemoryPool::new(MemoryBudget::new(usize::MAX));
        let tenant = pool.tenant(db(1));
        let sibling = pool.tenant(db(2));
        let available = tenant.available_bytes();
        assert_eq!(available, usize::MAX - sibling.fair_share_bytes());
        assert!(tenant.reserve(available + 1).is_err());
        let _burst = tenant.reserve(available).unwrap();
        let _floor = sibling.reserve(sibling.fair_share_bytes()).unwrap();
        assert_eq!(tenant.available_bytes(), 0);
    }

    #[test]
    fn noisy_neighbor_bursting_10x_cannot_starve_sibling_guaranteed_floor() {
        let root = MemoryBudget::new(1000);
        let pool = FairMemoryPool::new(Arc::clone(&root));
        let tenant_a = pool.tenant(db(1));
        let tenant_b = pool.tenant(db(2));
        assert_eq!(tenant_a.fair_share_bytes(), 500);
        assert_eq!(tenant_b.fair_share_bytes(), 500);

        // Tenant A attempts to burst 10x in chunks: allowed up to its 500-byte fair share, then refused!
        let mut a_holds = Vec::new();
        for _ in 0..50 {
            if let Ok(lease) = tenant_a.reserve(100) {
                a_holds.push(lease);
            }
        }
        assert_eq!(tenant_a.used_bytes(), 500);
        assert!(tenant_a.reserve(1).is_err(), "over-share tenant must be refused under contention");

        // Tenant B is guaranteed its full 500-byte floor despite Tenant A's burst!
        let b_lease = tenant_b.reserve(500).expect("under-share tenant B must never be starved");
        assert_eq!(tenant_b.used_bytes(), 500);
        assert_eq!(root.used_bytes(), 1000);

        drop(a_holds);
        drop(b_lease);
        assert_eq!(root.used_bytes(), 0);
    }

    #[test]
    fn single_tenant_elastically_bursts_into_idle_headroom_and_deregistration_restores_headroom() {
        let root = MemoryBudget::new(1000);
        let pool = FairMemoryPool::new(Arc::clone(&root));
        let tenant_a = pool.tenant(db(1));
        assert_eq!(tenant_a.fair_share_bytes(), 1000);
        let burst = tenant_a.reserve(950).expect("alone, tenant A bursts into 95% of idle headroom");
        assert_eq!(tenant_a.used_bytes(), 950);

        // Tenant B arrives while A is already over-share: A is refused immediately, while B can claim freed bytes.
        let tenant_b = pool.tenant(db(2));
        assert_eq!(tenant_a.fair_share_bytes(), 500);
        assert_eq!(tenant_b.fair_share_bytes(), 500);
        assert!(tenant_a.reserve(10).is_err(), "over-share A is refused immediately when B is active");
        let b_small = tenant_b.reserve(50).expect("under-share B claims remaining headroom");

        // Park/evict B: dropping B's reservation and handle cleanly deregisters B.
        drop(b_small);
        drop(tenant_b);
        assert_eq!(pool.active_tenants(), 1);
        assert_eq!(tenant_a.fair_share_bytes(), 1000);
        let more = tenant_a.reserve(50).expect("after B deregisters, A bursts to 100% again");
        assert_eq!(tenant_a.used_bytes(), 1000);

        drop((burst, more, tenant_a));
        assert_eq!(pool.active_tenants(), 0);
        assert_eq!(root.used_bytes(), 0);
    }

    #[test]
    fn weighted_floors_and_elastic_burst_over_min_share_work_precisely() {
        let root = MemoryBudget::new(1000);
        let pool = FairMemoryPool::new(Arc::clone(&root));
        let heavy = pool.tenant_with(db(1), TenantMemoryConfig { weight: 3, min_share_bytes: None, max_burst_bytes: None });
        let light = pool.tenant_with(db(2), TenantMemoryConfig { weight: 1, min_share_bytes: Some(100), max_burst_bytes: None });

        assert_eq!(heavy.fair_share_bytes(), 750);
        assert_eq!(light.fair_share_bytes(), 250);

        // Light only protects a 100-byte minimum floor while idle, so heavy can elastically burst to 900 bytes!
        let h1 = heavy.reserve(900).expect("heavy bursts into light's unprotected headroom");
        assert!(heavy.reserve(1).is_err(), "light's 100-byte floor remains strictly protected");
        let l1 = light.reserve(100).expect("light always gets its protected floor");
        drop((h1, l1));
        assert_eq!(root.used_bytes(), 0);
    }
}
