use std::{collections::BTreeMap, num::NonZeroU64, time::{Duration, Instant}};

use futures::{StreamExt, stream};
use rtdb_directory::{Directory, MemberId, MemberPool, MemberRecord, now_ms};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{admin::move_from_holding, control::{self, ControlKey, Request, Response}};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct LoadVector {
    #[serde(default)]
    pub write_bytes_per_second: u64,
    #[serde(default)]
    pub query_cpu_millis_per_second: u64,
    pub tail_bytes: u64,
    pub cache_bytes: u64,
}

impl LoadVector {
    fn dimensions(self) -> [u64; 4] {
        [self.write_bytes_per_second, self.query_cpu_millis_per_second, self.tail_bytes, self.cache_bytes]
    }

    fn plus(self, other: Self) -> Self {
        Self { write_bytes_per_second: self.write_bytes_per_second.saturating_add(other.write_bytes_per_second),
            query_cpu_millis_per_second: self.query_cpu_millis_per_second.saturating_add(other.query_cpu_millis_per_second),
            tail_bytes: self.tail_bytes.saturating_add(other.tail_bytes),
            cache_bytes: self.cache_bytes.saturating_add(other.cache_bytes) }
    }
    fn minus(self, other: Self) -> Self {
        Self { write_bytes_per_second: self.write_bytes_per_second.saturating_sub(other.write_bytes_per_second),
            query_cpu_millis_per_second: self.query_cpu_millis_per_second.saturating_sub(other.query_cpu_millis_per_second),
            tail_bytes: self.tail_bytes.saturating_sub(other.tail_bytes),
            cache_bytes: self.cache_bytes.saturating_sub(other.cache_bytes) }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct HoldingLoad {
    pub name: String,
    pub deployment: String,
    pub epoch: u64,
    pub load: LoadVector,
    #[serde(default)]
    pub submitted_bytes: Option<u64>,
    #[serde(default)]
    pub query_cpu_nanos: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LoadLimits {
    pub write_bytes_per_second: Option<NonZeroU64>,
    pub query_cpu_millis_per_second: Option<NonZeroU64>,
    pub tail_bytes: Option<NonZeroU64>,
    pub cache_bytes: Option<NonZeroU64>,
}

impl LoadLimits {
    fn dimensions(self) -> [Option<NonZeroU64>; 4] {
        [self.write_bytes_per_second, self.query_cpu_millis_per_second, self.tail_bytes, self.cache_bytes]
    }

    pub fn enabled(self) -> bool { self.dimensions().into_iter().any(|limit| limit.is_some()) }

    fn utilization(self, load: LoadVector) -> [f64; 4] {
        let limits = self.dimensions();
        let amounts = load.dimensions();
        std::array::from_fn(|index| limits[index].map_or(0.0, |limit| amounts[index] as f64 / limit.get() as f64))
    }

    fn pressure(self, load: LoadVector) -> f64 {
        self.utilization(load).into_iter().fold(0.0, f64::max)
    }

    fn excess(self, load: LoadVector) -> f64 {
        self.utilization(load).into_iter().map(|dimension| (dimension - 1.0).max(0.0)).sum()
    }

    fn largest_dimension(self, load: LoadVector) -> usize {
        self.utilization(load).into_iter().enumerate()
            .max_by(|(_, left), (_, right)| left.total_cmp(right)).expect("load has dimensions").0
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MeasurePressure {
    pub write_rate: bool,
    pub query_cpu: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadDimension {
    WriteRate,
    QueryCpu,
    TailBytes,
    CacheBytes,
}

impl LoadDimension {
    const ALL: [Self; 4] = [Self::WriteRate, Self::QueryCpu, Self::TailBytes, Self::CacheBytes];

    fn key(self, holding: &HoldingLoad) -> (std::cmp::Reverse<u64>, &str) {
        (std::cmp::Reverse(holding.load.dimensions()[self as usize]), &holding.deployment)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementPressure {
    pub generation: Uuid,
    pub total: LoadVector,
}

const MAX_CANDIDATES: usize = 64;

#[derive(Default)]
pub(crate) struct PressureSamples {
    previous: BTreeMap<(String, u64), Sample>,
    generation: Uuid,
    complete: bool,
    holdings: Vec<HoldingLoad>,
}

struct Sample {
    observed_at: Instant,
    submitted_bytes: Option<u64>,
    query_cpu_nanos: Option<u64>,
}

impl PressureSamples {
    pub(crate) fn observe(&mut self, mut holdings: Vec<HoldingLoad>, observed_at: Instant,
                          measure: MeasurePressure) -> Option<PlacementPressure> {
        self.generation = Uuid::new_v4();
        self.complete = true;
        let mut current = BTreeMap::new();
        let mut total = LoadVector::default();
        for holding in &mut holdings {
            let id = (holding.deployment.clone(), holding.epoch);
            let sample = Sample { observed_at, submitted_bytes: holding.submitted_bytes, query_cpu_nanos: holding.query_cpu_nanos };
            let write = self.previous.get(&id).and_then(|last| {
                rate(sample.submitted_bytes, last.submitted_bytes, observed_at, last.observed_at)
            });
            let cpu = self.previous.get(&id).and_then(|last| {
                rate(sample.query_cpu_nanos, last.query_cpu_nanos, observed_at, last.observed_at)
            });
            holding.load.write_bytes_per_second = write.unwrap_or(0);
            holding.load.query_cpu_millis_per_second = cpu.unwrap_or(0) / 1_000_000;
            self.complete &= (!measure.write_rate || write.is_some()) && (!measure.query_cpu || cpu.is_some());
            total = total.plus(holding.load);
            current.insert(id, sample);
        }
        self.previous = current;
        self.holdings = holdings;
        self.complete.then_some(PlacementPressure { generation: self.generation, total })
    }

    pub(crate) fn candidates(&self, generation: Uuid, dimension: LoadDimension, limit: u16) -> Vec<HoldingLoad> {
        if generation != self.generation || !self.complete || limit == 0 { return Vec::new(); }
        let limit = usize::from(limit).min(MAX_CANDIDATES);
        let mut selected = std::collections::BTreeMap::new();
        for holding in &self.holdings {
            selected.insert(dimension.key(holding), holding);
            if selected.len() > limit { selected.pop_last(); }
        }
        selected.into_values().cloned().collect()
    }
}

fn rate(amount: Option<u64>, prior: Option<u64>, at: Instant, previous: Instant) -> Option<u64> {
    let delta = amount?.checked_sub(prior?)?;
    let nanos = at.saturating_duration_since(previous).as_nanos();
    (nanos > 0).then(|| (u128::from(delta) * 1_000_000_000 / nanos).min(u128::from(u64::MAX)) as u64)
}

async fn probes<'a>(members: impl Iterator<Item = &'a MemberRecord>, key: &ControlKey,
                measure: MeasurePressure) -> BTreeMap<MemberId, PlacementPressure> {
    let candidates = members.filter_map(|member| member.control_address.as_ref().map(|address| (member.id.clone(), address.as_str())));
    stream::iter(candidates).map(|(member, address)| async move {
        let request = Request::PlacementPressure { measure };
        let Response::PlacementPressure { sample: Some(sample) } =
            control::call(address, &request, Duration::from_secs(2), key).await.ok()? else { return None; };
        Some((member, sample))
    }).buffer_unordered(16).filter_map(std::future::ready).collect().await
}

/// Moves a bounded number of placements away from configured resource watermarks.
pub async fn rebalance(directory: &dyn Directory, moves: usize, limits: LoadLimits, key: &ControlKey) -> Result<usize> {
    if !limits.enabled() || moves == 0 { return Ok(0); }
    let members: BTreeMap<_, _> = directory.members().await?.into_iter().map(|member| (member.id.clone(), member)).collect();
    let measure = MeasurePressure { write_rate: limits.write_bytes_per_second.is_some(),
                                    query_cpu: limits.query_cpu_millis_per_second.is_some() };
    let now = now_ms();
    let mut observed = probes(members.values().filter(|member| member.may_receive_placements(now)), key, measure).await;
    let mut sources: Vec<_> = observed.keys().cloned().collect();
    sources.sort_by(|a, b| limits.pressure(observed[b].total).total_cmp(&limits.pressure(observed[a].total)));
    let mut moved = 0;
    for source in sources {
        let pressure = limits.pressure(observed[&source].total);
        if moved == moves || pressure <= 1.0 { continue; }
        let Some(address) = members[&source].control_address.as_deref() else { continue; };
        let sample = observed[&source];
        let dimension = LoadDimension::ALL[limits.largest_dimension(sample.total)];
        let request = Request::PlacementCandidates { generation: sample.generation, dimension, limit: MAX_CANDIDATES as u16 };
        let Ok(Response::PlacementCandidates { holdings }) =
            control::call(address, &request, Duration::from_secs(2), key).await else { continue; };

        for holding in holdings {
            let previous = observed[&source].total;
            if moved == moves || limits.pressure(previous) <= 1.0 { break; }
            if limits.excess(previous.minus(holding.load)) >= limits.excess(previous) { continue; }
            let Some(record) = directory.deployment(&holding.deployment).await? else { continue; };
            if record.epoch != holding.epoch || record.name != holding.name || record.holder.as_ref() != Some(&source) || record.is_resident_idle() { continue; }
            let now = now_ms();
            let candidates: Vec<_> = observed.iter().filter_map(|(target, profile)| {
                let member = &members[target];
                (target != &source && record.may_place_on(member, now)
                    && record.storage_namespaces.is_none_or(|namespaces| member.storage_namespaces == Some(namespaces))
                    && limits.pressure(profile.total.plus(holding.load)) <= 1.0).then_some(member)
            }).collect();
            let ranked = rtdb_affinity::rank(&record.storage_identity(), &candidates, |member| member.id.as_str());
            let Some(target) = ranked.first() else { continue; };
            match move_from_holding(directory, &holding.name, &target.id, Some((&source, holding.epoch)), key).await {
                Ok(()) => {}
                Err(error) if matches!(error.code.as_str(), "rtdb.multi/move-source-changed" | "rtdb.multi/move-in-progress") => return Ok(moved),
                Err(error) => return Err(error),
            }
            observed.get_mut(&source).expect("the source was sampled").total = previous.minus(holding.load);
            let destination = observed.get_mut(&target.id).expect("the target was sampled");
            destination.total = destination.total.plus(holding.load);
            moved += 1;
        }
    }
    Ok(moved)
}

#[derive(Debug, Serialize)]
pub struct PoolCapacity {
    pub measured_load: LoadVector,
    pub eligible_workers_by_zone: BTreeMap<String, usize>,
    pub unmeasured_workers: Vec<MemberId>,
    pub minimum_workers: Option<u64>,
    pub minimum_workers_with_zone_reserve: Option<u64>,
    pub surviving_workers_after_largest_zone_loss: usize,
    pub aggregate_fits_after_one_zone_loss: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct CellCapacity {
    pub planned_zones: u16,
    pub general: PoolCapacity,
    pub isolation: PoolCapacity,
}

fn pool_capacity<'a>(
    members: impl Iterator<Item = &'a MemberRecord>, observed: &BTreeMap<MemberId, PlacementPressure>,
    limits: LoadLimits, planned_zones: u16, now: i64,
) -> PoolCapacity {
    let mut measured_load = LoadVector::default();
    let mut eligible_workers_by_zone = BTreeMap::<String, usize>::new();
    let mut unmeasured_workers = Vec::new();
    for member in members {
        if member.may_receive_placements(now) {
            *eligible_workers_by_zone.entry(member.availability_zone.clone()).or_default() += 1;
        }
        match observed.get(&member.id) {
            Some(sample) => measured_load = measured_load.plus(sample.total),
            None => unmeasured_workers.push(member.id.clone()),
        }
    }
    let minimum_workers = unmeasured_workers.is_empty().then(|| {
        limits.dimensions().into_iter().zip(measured_load.dimensions())
            .filter_map(|(limit, amount)| limit.map(|limit| amount.div_ceil(limit.get())))
            .max().unwrap_or_default()
    });
    let minimum_workers_with_zone_reserve = minimum_workers.map(|workers| {
        workers.saturating_add(workers.div_ceil(u64::from(planned_zones - 1)))
    });
    let eligible = eligible_workers_by_zone.values().sum::<usize>();
    let surviving_workers_after_largest_zone_loss = eligible - eligible_workers_by_zone.values().copied().max().unwrap_or_default();
    PoolCapacity {
        measured_load, eligible_workers_by_zone, unmeasured_workers, minimum_workers, minimum_workers_with_zone_reserve,
        surviving_workers_after_largest_zone_loss,
        aggregate_fits_after_one_zone_loss: minimum_workers.map(|needed| needed <= surviving_workers_after_largest_zone_loss as u64),
    }
}

pub async fn capacity_status(directory: &dyn Directory, limits: LoadLimits, planned_zones: u16, key: &ControlKey) -> Result<CellCapacity> {
    if planned_zones < 2 || !limits.enabled() {
        return Err(Anomaly::incorrect("rtdb.multi/capacity-model", "Capacity status requires at least two planned zones and a positive per-worker resource limit"));
    }
    let now = now_ms();
    let members: Vec<_> = directory.members().await?.into_iter()
        .filter(|member| member.may_hold(now) && member.assigned_writer.is_none()).collect();
    let measure = MeasurePressure { write_rate: limits.write_bytes_per_second.is_some(),
                                    query_cpu: limits.query_cpu_millis_per_second.is_some() };
    if measure.write_rate || measure.query_cpu {
        probes(members.iter(), key, measure).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let observed = probes(members.iter(), key, measure).await;
    let status = |pool| pool_capacity(members.iter().filter(|member| member.pool == pool), &observed, limits, planned_zones, now);
    Ok(CellCapacity { planned_zones, general: status(MemberPool::General), isolation: status(MemberPool::Isolation) })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn holding(deployment: &str, epoch: u64, submitted_bytes: Option<u64>, tail_bytes: u64) -> HoldingLoad {
        HoldingLoad {
            name: deployment.into(),
            deployment: deployment.into(),
            epoch,
            load: LoadVector { tail_bytes, ..Default::default() },
            submitted_bytes,
            query_cpu_nanos: submitted_bytes.map(|bytes| bytes * 1_000_000),
        }
    }

    #[test]
    fn rates_and_candidates_use_only_the_exact_sample_and_placement() {
        let measure = MeasurePressure { write_rate: true, query_cpu: true };
        let start = Instant::now();
        let mut samples = PressureSamples::default();
        assert!(samples.observe(vec![holding("orders", 3, Some(1000), 0)], start, measure).is_none());
        let next = samples.observe(vec![holding("orders", 3, Some(1500), 0)],
            start + Duration::from_millis(250), measure).unwrap();
        assert_eq!(next.total.write_bytes_per_second, 2000);
        assert_eq!(next.total.query_cpu_millis_per_second, 2000);
        assert_eq!(samples.candidates(next.generation, LoadDimension::WriteRate, 1).len(), 1);
        let mut restarted = PressureSamples::default();
        restarted.observe(vec![holding("orders", 3, Some(1500), 0)], start, MeasurePressure::default()).unwrap();
        assert!(restarted.candidates(next.generation, LoadDimension::WriteRate, 1).is_empty());

        assert!(samples.observe(vec![holding("orders", 4, Some(50), 0)], start + Duration::from_secs(1), measure).is_none());
        assert!(samples.candidates(next.generation, LoadDimension::WriteRate, 1).is_empty());
        assert!(samples.observe(vec![holding("orders", 4, None, 0)], start + Duration::from_secs(2), measure).is_none());
    }

    #[test]
    fn pressure_reports_all_holdings_and_returns_only_bounded_ranked_candidates() {
        let mut samples = PressureSamples::default();
        let holdings = (1..=100).rev().map(|tail| holding(&tail.to_string(), 1, None, tail)).collect();
        let sample = samples.observe(holdings, Instant::now(), MeasurePressure::default()).unwrap();
        assert_eq!(sample.total.tail_bytes, 5050);
        let candidates = samples.candidates(sample.generation, LoadDimension::TailBytes, 3);
        assert_eq!(candidates.iter().map(|holding| holding.load.tail_bytes).collect::<Vec<_>>(), [100, 99, 98]);
        assert_eq!(samples.candidates(sample.generation, LoadDimension::TailBytes, u16::MAX).len(), MAX_CANDIDATES);
    }

    #[test]
    fn capacity_accounts_for_the_largest_zone_and_requires_complete_measurement() {
        use rtdb_directory::{MemberRole, MemberState};
        let ids = (0..5).map(|id| MemberId(id.to_string())).collect::<Vec<_>>();
        let members = ids.iter().enumerate().map(|(index, id)| MemberRecord {
            id: id.clone(), role: MemberRole::Node, state: MemberState::Eligible, availability_zone: ["a", "a", "a", "b", "c"][index].into(),
            address: String::new(), control_address: None, lease_expires_at_ms: 10, pool: MemberPool::General, assigned_writer: None,
            drain_target_engine: None, engine_version: String::new(), storage_namespaces: None, version: 1,
        }).collect::<Vec<_>>();
        let mut observed = ids.into_iter().map(|id| (id, PlacementPressure {
            generation: Uuid::new_v4(), total: LoadVector { tail_bytes: 50, ..Default::default() },
        })).collect::<BTreeMap<_, _>>();
        let limits = LoadLimits { tail_bytes: NonZeroU64::new(100), ..Default::default() };
        let status = pool_capacity(members.iter(), &observed, limits, 3, 0);
        assert_eq!(status.minimum_workers, Some(3));
        assert_eq!(status.minimum_workers_with_zone_reserve, Some(5));
        assert_eq!(status.surviving_workers_after_largest_zone_loss, 2);
        assert_eq!(status.aggregate_fits_after_one_zone_loss, Some(false));
        observed.remove(&members[0].id);
        let incomplete = pool_capacity(members.iter(), &observed, limits, 3, 0);
        assert_eq!(incomplete.unmeasured_workers, [members[0].id.clone()]);
        assert_eq!(incomplete.minimum_workers_with_zone_reserve, None);
        assert_eq!(incomplete.aggregate_fits_after_one_zone_loss, None);
    }
}
