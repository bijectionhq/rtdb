//! Passive demand observations and headroom decisions for a pool class.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pressure_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pressure_w29_step;

use std::collections::BTreeMap;

use rtdb_store::register::{Cell, Db, Millis, Pool};
use rtdb_value::error::Result;

use rtdb_cell_membership::membership::PoolView;
use rtdb_cell_registers::records::{ControlRecords, DatabaseLoadCounts, MemberPlacementLoad, ROUTE_JOURNAL_RETAINED, RouteChanges, RouteEntry, RouteEvent, RoutePosition};

use super::balancer_step::{
    capacity_product, complete_load, defer_tip, has_read_capacity, load_or_zero, load_sum, rate_sample, read_servers, recent_load, scan_after,
};
use pressure_step::{elapsed, is_settled, larger, lower_target};
use pressure_w29_step::{Sight, sight, tally};

const MINUTE: u64 = 60_000;
const JOURNAL_SCAN_LIMIT: usize = 1_024;
// Keep an hour of cursor runway at the observed journal rate.
const JOURNAL_LIMIT: u64 = ROUTE_JOURNAL_RETAINED / 60;
const SOURCE_THRESHOLD: f64 = 0.85;
const DESTINATION_THRESHOLD: f64 = 0.70;

#[derive(Default)]
pub(super) struct JournalWindow {
    observed: Option<(Millis, RoutePosition)>,
    rate: Option<Demand>,
}

impl JournalWindow {
    pub(super) async fn refresh(&mut self, records: &ControlRecords, cell: &Cell, pool: &Pool, now: Millis) -> Result<()> {
        let Some((sampled, previous_tip)) = self.observed else {
            self.observed = Some((now, records.snapshot_route_tip(cell, pool).await?));
            return Ok(());
        };
        let elapsed = elapsed(sampled, now);
        if defer_tip(elapsed) {
            return Ok(());
        }
        let tip = records.snapshot_route_tip(cell, pool).await?;
        self.rate = None;
        if !rate_sample(elapsed, previous_tip.0, tip.0) {
            self.observed = Some((now, tip));
            return Ok(());
        }
        let after = RoutePosition(scan_after(previous_tip.0, tip.0, JOURNAL_SCAN_LIMIT as u64));
        let per_minute = |count: u64| capacity_product(count, MINUTE) / elapsed as u64;
        let mut demand = Demand { total: per_minute(tip.0 - previous_tip.0), ..Demand::default() };
        if let RouteChanges::Page(entries) = records.route_changes(cell, pool, after, JOURNAL_SCAN_LIMIT).await? {
            demand.count_routes(entries, tip);
        }
        for count in demand.databases.values_mut() {
            *count = per_minute(*count);
        }
        self.observed = Some((now, tip));
        self.rate = Some(demand);
        Ok(())
    }

    fn capacity(&self) -> Option<Capacity> {
        self.rate.clone().map(|demand| Capacity { demand, shared_max: JOURNAL_LIMIT, single_max: JOURNAL_LIMIT })
    }
}

#[derive(Clone, Default)]
struct Demand {
    total: u64,
    databases: BTreeMap<Db, u64>,
}

impl Demand {
    fn add(&mut self, counts: &DatabaseLoadCounts) {
        self.total = load_sum(self.total, counts.total);
        for &(database, count) in &counts.heaviest {
            let accrued = self.databases.entry(database).or_default();
            *accrued = load_sum(*accrued, count);
        }
    }

    fn count_routes(&mut self, entries: Vec<RouteEntry>, tip: RoutePosition) {
        for entry in entries.into_iter().take_while(|entry| is_settled(entry.position.0, tip.0)) {
            if let RouteEvent::Route { database, .. } = entry.event {
                *self.databases.entry(database).or_default() += 1;
            }
        }
    }

    fn on(&self, database: Db) -> u64 { load_or_zero(self.databases.get(&database).copied()) }
}

struct Capacity {
    demand: Demand,
    shared_max: u64,
    single_max: u64,
}

impl Capacity {
    fn occupancy(&self, total: u64, largest: u64) -> f64 {
        fn fraction(value: u64, max: u64) -> f64 {
            if value == 0 { 0.0 } else { value as f64 / max as f64 }
        }
        fraction(total, self.shared_max).max(fraction(largest, self.single_max))
    }

    fn largest(&self) -> u64 { load_or_zero(self.demand.databases.values().copied().max()) }

    fn pressure(&self) -> f64 { self.occupancy(self.demand.total, self.largest()) }

    fn accepts(&self, incoming: u64) -> bool {
        self.occupancy(load_sum(self.demand.total, incoming), larger(self.largest(), incoming)) <= DESTINATION_THRESHOLD
    }
}

/// What the live writers of a pool sampled of their own load.
struct LiveLoads {
    appends: Demand,
    reads: Demand,
    target: u64,
    writers: u64,
    append_samples: u64,
    read_samples: u64,
}

impl LiveLoads {
    fn sampled(view: &PoolView, now: Millis) -> Self {
        let mut loads = Self {
            appends: Demand::default(), reads: Demand::default(), target: u64::MAX, writers: 0, append_samples: 0, read_samples: 0,
        };
        for candidate in view.live_nodes(now).filter(|candidate| !candidate.record.draining()) {
            loads.writers = tally(loads.writers, true);
            if let Some(load) = candidate.record.placement_load.as_ref().filter(|load| recent_load(load.sampled_at_millis, now)) {
                loads.include(load);
            }
        }
        loads
    }

    fn include(&mut self, load: &MemberPlacementLoad) {
        self.append_samples = tally(self.append_samples, load.appends.is_some());
        self.read_samples = tally(self.read_samples, load.reads.is_some());
        if let Some(appends) = &load.appends {
            self.appends.add(appends);
        }
        if let Some(reads) = &load.reads {
            self.reads.add(&reads.reads);
            self.target = lower_target(self.target, reads.follower_target_per_minute);
        }
    }

    /// The capacity for writes and the one for reads, each only where every live writer sampled its load.
    fn capacities(self, view: &PoolView, now: Millis) -> (Option<Capacity>, Option<Capacity>) {
        let Self { appends, reads, target, writers, append_samples, read_samples } = self;
        let writes = view.writer_capacity(now).filter(|_| complete_load(writers, append_samples)).map(|estimate| {
            let per_writer = capacity_product(estimate.appends_per_second, 60);
            Capacity { demand: appends, shared_max: capacity_product(per_writer, writers), single_max: per_writer }
        });
        let reads = has_read_capacity(writers, read_samples, target).then(|| {
            let followers = view.live_follower_count(now) as u64;
            let serving = read_servers(followers, writers);
            let max = capacity_product(target, serving);
            Capacity { demand: reads, shared_max: max, single_max: max }
        });
        (writes, reads)
    }
}

#[derive(Default)]
pub(super) struct PoolPressure {
    writes: Option<Capacity>,
    reads: Option<Capacity>,
    journal: Option<Capacity>,
}

impl PoolPressure {
    pub(super) fn observe(view: &PoolView, journal: &JournalWindow, now: Millis) -> Self {
        match sight(view.is_fresh(now), view.coverage().is_complete()) {
            Sight::Nothing => Self::default(),
            Sight::JournalOnly => Self { journal: journal.capacity(), ..Self::default() },
            Sight::Every => {
                let (writes, reads) = LiveLoads::sampled(view, now).capacities(view, now);
                Self { writes, reads, journal: journal.capacity() }
            }
        }
    }

    fn dimensions(&self) -> [Option<&Capacity>; 3] {
        [self.writes.as_ref(), self.reads.as_ref(), self.journal.as_ref()]
    }

    pub(super) fn hot_databases(&self) -> Vec<Db> {
        let mut scores = BTreeMap::<Db, f64>::new();
        for axis in self.dimensions().into_iter().flatten().filter(|axis| axis.pressure() >= SOURCE_THRESHOLD) {
            for (&database, &count) in &axis.demand.databases {
                let score = scores.entry(database).or_default();
                *score = score.max(axis.occupancy(count, count));
            }
        }
        let mut ranked: Vec<_> = scores.into_iter().filter(|(_, score)| *score > 0.0).collect();
        ranked.sort_unstable_by(|(a, x), (b, y)| y.total_cmp(x).then_with(|| a.cmp(b)));
        ranked.into_iter().map(|(database, _)| database).collect()
    }

    pub(super) fn accepts(&self, source: &Self, database: Db) -> bool {
        self.dimensions().into_iter().zip(source.dimensions()).all(|(destination, source)| {
            let incoming = load_or_zero(source.map(|source| source.demand.on(database)));
            match destination {
                Some(destination) => destination.accepts(incoming),
                None => incoming == 0,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_windows_reset_on_regression_and_bound_the_scan() {
        assert_eq!(elapsed(i64::MAX, i64::MIN), i64::MIN);
        assert_eq!(elapsed(i64::MIN, i64::MAX), i64::MAX);
        assert_eq!(elapsed(-10_000, 10_000), 20_000);
        assert!(is_settled(9, 9));
        assert!(!is_settled(10, 9));
        assert!(!defer_tip(-1));
        assert!(defer_tip(19_999));
        assert!(!defer_tip(20_000));
        assert!(rate_sample(20_000, 3, 3));
        assert!(rate_sample(120_000, 3, 4));
        assert!(!rate_sample(120_001, 3, 4));
        assert!(!rate_sample(20_000, 4, 3));
        assert_eq!(scan_after(2, 4, 10), 2);
        assert_eq!(scan_after(2, u64::MAX, 10), u64::MAX - 10);
    }

    #[test]
    fn capacity_needs_current_samples_from_every_live_writer() {
        assert_eq!(larger(1, u64::MAX), u64::MAX);
        assert_eq!(larger(4, 3), 4);
        assert_eq!(lower_target(u64::MAX, 0), 0);
        assert_eq!(lower_target(3, 5), 3);
        assert!(!recent_load(i64::MAX, i64::MIN));
        assert!(!recent_load(i64::MIN, i64::MAX));
        assert!(recent_load(1, 60_000));
        assert!(!recent_load(0, 60_000));
        assert!(!complete_load(0, 0));
        assert!(!complete_load(2, 1));
        assert!(complete_load(2, 2));
        assert!(!has_read_capacity(2, 2, 0));
        assert!(!has_read_capacity(2, 1, 1));
        assert!(has_read_capacity(2, 2, 1));
        assert_eq!(capacity_product(u64::MAX, 2), u64::MAX);
        assert_eq!(capacity_product(u64::MAX, 0), 0);
        assert_eq!(load_sum(u64::MAX - 1, 2), u64::MAX);
        assert_eq!(load_or_zero(None), 0);
        assert_eq!(load_or_zero(Some(u64::MAX)), u64::MAX);
        assert_eq!(read_servers(0, 2), 2);
        assert_eq!(read_servers(1, 2), 1);
    }

    fn axis(total: u64, maximum: u64, heaviest: &[(Db, u64)]) -> Option<Capacity> {
        Some(Capacity {
            demand: Demand { total, databases: heaviest.iter().copied().collect() },
            shared_max: maximum,
            single_max: maximum,
        })
    }

    #[test]
    fn pressure_selects_only_hot_axes_and_requires_spare_capacity_after_admission() {
        let hot = Db(uuid::Uuid::from_u128(1));
        let warm = Db(uuid::Uuid::from_u128(2));
        let source = PoolPressure {
            writes: axis(92, 100, &[(hot, 55), (warm, 15)]),
            reads: axis(50, 100, &[(warm, 48)]),
            journal: axis(87, 100, &[(hot, 4), (warm, 32)]),
        };
        assert_eq!(source.hot_databases(), [hot, warm]);
        let spare = PoolPressure { writes: axis(10, 100, &[]), reads: axis(10, 100, &[]), journal: axis(10, 100, &[]) };
        assert!(spare.accepts(&source, hot));
        let busy = PoolPressure { writes: axis(20, 100, &[]), ..spare };
        assert!(!busy.accepts(&source, hot));
        assert!(!PoolPressure::default().accepts(&source, hot));
    }
}
