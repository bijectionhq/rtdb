use async_trait::async_trait;
use rtdb_fold_core::temporal::basis::{Selector, window};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Scan, TemporalFilter};
use rtdb_value::{
    error::Result,
    instant_text::Instant,
    time::{Interval, TemporalBounds},
    timestamp::Timestamp,
};

#[async_trait]
pub trait ScanBasis: Sync {
    fn current_time(&self) -> Instant;
    /// Optional statement-level default valid-time `AS OF` timestamp applied when a scan uses
    /// `TemporalFilter::Default` (e.g., from Flight SQL `x-rtdb-valid-at`).
    fn default_valid_time(&self) -> Option<Timestamp> { None }
    /// Optional statement-level default valid-time half-open window `[from, to)` applied when a
    /// scan uses `TemporalFilter::Default` (e.g., from Flight SQL `x-rtdb-valid-from` / `x-rtdb-valid-to`).
    fn default_valid_time_range(&self) -> Option<Interval> { None }
    fn system_limit(&self, database: &str, snapshot: &Snapshot) -> Result<Option<Timestamp>>;
    async fn selector(&self, filter: &TemporalFilter) -> Result<Selector>;
}

pub async fn bounds(
    scan: &Scan,
    snapshot: &Snapshot,
    work: &impl ScanBasis,
) -> Result<TemporalBounds> {
    bounds_at(scan, snapshot, work.system_limit(&scan.table.name.database, snapshot)?, work).await
}

/// Resolves both scan windows at the already admitted system limit.
/// The system window starts at the snapshot's history floor. Only the target of an `ERASE` reaches below it, because an
/// erase ends every stored version.
pub async fn bounds_at(
    scan: &Scan, snapshot: &Snapshot, system_limit: Option<Timestamp>, work: &impl ScanBasis,
) -> Result<TemporalBounds> {
    let valid = work.selector(&scan.valid_time).await?;
    let (clock, valid_time) = if valid == Selector::Default {
        if let Some(range) = work.default_valid_time_range() {
            (work.current_time().as_micros()?, range)
        } else {
            let clock = match work.default_valid_time() {
                Some(valid_at) => valid_at,
                None => work.current_time().as_micros()?,
            };
            (clock, valid.interval(clock)?)
        }
    } else {
        (Timestamp::MIN, valid.interval(Timestamp::MIN)?)
    };
    let system = work.selector(&scan.system_time).await?;
    let system_time = if let Some(system_limit) = system_limit {
        let selected = window(system_limit, clock, system, Selector::All)?.system_time;
        if scan.includes_expired { selected } else { snapshot.readable_system_time(selected)? }
    } else {
        if system != Selector::Default {
            system.interval(clock)?;
        }
        Interval::new(Timestamp::MIN, Timestamp::MIN)?
    };
    Ok(TemporalBounds {
        valid_time,
        system_time,
    })
}
