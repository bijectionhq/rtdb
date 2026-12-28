use async_trait::async_trait;
use rtdb_fold_core::temporal::basis::{Selector, window};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Scan, TemporalFilter};
use {rtdb_value::{
    error::Result,
    time::{Interval, TemporalBounds},
    timestamp::Timestamp,
}, rtdb_storage_encoding::instant_text::Instant};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis_step;

#[async_trait]
pub trait ScanBasis: Sync {
    fn current_time(&self) -> Instant;
    /// Optional statement-level default valid-time `AS OF` timestamp applied when a scan uses
    /// `TemporalFilter::Default` (e.g., from Flight SQL `x-rtdb-valid-at`).
    fn default_valid_time(&self) -> Option<Timestamp>;
    /// Optional statement-level default valid-time half-open window `[from, to)` applied when a
    /// scan uses `TemporalFilter::Default` (e.g., from Flight SQL `x-rtdb-valid-from` / `x-rtdb-valid-to`).
    fn default_valid_time_range(&self) -> Option<Interval>;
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
    let (clock, valid_time) = valid_window(valid, work)?;
    let system = work.selector(&scan.system_time).await?;
    let system_time = system_window(scan, snapshot, system_limit, clock, system)?;
    Ok(TemporalBounds { valid_time, system_time })
}

fn valid_window(valid: Selector, work: &impl ScanBasis) -> Result<(Timestamp, Interval)> {
    let default = basis_step::use_defaults(valid != Selector::Default);
    let range = basis_step::range_for(default, || work.default_valid_time_range());
    let point = basis_step::read_point(default, range.is_some())
        .then(|| work.default_valid_time()).flatten().map(|at| at.0);
    let clock = match basis_step::clock(default, range.is_some(), point, Timestamp::MIN.0) {
        Some(micros) => Timestamp(micros),
        None => work.current_time().as_micros()?,
    };
    let interval = match range {
        Some(range) => range,
        None => valid.interval(clock)?,
    };
    Ok((clock, interval))
}

fn system_window(
    scan: &Scan, snapshot: &Snapshot, limit: Option<Timestamp>, clock: Timestamp, system: Selector,
) -> Result<Interval> {
    use basis_step::System;
    match basis_step::system(limit.map(|cut| cut.0), system == Selector::Default) {
        System::Window(cut) => {
            let system_limit = Timestamp(cut);
            let selected = window(system_limit, clock, system, Selector::All)?.system_time;
            Ok(if scan.includes_expired { selected } else { snapshot.readable_system_time(selected)? })
        }
        System::Validate => {
            system.interval(clock)?;
            empty_system_window()
        }
        System::Empty => empty_system_window(),
    }
}

fn empty_system_window() -> Result<Interval> {
    let (lo, hi) = basis_step::empty_window(Timestamp::MIN.0);
    Interval::new(Timestamp(lo), Timestamp(hi))
}
