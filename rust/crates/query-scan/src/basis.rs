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
    fn system_limit(&self, database: &str, snapshot: &Snapshot) -> Result<Option<Timestamp>>;
    async fn selector(&self, filter: &TemporalFilter) -> Result<Selector>;
}

pub async fn bounds(
    scan: &Scan,
    snapshot: &Snapshot,
    work: &impl ScanBasis,
) -> Result<TemporalBounds> {
    bounds_at(scan, work.system_limit(&scan.table.name.database, snapshot)?, work).await
}

/// Resolves both scan windows at the already admitted system limit.
pub async fn bounds_at(scan: &Scan, system_limit: Option<Timestamp>, work: &impl ScanBasis) -> Result<TemporalBounds> {
    let valid = work.selector(&scan.valid_time).await?;
    let clock = if valid == Selector::Default {
        work.current_time().as_micros()?
    } else {
        Timestamp::MIN
    };
    let valid_time = valid.interval(clock)?;
    let system = work.selector(&scan.system_time).await?;
    let system_time = if let Some(system_limit) = system_limit {
        window(system_limit, clock, system, Selector::All)?.system_time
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
