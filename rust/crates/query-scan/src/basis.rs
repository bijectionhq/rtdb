use rtdb_fold_persisted::snapshot::Snapshot;
use async_trait::async_trait;
use rtdb_plan::{Scan, TemporalFilter};
use rtdb_fold_core::temporal::basis::{Selector, window};
use rtdb_value::{instant_text::Instant, time::{Interval, TemporalBounds}, error::Result, timestamp::Timestamp};

pub enum SystemBasis {
    Admitted { limit: Option<Timestamp> },
    Legacy,
}

#[async_trait]
pub trait ScanBasis: Sync {
    fn current_time(&self) -> Instant;
    fn system_basis(&self, database: &str, snapshot: &Snapshot) -> Result<SystemBasis>;
    async fn selector(&self, filter: &TemporalFilter) -> Result<Selector>;
}

pub async fn bounds(
    scan: &Scan,
    snapshot: &Snapshot,
    work: &impl ScanBasis,
) -> Result<TemporalBounds> {
    let valid = work.selector(&scan.valid_time).await?;
    let clock = if valid == Selector::Default {
        work.current_time().as_micros()?
    } else {
        Timestamp::MIN
    };
    if let SystemBasis::Admitted { limit } = work.system_basis(&scan.table.name.database, snapshot)? {
        let valid_time = valid.interval(clock)?;
        let system = work.selector(&scan.system_time).await?;
        let system_time = if let Some(system_limit) = limit
        {
            window(system_limit, clock, system, Selector::All)?.system_time
        } else {
            if system != Selector::Default {
                system.interval(clock)?;
            }
            Interval::new(Timestamp::MIN, Timestamp::MIN)?
        };
        return Ok(TemporalBounds {
            valid_time,
            system_time,
        });
    }
    let valid = if valid == Selector::Default {
        legacy_point(clock)
    } else {
        legacy_selector(valid)
    };
    let valid_time = valid.interval(clock)?;
    let system_limit = snapshot.system_time_cap();
    let system = match (system_limit, &scan.system_time) {
        (None, TemporalFilter::Default) => Selector::All,
        _ => legacy_selector(work.selector(&scan.system_time).await?),
    };
    let system_time = match system_limit {
        Some(Timestamp::MAX) if system == Selector::Default => {
            legacy_point(Timestamp::MAX).interval(Timestamp::MAX)?
        }
        Some(cut) if cut != Timestamp::MAX => {
            window(cut, clock, system, Selector::All)?.system_time
        }
        _ => system.interval(clock)?,
    };
    Ok(TemporalBounds {
        valid_time,
        system_time,
    })
}

fn legacy_selector(selector: Selector) -> Selector {
    match selector {
        Selector::At(at) => legacy_point(at),
        selector => selector,
    }
}

fn legacy_point(at: Timestamp) -> Selector {
    if at == Timestamp::MAX {
        Selector::FromTo { from: at, to: at }
    } else {
        Selector::At(at)
    }
}
