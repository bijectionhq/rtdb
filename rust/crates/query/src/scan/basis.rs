use rtdb_index::Snapshot;
use rtdb_plan::{Scan, Schema, TemporalFilter};
use rtdb_temporal::basis::{Basis, Selector, window};
use rtdb_types::{Interval, Result, TemporalBounds, Timestamp, Value};

use crate::context::Execution;

pub(crate) fn point_resolver(
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    basis: Option<Basis>,
) -> Result<Option<super::AsOfResolver>> {
    match basis {
        Some(basis) => super::AsOfResolver::new_with_basis(bounds, clamp_valid_time, basis),
        None => Ok(super::AsOfResolver::new(bounds, clamp_valid_time)),
    }
}

pub(super) async fn bounds(
    scan: &Scan,
    snapshot: &Snapshot,
    execution: &Execution,
) -> Result<TemporalBounds> {
    let valid = selector(&scan.valid_time, execution).await?;
    let clock = if valid == Selector::Default {
        execution.context.current_time.as_micros()?
    } else {
        Timestamp::MIN
    };
    if let Some(read) = execution
        .context
        .catalog
        .read_admission(&scan.table.name.database)?
    {
        let valid_time = valid.interval(clock)?;
        let system = selector(&scan.system_time, execution).await?;
        let system_time = if let Some(t_cut) = read.cut_time() {
            let system_limit = snapshot
                .system_time_cap()
                .map_or(t_cut, |cap| cap.min(t_cut));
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
        _ => legacy_selector(selector(&scan.system_time, execution).await?),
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

async fn selector(filter: &TemporalFilter, execution: &Execution) -> Result<Selector> {
    let scope = execution.scope()?;
    async fn value(
        expression: &rtdb_plan::Expr,
        fallback: rtdb_types::Instant,
        execution: &Execution,
        scope: &rtdb_expr::EvaluationScope,
    ) -> Result<Timestamp> {
        let value = execution
            .evaluate(scope, expression, &Schema::default(), &[])
            .await?;
        if matches!(value, Value::Null | Value::Undefined) {
            fallback.as_micros()
        } else {
            rtdb_expr::timestamp_micros(&value, &execution.context.timezone)
        }
    }
    Ok(match filter {
        TemporalFilter::Default => Selector::Default,
        TemporalFilter::All => Selector::All,
        TemporalFilter::At(at) => {
            Selector::At(value(at, execution.context.current_time, execution, &scope).await?)
        }
        TemporalFilter::FromTo { from, to } => Selector::FromTo {
            from: value(from, Timestamp::MIN.into(), execution, &scope).await?,
            to: value(to, Timestamp::MAX.into(), execution, &scope).await?,
        },
        TemporalFilter::Between { from, to } => Selector::Between {
            from: value(from, Timestamp::MIN.into(), execution, &scope).await?,
            to: value(to, Timestamp::MAX.into(), execution, &scope).await?,
        },
    })
}
