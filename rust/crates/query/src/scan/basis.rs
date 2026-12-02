use rtdb_index::Snapshot;
use rtdb_plan::{Scan, Schema, TemporalFilter};
use rtdb_types::{Interval, Result, TemporalBounds, Timestamp, Value};

use crate::context::Execution;

pub(super) async fn bounds(
    scan: &Scan,
    snapshot: &Snapshot,
    execution: &Execution,
) -> Result<TemporalBounds> {
    let valid_time = dimension(&scan.valid_time, execution.context.current_time, execution).await?;
    let system_time_cap = snapshot.system_time_cap();
    let system = if system_time_cap.is_none() && matches!(scan.system_time, TemporalFilter::Default)
    {
        Interval::ALL
    } else {
        dimension(
            &scan.system_time,
            system_time_cap
                .map(Into::into)
                .unwrap_or(execution.context.current_time),
            execution,
        )
        .await?
    };
    let exclusive_system_cap = system_time_cap
        .map(|time| time.0.saturating_add(1))
        .map(Timestamp)
        .unwrap_or(Timestamp::MAX);
    // Any non-empty system-time range starting after the basis sees the state current at the basis.
    let system = match system_time_cap {
        Some(time) if !system.is_empty() && system.lower() > time => {
            Interval::new(time, exclusive_system_cap)?
        }
        _ => system,
    };
    let upper = exclusive_system_cap.min(system.upper());
    let system_time = Interval::new(system.lower().min(upper), upper)?;
    Ok(TemporalBounds {
        valid_time,
        system_time,
    })
}
async fn dimension(
    filter: &TemporalFilter,
    default: rtdb_types::Instant,
    execution: &Execution,
) -> Result<Interval> {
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
    let point = |time: Timestamp| Interval::new(time, Timestamp(time.0.saturating_add(1)));
    match filter {
        TemporalFilter::Default => point(default.as_micros()?),
        TemporalFilter::All => Ok(Interval::ALL),
        TemporalFilter::At(at) => {
            point(value(at, execution.context.current_time, execution, &scope).await?)
        }
        TemporalFilter::FromTo { from, to } => {
            let from = value(from, Timestamp::MIN.into(), execution, &scope).await?;
            Interval::new(
                from,
                value(to, Timestamp::MAX.into(), execution, &scope)
                    .await?
                    .max(from),
            )
        }
        TemporalFilter::Between { from, to } => {
            let from = value(from, Timestamp::MIN.into(), execution, &scope).await?;
            let to = value(to, Timestamp::MAX.into(), execution, &scope).await?;
            if to < from {
                Interval::new(from, from)
            } else {
                Interval::between(from, to)
            }
        }
    }
}
