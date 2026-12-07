//! Asynchronous batch operator executing hoisted `RelationNode::Effect` plan nodes
//! (Pass I §3.3, M12a).
//!
//! Expression evaluation itself is synchronous (`rtdb-eval`); suspending effects (`sleep`,
//! `pg_sleep`, `pg_sleep_for`, host effect extensions) are hoisted into `RelationNode::Effect`
//! and awaited here through pass G's `rtdb_effects::Monotonic` port.

use std::time::Duration;

use async_trait::async_trait;
use rtdb_lang::{BuiltinEffect, EffectDispatch, EffectHandle, EffectId};
use rtdb_plan::{Expr, Schema};
use rtdb_query_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch};
use rtdb_value::{
    error::{Anomaly, Result},
    numeric::number,
    value::Value,
};

use crate::{context::Execution, invalid};

pub(crate) struct BatchEffect {
    input: BoxBatchCursor,
    schema: Schema,
    dispatch: EffectDispatch,
    args: Vec<Expr>,
    execution: Execution,
}

impl BatchEffect {
    pub(crate) fn new(
        input: BoxBatchCursor,
        schema: Schema,
        dispatch: EffectDispatch,
        args: Vec<Expr>,
        execution: Execution,
    ) -> Self {
        Self { input, schema, dispatch, args, execution }
    }
}

#[async_trait]
impl BatchCursor for BatchEffect {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let context = &self.execution.context;
        context.check_cancelled()?;
        let Some(mut batch) = rtdb_query_columnar::poll_nested_batch(self.input.as_mut()).await? else {
            return Ok(None);
        };
        let len = batch.len;
        let scope = self.execution.scope()?;
        let eval_ctx = self.execution.expressions();
        let mut results = Vec::with_capacity(len);
        for row in 0..len {
            context.check_cancelled()?;
            let mut row_values = Vec::with_capacity(batch.columns.len());
            for col in &batch.columns {
                row_values.push(col.value(row)?);
            }
            let mut evaluated_args = Vec::with_capacity(self.args.len());
            for arg in &self.args {
                evaluated_args.push(eval_ctx.evaluate(&scope, arg, &self.schema, &row_values).await?);
            }
            let handle = select_effect_handle(&self.dispatch, &evaluated_args)?;
            let out = execute_effect(handle, &evaluated_args, context).await?;
            results.push(out);
        }
        let charge_bytes = len
            .checked_mul(std::mem::size_of::<Value>())
            .and_then(|b| b.checked_add(256))
            .ok_or_else(|| invalid("effect-size", "Effect result column exceeds addressable memory"))?;
        let reservation = context.memory.reserve(charge_bytes)?;
        batch.append_column(Column::Values(results), reservation, &context.memory)?;
        Ok(Some(batch))
    }
}

fn select_effect_handle(dispatch: &EffectDispatch, args: &[Value]) -> Result<EffectHandle> {
    match dispatch {
        EffectDispatch::Single(h) => Ok(*h),
        EffectDispatch::PerLeg(legs) => {
            let actual: Vec<_> = args.iter().map(Value::logical_type).collect();
            for (combo, h) in legs {
                if combo.len() == actual.len()
                    && combo
                        .iter()
                        .zip(actual.iter())
                        .all(|(exp, got)| got == exp || exp.legs().contains(got))
                {
                    return Ok(*h);
                }
            }
            legs.first()
                .map(|(_, h)| *h)
                .ok_or_else(|| Anomaly::fault("rtdb.query/empty-effect-dispatch", "Empty EffectDispatch"))
        }
    }
}

async fn execute_effect(
    handle: EffectHandle,
    args: &[Value],
    context: &crate::QueryContext,
) -> Result<Value> {
    match handle.effect {
        EffectId::Builtin(BuiltinEffect::Sleep) => {
            let Some(arg) = args.first() else {
                return Err(invalid("sleep-arity", "sleep requires 1 duration argument"));
            };
            let duration = match arg {
                Value::Null | Value::Undefined => return Ok(Value::Null),
                Value::Duration { value, unit } => {
                    if *value <= 0 {
                        Duration::ZERO
                    } else {
                        let sp = unit.units_per_second() as u128;
                        let nanos = (*value as u128).saturating_mul(1_000_000_000 / sp);
                        Duration::from_nanos(nanos.min(u64::MAX as u128) as u64)
                    }
                }
                other => {
                    let Some(secs) = number(other) else {
                        return Err(Anomaly::incorrect(
                            "xtdb.expression/function-type-mismatch",
                            "sleep expects a numeric or duration argument",
                        ));
                    };
                    if !secs.is_finite() || secs < 0.0 {
                        return Err(Anomaly::incorrect(
                            "xtdb.expression/invalid-sleep-duration",
                            "sleep duration must be a finite non-negative number",
                        ));
                    }
                    Duration::from_secs_f64(secs)
                }
            };
            if !duration.is_zero() {
                let monotonic = context.monotonic().ok_or_else(|| {
                    Anomaly::fault(
                        "rtdb.query/missing-monotonic",
                        "Effect sleep requires a monotonic clock on QueryContext",
                    )
                })?;
                let cancel = context.cancellation.cancelled();
                let sleep = monotonic.sleep(duration);
                futures::pin_mut!(cancel, sleep);
                match futures::future::select(cancel, sleep).await {
                    futures::future::Either::Left(_) => {
                        return Err(Anomaly::new(
                            rtdb_value::error::AnomalyCategory::Interrupted,
                            "xtdb/query-cancelled",
                            "Query cancelled during sleep",
                        ));
                    }
                    futures::future::Either::Right(_) => {}
                }
            }
            Ok(Value::Null)
        }
        EffectId::Extension(id) => Err(Anomaly::incorrect(
            "rtdb.query/unsupported-extension-effect",
            format!("Host extension effect {:?} is not installed", id),
        )),
    }
}
