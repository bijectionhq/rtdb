//! Asynchronous batch operator executing hoisted `RelationNode::Effect` plan nodes
//! (Pass I §3.3, M12a).
//!
//! Expression evaluation itself is synchronous (`rtdb-eval`); suspending effects (`sleep`,
//! `pg_sleep`, `pg_sleep_for`, host effect extensions) are hoisted into `RelationNode::Effect`
//! and awaited here through pass G's `bijection_effects::Monotonic` port.

use std::time::Duration;

use async_trait::async_trait;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, ColumnBatch, pack_evaluated_column, poll_nested_batch};
use rtdb_lang::{BuiltinEffect, EffectDispatch, EffectHandle, EffectId};
use rtdb_plan::{Expr, Schema};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    numeric::number,
    value::Value,
}};

use super::{
    expression_execution::{ExpressionContext, ExpressionExecution},
    expression_execution_step::sleep_nanos,
    invalid,
};

pub struct BatchEffect {
    input: BoxBatchCursor,
    schema: Schema,
    dispatch: EffectDispatch,
    args: Vec<Expr>,
    execution: ExpressionExecution,
}

impl BatchEffect {
    pub fn new(
        input: BoxBatchCursor,
        schema: Schema,
        dispatch: EffectDispatch,
        args: Vec<Expr>,
        execution: ExpressionExecution,
    ) -> Self {
        Self { input, schema, dispatch, args, execution }
    }
}

#[async_trait]
impl BatchCursor for BatchEffect {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let context = &self.execution.context;
        context.check_cancelled()?;
        let Some(mut batch) = poll_nested_batch(self.input.as_mut()).await? else {
            return Ok(None);
        };
        let len = batch.len;
        let scope = self.execution.scope()?;
        let mut results = Vec::with_capacity(len);
        for row in 0..len {
            context.check_cancelled()?;
            let mut row_values = Vec::with_capacity(batch.columns.len());
            for col in &batch.columns {
                row_values.push(col.value(row)?);
            }
            let mut evaluated_args = Vec::with_capacity(self.args.len());
            for arg in &self.args {
                evaluated_args.push(self.execution.evaluate(&scope, arg, &self.schema, &row_values).await?);
            }
            let handle = match &self.dispatch {
                EffectDispatch::Single(handle) => *handle,
                EffectDispatch::PerLeg(legs) => context.functions().effect_leg(legs, &evaluated_args)?,
            };
            let out = execute_effect(handle, &evaluated_args, context.as_ref()).await?;
            results.push(out);
        }
        let memory = context.memory();
        let (column, reservation) = pack_evaluated_column(&results, memory)?;
        batch.append_column(column, reservation, memory)?;
        Ok(Some(batch))
    }
}

fn sleep_duration(argument: &Value) -> Result<Duration> {
    match argument {
        Value::Null | Value::Undefined => Ok(Duration::ZERO),
        Value::Duration { value, unit } => sleep_nanos(unit.nanos(*value))
            .map(Duration::from_nanos)
            .ok_or_else(|| invalid(super::errors::INVALID_SLEEP_DURATION, "timeout value is negative")),
        other => {
            let seconds = number(other).ok_or_else(|| {
                invalid(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "sleep expects a numeric or duration argument")
            })?;
            Duration::try_from_secs_f64(seconds).map_err(|_| {
                invalid(super::errors::INVALID_SLEEP_DURATION, "sleep duration must be finite, non-negative and representable")
            })
        }
    }
}

async fn execute_effect(
    handle: EffectHandle,
    args: &[Value],
    context: &dyn ExpressionContext,
) -> Result<Value> {
    match handle.effect {
        EffectId::Builtin(BuiltinEffect::Sleep) => {
            let Some(arg) = args.first() else {
                return Err(invalid(super::errors::SLEEP_ARITY, "sleep requires 1 duration argument"));
            };
            let duration = sleep_duration(arg)?;
            if !duration.is_zero() { wait_for_sleep(duration, context).await?; }
            Ok(Value::Null)
        }
        EffectId::Extension(id) => Err(Anomaly::from_code(super::errors::UNSUPPORTED_EXTENSION_EFFECT, format!("Host extension effect {:?} is not installed", id))),
    }
}

async fn wait_for_sleep(duration: Duration, context: &dyn ExpressionContext) -> Result<()> {
    let monotonic = context.monotonic().ok_or_else(|| {
        Anomaly::from_code(super::errors::MISSING_MONOTONIC, "Effect sleep requires a monotonic clock on ExpressionContext")
    })?;
    let sleep = monotonic.sleep(duration);
    let completed = context.owner_cancellation().run_until_cancelled(
        context.cancellation().run_until_cancelled(sleep),
    ).await;
    super::expression_execution_step::sleep_step(completed).map(|_| ())
        .ok_or_else(|| Anomaly::from_code(super::errors::QUERY_CANCELLED, "Query cancelled during sleep"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::logical::TimeUnit;

    #[test]
    fn numeric_sleep_refuses_the_first_second_outside_duration_and_all_nonfinite_values() {
        let boundary = 18_446_744_073_709_551_616.0_f64;
        let previous = f64::from_bits(boundary.to_bits() - 1);
        assert_eq!(sleep_duration(&Value::F64(previous)).unwrap(), Duration::from_secs(u64::MAX - 2047));
        for seconds in [boundary, f64::MAX, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -0.5] {
            assert_eq!(sleep_duration(&Value::F64(seconds)).unwrap_err().code, super::super::errors::INVALID_SLEEP_DURATION);
        }
        assert_eq!(sleep_duration(&Value::F64(-0.0)).unwrap(), Duration::ZERO);
        assert_eq!(sleep_duration(&Value::F64(0.125)).unwrap(), Duration::from_millis(125));
    }

    #[test]
    fn typed_sleep_scales_before_clipping_and_preserves_null_and_type_refusals() {
        let argument = |value, unit| Value::Duration { value, unit };
        assert_eq!(sleep_duration(&argument(3, TimeUnit::Microsecond)).unwrap(), Duration::from_nanos(3000));
        assert_eq!(sleep_duration(&argument(i64::MAX, TimeUnit::Second)).unwrap(), Duration::from_nanos(u64::MAX));
        assert_eq!(sleep_duration(&argument(-1, TimeUnit::Nanosecond)).unwrap_err().code, super::super::errors::INVALID_SLEEP_DURATION);
        assert_eq!(sleep_duration(&Value::Null).unwrap(), Duration::ZERO);
        assert_eq!(sleep_duration(&Value::Undefined).unwrap(), Duration::ZERO);
        assert_eq!(sleep_duration(&Value::Bool(true)).unwrap_err().code, rtdb_lang::errors::FUNCTION_TYPE_MISMATCH);
    }
}
