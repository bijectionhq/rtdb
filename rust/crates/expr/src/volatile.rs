use std::{future::{Future, poll_fn}, pin::Pin, sync::OnceLock, task::Poll, time::Duration};

use rtdb_types::{Anomaly, Result, Value};

pub type RuntimePause<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

pub trait ExpressionEffects: Send + Sync {
    fn draw_random(&self) -> Result<u64>;
    fn sleep(&self, duration: Duration) -> RuntimePause<'_>;
    fn yield_now(&self) -> RuntimePause<'_>;
    fn consume_budget(&self) -> RuntimePause<'_>;
}

static EFFECTS: OnceLock<&'static dyn ExpressionEffects> = OnceLock::new();

pub fn install_expression_effects(effects: &'static dyn ExpressionEffects) {
    let _ = EFFECTS.set(effects);
}

fn installed() -> Option<&'static dyn ExpressionEffects> {
    EFFECTS.get().copied()
}

fn effects() -> Result<&'static dyn ExpressionEffects> {
    installed().ok_or_else(|| Anomaly::unsupported("rtdb.expr/no-runtime", "This expression requires a host effect provider"))
}

pub(crate) fn random() -> Result<f64> {
    let bits = effects()?.draw_random()?;
    Ok((bits >> 11) as f64 * (1.0 / 9_007_199_254_740_992.0))
}

pub(crate) async fn sleep(duration: Duration) -> Result<()> {
    effects()?.sleep(duration).await;
    Ok(())
}

pub async fn yield_now() {
    if let Some(effects) = installed() {
        effects.yield_now().await;
    } else {
        yield_once().await;
    }
}

pub async fn consume_budget() {
    if let Some(effects) = installed() {
        effects.consume_budget().await;
    } else {
        yield_once().await;
    }
}

async fn yield_once() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }).await;
}

pub(crate) fn sleep_millis(value: &Value) -> Result<u64> {
    let Value::Duration { value, unit } = value else {
        return if matches!(value, Value::Null | Value::Undefined) { Ok(0) }
            else { Err(Anomaly::incorrect("xtdb.expression/function-type-mismatch", "sleep requires a duration")) };
    };
    // expression.clj/sleep multiplies under *unchecked-math*; this is not duration-unit conversion.
    let millis = value.wrapping_mul(unit.units_per_second() / 1000);
    u64::try_from(millis).map_err(|_| Anomaly::incorrect("xtdb/illegal-argument", "timeout value is negative"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_types::TimeUnit::*;

    #[test]
    fn expression_clj_sleep_preserves_its_literal_unit_multiplier() {
        for (value, unit, expected) in [(1, Second, 0), (-1, Second, 0), (3, Millisecond, 3), (3, Microsecond, 3_000), (3, Nanosecond, 3_000_000)] {
            assert_eq!(sleep_millis(&Value::Duration { value, unit }).unwrap(), expected);
        }
        assert_eq!(sleep_millis(&Value::Null).unwrap(), 0);
        assert_eq!(sleep_millis(&Value::Undefined).unwrap(), 0);
    }

    #[test]
    fn expression_clj_sleep_wraps_primitive_multiplication_before_negative_check() {
        for (value, unit) in [(-1, Millisecond), (-1, Microsecond), (i64::MAX, Microsecond)] {
            let error = sleep_millis(&Value::Duration { value, unit }).unwrap_err();
            assert_eq!(error.code, "xtdb/illegal-argument");
            assert_eq!(error.message.as_deref(), Some("timeout value is negative"));
        }
        for value in [i64::MIN, 1i64 << 61] {
            assert_eq!(sleep_millis(&Value::Duration { value, unit: Microsecond }).unwrap(), 0);
        }
    }
}

#[cfg(test)]
pub(crate) fn install_test_effects() {
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestEffects(AtomicU64);
    static TEST: TestEffects = TestEffects(AtomicU64::new(0));

    impl ExpressionEffects for TestEffects {
        fn draw_random(&self) -> Result<u64> {
            Ok(self.0.fetch_add(1 << 52, Ordering::Relaxed))
        }

        fn sleep(&self, duration: Duration) -> RuntimePause<'_> {
            Box::pin(tokio::time::sleep(duration))
        }

        fn yield_now(&self) -> RuntimePause<'_> {
            Box::pin(tokio::task::yield_now())
        }

        fn consume_budget(&self) -> RuntimePause<'_> {
            Box::pin(tokio::task::consume_budget())
        }
    }

    install_expression_effects(&TEST);
}
