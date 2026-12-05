use std::{future::{Future, poll_fn}, pin::Pin, sync::OnceLock, task::Poll, time::Duration};

use rtdb_value::error::Result;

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

pub fn expression_effects() -> Option<&'static dyn ExpressionEffects> {
    EFFECTS.get().copied()
}

pub async fn yield_now() {
    if let Some(effects) = expression_effects() {
        effects.yield_now().await;
    } else {
        yield_once().await;
    }
}

pub async fn consume_budget() {
    if let Some(effects) = expression_effects() {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{future::ready, sync::atomic::{AtomicUsize, Ordering}, task::{Context, Waker}};

    struct Host {
        budgets: AtomicUsize,
        yields: AtomicUsize,
    }

    impl ExpressionEffects for Host {
        fn draw_random(&self) -> Result<u64> { Ok(0) }
        fn sleep(&self, _: Duration) -> RuntimePause<'_> { Box::pin(ready(())) }
        fn yield_now(&self) -> RuntimePause<'_> {
            self.yields.fetch_add(1, Ordering::Relaxed);
            Box::pin(ready(()))
        }
        fn consume_budget(&self) -> RuntimePause<'_> {
            self.budgets.fetch_add(1, Ordering::Relaxed);
            Box::pin(ready(()))
        }
    }

    #[test]
    fn cooperation_suspends_without_a_host_and_dispatches_to_the_installed_host() {
        let waker = Waker::noop();
        let mut context = Context::from_waker(waker);
        let mut budget = std::pin::pin!(consume_budget());
        let mut yield_ = std::pin::pin!(yield_now());
        assert_eq!(budget.as_mut().poll(&mut context), Poll::Pending);
        assert_eq!(budget.as_mut().poll(&mut context), Poll::Ready(()));
        assert_eq!(yield_.as_mut().poll(&mut context), Poll::Pending);
        assert_eq!(yield_.as_mut().poll(&mut context), Poll::Ready(()));

        static HOST: Host = Host { budgets: AtomicUsize::new(0), yields: AtomicUsize::new(0) };
        install_expression_effects(&HOST);
        assert_eq!(std::pin::pin!(consume_budget()).poll(&mut context), Poll::Ready(()));
        assert_eq!(std::pin::pin!(yield_now()).poll(&mut context), Poll::Ready(()));
        assert_eq!(HOST.budgets.load(Ordering::Relaxed), 1);
        assert_eq!(HOST.yields.load(Ordering::Relaxed), 1);
    }
}

/// Local time for pacing, transport cutoffs, and observation.
pub trait HostClock: Send + Sync {
    fn runtime_now(&self) -> std::time::Instant;
    fn steady_now(&self) -> std::time::Instant;
    fn wall_now(&self) -> std::time::SystemTime;
}
