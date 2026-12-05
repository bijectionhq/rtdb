use std::sync::Arc;

use rtdb_observe::storage_trace::{QueryStage, StorageTrace};
use rtdb_budget::runtime::HostClock;

pub(crate) struct PointSample {
    trace: &'static dyn StorageTrace,
    started_ns: u64,
}

impl PointSample {
    pub fn start(trace: &'static dyn StorageTrace) -> Self {
        Self { trace, started_ns: trace.point_now_ns() }
    }

    pub fn finish(self, stage: QueryStage) {
        self.trace.point_query(stage, self.started_ns, self.trace.point_now_ns());
    }
}

pub(crate) async fn observe_scheduling<T>(
    clock: &'static dyn HostClock,
    point: impl std::future::Future<Output = T>,
) -> (T, u64) {
    use std::{future::poll_fn, pin::pin, sync::atomic::{AtomicU64, Ordering}, task::Context};
    use futures::task::{ArcWake, AtomicWaker, waker_ref};

    struct ReadWake {
        clock: &'static dyn HostClock,
        start: std::time::Instant,
        ready: AtomicU64,
        parent: AtomicWaker,
    }

    impl ArcWake for ReadWake {
        fn wake_by_ref(wake: &Arc<Self>) {
            let now = (wake.clock.steady_now().saturating_duration_since(wake.start).as_nanos() as u64).saturating_add(1);
            let _ = wake.ready.compare_exchange(0, now, Ordering::AcqRel, Ordering::Relaxed);
            wake.parent.wake();
        }
    }

    let wake = Arc::new(ReadWake { clock, start: clock.steady_now(), ready: AtomicU64::new(0), parent: AtomicWaker::new() });
    let mut point = pin!(point);
    let mut poll_ended = 0;
    let mut execution_wait_ns = 0u64;
    let output = poll_fn(|context| {
        wake.parent.register(context.waker());
        let ready = wake.ready.swap(0, Ordering::AcqRel);
        let now = wake.clock.steady_now().saturating_duration_since(wake.start).as_nanos() as u64;
        if ready != 0 { execution_wait_ns = execution_wait_ns.saturating_add(now.saturating_sub(ready.max(poll_ended))); }
        let waker = waker_ref(&wake);
        let result = point.as_mut().poll(&mut Context::from_waker(&waker));
        poll_ended = wake.clock.steady_now().saturating_duration_since(wake.start).as_nanos() as u64;
        result
    }).await;
    (output, execution_wait_ns)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn point_scheduling_forwards_the_child_wake() {
        use std::{future::poll_fn, task::Poll, time::Duration};

        let mut polled = false;
        let point = poll_fn(|context| {
            if std::mem::replace(&mut polled, true) { return Poll::Ready(42); }
            context.waker().wake_by_ref();
            Poll::Pending
        });
        let (value, _) = tokio::time::timeout(Duration::from_secs(1), observe_scheduling(&rtdb_testkit::TestHostClock, point)).await.unwrap();
        assert_eq!(value, 42);
    }
}
