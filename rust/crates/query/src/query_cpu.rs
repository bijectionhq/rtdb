use std::{
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::Pin,
    sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}},
    task::Poll,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use rtdb_observe::{ThreadCpuClock, thread_cpu_clock};
use {rtdb_value::error::{Anomaly, AnomalyKind, Result}, rtdb_budget::runtime::HostClock};

#[derive(Default)]
pub struct QueryCpu {
    enabled: AtomicBool,
    nanos: AtomicU64,
    limit: Option<Mutex<CpuWindow>>,
}

struct CpuWindow {
    clock: &'static dyn HostClock,
    began: Instant,
    allowance: NonZeroU64,
    used: u64,
}

impl CpuWindow {
    fn new(clock: &'static dyn HostClock, allowance: NonZeroU64) -> Self {
        Self { clock, began: clock.steady_now(), allowance, used: 0 }
    }

    fn refresh(&mut self) {
        let now = self.clock.steady_now();
        if now.saturating_duration_since(self.began) >= Duration::from_secs(1) {
            self.began = now;
            self.used = 0;
        }
    }
}

impl QueryCpu {
    pub fn limited(millis_per_second: u64) -> Result<Arc<Self>> {
        let allowance = millis_per_second.checked_mul(1_000_000).and_then(NonZeroU64::new)
            .ok_or_else(|| Anomaly::incorrect("rtdb/query-cpu-limit", "The query CPU allowance must be positive and representable"))?;
        let clock = thread_cpu_clock().filter(|clock| clock.thread_cpu_nanos().is_some())
            .ok_or_else(|| Anomaly::unsupported("rtdb/query-cpu-limit", "This worker cannot measure thread CPU time"))?;
        Ok(Arc::new(Self {
            enabled: AtomicBool::new(true),
            nanos: AtomicU64::default(),
            limit: Some(Mutex::new(CpuWindow::new(clock, allowance))),
        }))
    }

    pub fn recent_millis(&self) -> u64 {
        self.limit.as_ref().map_or(0, |limit| {
            let mut window = limit.lock();
            window.refresh();
            window.used.div_ceil(1_000_000)
        })
    }

    pub fn observe(&self) -> Option<u64> {
        if !self.is_observed() {
            thread_cpu_clock()?.thread_cpu_nanos()?;
            self.enabled.store(true, Ordering::Relaxed);
        }
        Some(self.nanos.load(Ordering::Relaxed))
    }

    pub fn is_observed(&self) -> bool { self.enabled.load(Ordering::Relaxed) }

    fn measure_poll<T>(&self, work: impl FnOnce() -> T) -> Option<T> {
        if self.exhausted() { return None; }
        let clock = thread_cpu_clock();
        let started = clock.and_then(ThreadCpuClock::thread_cpu_nanos);
        let result = work();
        if let Some(elapsed) = started.zip(clock.and_then(ThreadCpuClock::thread_cpu_nanos)).and_then(|(start, end)| end.checked_sub(start)) {
            self.charge(elapsed);
        }
        Some(result)
    }

    fn exhausted(&self) -> bool {
        self.limit.as_ref().is_some_and(|limit| {
            let mut window = limit.lock();
            window.refresh();
            window.used >= window.allowance.get()
        })
    }

    fn charge(&self, elapsed: u64) {
        self.nanos.fetch_add(elapsed, Ordering::Relaxed);
        if let Some(limit) = &self.limit {
            let mut window = limit.lock();
            window.refresh();
            window.used = window.used.saturating_add(elapsed);
        }
    }
}

pub(crate) fn measure<T>(counter: Arc<QueryCpu>, mut work: Pin<&mut impl Future<Output = Result<T>>>) -> impl Future<Output = Result<T>> + '_ {
    poll_fn(move |context| {
        counter.measure_poll(|| work.as_mut().poll(context)).unwrap_or_else(|| {
            Poll::Ready(Err(Anomaly::incorrect("rtdb/query-cpu-exhausted", "The database used its query CPU allowance")
                .with_kind(AnomalyKind::ResourceExhausted)))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::OnceLock, time::SystemTime};

    struct Clock {
        origin: OnceLock<Instant>,
        millis: AtomicU64,
    }
    impl HostClock for Clock {
        fn runtime_now(&self) -> Instant { panic!("CPU windows use steady time") }
        fn steady_now(&self) -> Instant {
            *self.origin.get_or_init(Instant::now) + Duration::from_millis(self.millis.load(Ordering::Relaxed))
        }
        fn wall_now(&self) -> SystemTime { panic!("CPU windows use steady time") }
    }

    #[test]
    fn protected_query_cpu_refuses_more_work_until_the_next_window() {
        static CLOCK: Clock = Clock { origin: OnceLock::new(), millis: AtomicU64::new(0) };
        let meter = || QueryCpu {
            limit: Some(Mutex::new(CpuWindow::new(&CLOCK, NonZeroU64::new(10_000_000).unwrap()))),
            ..QueryCpu::default()
        };
        let hot = meter();
        let healthy = meter();
        hot.charge(10_000_000);
        assert!(hot.measure_poll::<()>(|| panic!("exhausted work must not run")).is_none());
        assert_eq!(healthy.measure_poll(|| 7), Some(7));
        assert_eq!(hot.recent_millis(), 10);
        CLOCK.millis.store(1000, Ordering::Relaxed);
        assert_eq!(hot.recent_millis(), 0);
        assert_eq!(hot.measure_poll(|| 7), Some(7));
    }
}
