#[path = "query_cpu_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query_cpu_step;

use std::{
    future::{Future, poll_fn},
    num::NonZeroU64,
    pin::Pin,
    sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}},
    task::Poll,
};

use parking_lot::Mutex;
use bijection_effects::{Monotonic, Tick};
use rtdb_effects::CpuMeter;
use rtdb_value::error::{Anomaly, Kind, Result};

#[derive(Default)]
pub struct QueryCpu {
    enabled: AtomicBool,
    nanos: AtomicU64,
    cpu: Option<Arc<dyn CpuMeter>>,
    limit: Option<Mutex<CpuWindow>>,
}

struct CpuWindow {
    monotonic: Arc<dyn Monotonic>,
    began: Tick,
    allowance: NonZeroU64,
    used: u64,
}

impl CpuWindow {
    fn new(monotonic: Arc<dyn Monotonic>, allowance: NonZeroU64) -> Self {
        let began = monotonic.now();
        Self { monotonic, began, allowance, used: 0 }
    }

    fn refresh(&mut self) {
        let now = self.monotonic.now();
        if query_cpu_step::window_elapsed(now.saturating_duration_since(self.began).as_secs()) {
            self.began = now;
            self.used = 0;
        }
    }
}

impl QueryCpu {
    pub fn new(cpu: Option<Arc<dyn CpuMeter>>) -> Self {
        Self {
            enabled: AtomicBool::new(false),
            nanos: AtomicU64::default(),
            cpu,
            limit: None,
        }
    }

    pub fn limited(
        millis_per_second: u64,
        cpu: Arc<dyn CpuMeter>,
        monotonic: Arc<dyn Monotonic>,
    ) -> Result<Arc<Self>> {
        let allowance = query_cpu_step::allowance_nanos(millis_per_second).and_then(NonZeroU64::new)
            .ok_or_else(|| Anomaly::from_code(crate::errors::QUERY_CPU_LIMIT, "The query CPU allowance must be positive and representable"))?;
        if thread_cpu_nanos(cpu.as_ref()).is_none() {
            return Err(Anomaly::from_code(crate::errors::CPU_TIME_UNMEASURABLE, "This worker cannot measure thread CPU time"));
        }
        Ok(Arc::new(Self {
            enabled: AtomicBool::new(true),
            nanos: AtomicU64::default(),
            cpu: Some(cpu),
            limit: Some(Mutex::new(CpuWindow::new(monotonic, allowance))),
        }))
    }

    pub fn recent_millis(&self) -> u64 {
        self.limit.as_ref().map_or(0, |limit| {
            let mut window = limit.lock();
            window.refresh();
            query_cpu_step::recent_millis(window.used)
        })
    }

    pub fn observe(&self) -> Option<u64> {
        let cpu = self.cpu.as_ref()?;
        if !self.is_observed() {
            thread_cpu_nanos(cpu.as_ref())?;
            self.enabled.store(true, Ordering::Relaxed);
        }
        Some(self.nanos.load(Ordering::Relaxed))
    }

    pub fn is_observed(&self) -> bool { self.enabled.load(Ordering::Relaxed) }

    fn measure_poll<T>(&self, work: impl FnOnce() -> T) -> Option<T> {
        if self.exhausted() { return None; }
        Some(self.count(work))
    }

    /// Runs work that must finish once it begins, and charges it. An allowance that it uses up refuses the next poll.
    pub(crate) fn count<T>(&self, work: impl FnOnce() -> T) -> T {
        let started = self.cpu.as_deref().and_then(thread_cpu_nanos);
        let result = work();
        let ended = self.cpu.as_deref().and_then(thread_cpu_nanos);
        if let Some(elapsed) = query_cpu_step::elapsed(started, ended) {
            self.charge(elapsed);
        }
        result
    }

    fn exhausted(&self) -> bool {
        self.limit.as_ref().is_some_and(|limit| {
            let mut window = limit.lock();
            window.refresh();
            query_cpu_step::exhausted(window.used, window.allowance.get())
        })
    }

    fn charge(&self, elapsed: u64) {
        self.nanos.fetch_add(elapsed, Ordering::Relaxed);
        if let Some(limit) = &self.limit {
            let mut window = limit.lock();
            window.refresh();
            window.used = query_cpu_step::charge(window.used, elapsed);
        }
    }
}

pub(crate) fn measure<T>(counter: Arc<QueryCpu>, mut work: Pin<&mut impl Future<Output = Result<T>>>) -> impl Future<Output = Result<T>> + '_ {
    poll_fn(move |context| {
        counter.measure_poll(|| work.as_mut().poll(context)).unwrap_or_else(|| {
            Poll::Ready(Err(Anomaly::from_code(crate::errors::QUERY_CPU_EXHAUSTED, "The database used its query CPU allowance")))
        })
    })
}

/// The calling thread's CPU time in nanoseconds, or `None` where `cpu` cannot measure it.
fn thread_cpu_nanos(cpu: &dyn CpuMeter) -> Option<u64> {
    cpu.thread_cpu().ok().and_then(|elapsed| query_cpu_step::sample_nanos(elapsed.as_nanos()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bijection_effects::Pause;

    struct TestMonotonic {
        base: Tick,
        nanos: AtomicU64,
    }

    impl TestMonotonic {
        fn new(nanos: u64) -> Self {
            Self { base: Tick::from_std(std::time::Instant::now()), nanos: AtomicU64::new(nanos) }
        }
    }

    impl Monotonic for TestMonotonic {
        fn now(&self) -> Tick {
            self.base + std::time::Duration::from_nanos(self.nanos.load(Ordering::Relaxed))
        }

        fn sleep_until(&self, _deadline: Tick) -> Pause<'_> {
            Box::pin(std::future::ready(()))
        }

        fn yield_now(&self) -> Pause<'_> {
            Box::pin(std::future::ready(()))
        }

        fn cooperate(&self) -> Pause<'_> {
            Box::pin(std::future::ready(()))
        }
    }

    struct TestCpuMeter {
        nanos: Option<AtomicU64>,
    }

    impl CpuMeter for TestCpuMeter {
        fn thread_cpu(&self) -> Result<std::time::Duration> {
            self.nanos.as_ref().map(|nanos| std::time::Duration::from_nanos(nanos.load(Ordering::Relaxed)))
                .ok_or_else(|| Anomaly::from_code(rtdb_value::error::Code::new("rtdb/test-cpu", rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported)), "This meter measures nothing"))
        }
    }

    #[test]
    fn protected_query_cpu_refuses_more_work_until_the_next_window() {
        let monotonic = Arc::new(TestMonotonic::new(0));
        let cpu = Arc::new(TestCpuMeter { nanos: Some(AtomicU64::new(0)) });
        let hot = QueryCpu::limited(10, Arc::clone(&cpu) as Arc<dyn CpuMeter>, Arc::clone(&monotonic) as Arc<dyn Monotonic>).unwrap();
        let healthy = QueryCpu::limited(10, Arc::clone(&cpu) as Arc<dyn CpuMeter>, Arc::clone(&monotonic) as Arc<dyn Monotonic>).unwrap();
        hot.count(|| cpu.nanos.as_ref().unwrap().fetch_add(10_000_000, Ordering::Relaxed));
        assert!(hot.measure_poll::<()>(|| panic!("exhausted work must not run")).is_none());
        assert_eq!(healthy.measure_poll(|| 7), Some(7));
        assert_eq!(hot.recent_millis(), 10);
        monotonic.nanos.store(1_000_000_000, Ordering::Relaxed);
        assert_eq!(hot.recent_millis(), 0);
        assert_eq!(hot.measure_poll(|| 7), Some(7));
    }

    #[test]
    fn limited_refuses_absent_cpu_meter_and_unbounded_observes_supplied_meter() {
        let monotonic = Arc::new(TestMonotonic::new(0));
        let missing = Arc::new(TestCpuMeter { nanos: None });
        assert!(QueryCpu::limited(10, missing, Arc::clone(&monotonic) as Arc<dyn Monotonic>).is_err());

        let cpu = Arc::new(TestCpuMeter { nanos: Some(AtomicU64::new(1_000)) });
        let tracker = QueryCpu::new(Some(Arc::clone(&cpu) as Arc<dyn CpuMeter>));
        assert!(!tracker.is_observed());
        assert_eq!(tracker.observe(), Some(0));
        assert!(tracker.is_observed());
        tracker.measure_poll(|| {
            cpu.nanos.as_ref().unwrap().fetch_add(2_500, Ordering::Relaxed);
        });
        assert_eq!(tracker.observe(), Some(2_500));
        assert_eq!(tracker.count(|| cpu.nanos.as_ref().unwrap().fetch_add(500, Ordering::Relaxed)), 3_500);
        assert_eq!(tracker.observe(), Some(3_000));

        let inert = QueryCpu::new(None);
        assert_eq!(inert.observe(), None);
        assert!(!inert.is_observed());
    }
}
