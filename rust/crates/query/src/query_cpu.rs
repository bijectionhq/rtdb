use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::{Arc, atomic::{AtomicBool, AtomicU64, Ordering}},
    task::Poll,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyKind, Result};

#[derive(Default)]
pub struct QueryCpu {
    enabled: AtomicBool,
    nanos: AtomicU64,
    limit: Option<Mutex<CpuWindow>>,
}

struct CpuWindow {
    began: Instant,
    allowance: u64,
    used: u64,
}

impl CpuWindow {
    fn refresh(&mut self, now: Instant) {
        if now.duration_since(self.began) >= Duration::from_secs(1) {
            self.began = now;
            self.used = 0;
        }
    }
}

impl QueryCpu {
    pub fn limited(millis_per_second: u64) -> Result<Arc<Self>> {
        let allowance = millis_per_second.checked_mul(1_000_000).filter(|allowance| *allowance > 0)
            .ok_or_else(|| Anomaly::incorrect("rtdb/query-cpu-limit", "The query CPU allowance must be positive and representable"))?;
        thread_cpu_nanos().ok_or_else(|| Anomaly::unsupported("rtdb/query-cpu-limit", "This worker cannot measure thread CPU time"))?;
        Ok(Arc::new(Self {
            enabled: AtomicBool::new(true),
            nanos: AtomicU64::default(),
            limit: Some(Mutex::new(CpuWindow { began: Instant::now(), allowance, used: 0 })),
        }))
    }

    pub fn recent_millis(&self) -> u64 {
        self.limit.as_ref().map_or(0, |limit| {
            let mut window = limit.lock();
            window.refresh(Instant::now());
            window.used.div_ceil(1_000_000)
        })
    }

    fn exhausted(&self, now: Instant) -> bool {
        self.limit.as_ref().is_some_and(|limit| {
            let mut window = limit.lock();
            window.refresh(now);
            window.used >= window.allowance
        })
    }

    fn charge(&self, now: Instant, elapsed: u64) {
        self.nanos.fetch_add(elapsed, Ordering::Relaxed);
        if let Some(limit) = &self.limit {
            let mut window = limit.lock();
            window.refresh(now);
            window.used = window.used.saturating_add(elapsed);
        }
    }

    pub fn observe(&self) -> Option<u64> {
        if !self.enabled.load(Ordering::Relaxed) {
            thread_cpu_nanos()?;
            self.enabled.store(true, Ordering::Relaxed);
        }
        Some(self.nanos.load(Ordering::Relaxed))
    }

    pub fn is_observed(&self) -> bool { self.enabled.load(Ordering::Relaxed) }
}

pub(crate) fn measure<T>(counter: Arc<QueryCpu>, mut work: Pin<&mut impl Future<Output = Result<T>>>) -> impl Future<Output = Result<T>> + '_ {
    poll_fn(move |context| {
        if counter.exhausted(Instant::now()) {
            return Poll::Ready(Err(Anomaly::incorrect("rtdb/query-cpu-exhausted", "The database used its query CPU allowance")
                .with_kind(AnomalyKind::ResourceExhausted)));
        }
        let start = thread_cpu_nanos();
        let result = work.as_mut().poll(context);
        if let Some(elapsed) = start.zip(thread_cpu_nanos()).and_then(|(start, end)| end.checked_sub(start)) {
            counter.charge(Instant::now(), elapsed);
        }
        result
    })
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn thread_cpu_nanos() -> Option<u64> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // clock_gettime writes only to the valid, uniquely borrowed timespec.
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    if status != 0 { return None; }
    u64::try_from(time.tv_sec).ok()?.checked_mul(1_000_000_000)?.checked_add(u64::try_from(time.tv_nsec).ok()?)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn thread_cpu_nanos() -> Option<u64> { None }

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn protected_query_cpu_refuses_more_work_until_the_next_window() {
        let hot = QueryCpu::limited(10).unwrap();
        let healthy = QueryCpu::limited(10).unwrap();
        let now = Instant::now();
        hot.charge(now, 10_000_000);
        let mut blocked = std::pin::pin!(async { Ok(()) });
        assert_eq!(measure(hot.clone(), blocked.as_mut()).await.unwrap_err().code, "rtdb/query-cpu-exhausted");
        let mut peer = std::pin::pin!(async { Ok(7) });
        assert_eq!(measure(healthy, peer.as_mut()).await.unwrap(), 7);
        assert!(hot.exhausted(now));
        assert!(!hot.exhausted(now + Duration::from_secs(1)));
    }
}
