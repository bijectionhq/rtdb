use std::{
    num::NonZeroU64,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Duration, Instant},
};

use parking_lot::Mutex;

#[derive(Default)]
pub struct ThreadCpuMeter {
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

impl ThreadCpuMeter {
    pub fn limited(allowance: NonZeroU64) -> Option<Self> {
        thread_cpu_nanos()?;
        Some(Self {
            enabled: AtomicBool::new(true),
            nanos: AtomicU64::default(),
            limit: Some(Mutex::new(CpuWindow { began: Instant::now(), allowance: allowance.get(), used: 0 })),
        })
    }

    pub fn measure<T>(&self, work: impl FnOnce() -> T) -> Option<T> {
        if self.exhausted(Instant::now()) { return None; }
        let start = thread_cpu_nanos();
        let result = work();
        if let Some(elapsed) = start.zip(thread_cpu_nanos()).and_then(|(start, end)| end.checked_sub(start)) {
            self.charge(Instant::now(), elapsed);
        }
        Some(result)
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

    #[test]
    fn protected_query_cpu_refuses_more_work_until_the_next_window() {
        let allowance = NonZeroU64::new(10_000_000).unwrap();
        let hot = ThreadCpuMeter::limited(allowance).unwrap();
        let healthy = ThreadCpuMeter::limited(allowance).unwrap();
        let now = Instant::now();
        hot.charge(now, 10_000_000);
        assert!(hot.measure::<()>(|| panic!("exhausted work must not run")).is_none());
        assert_eq!(healthy.measure(|| 7), Some(7));
        assert!(hot.exhausted(now));
        assert!(!hot.exhausted(now + Duration::from_secs(1)));
    }
}
