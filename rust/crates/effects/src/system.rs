//! The production effects (`SystemEffects`): OS wall time, Tokio monotonic time, the OS CSPRNG and thread CPU time
//! (Pass G items 2 and 4; Pass O §3.2: `MemoryMedia::new(Effects)` and every crate test that needs no virtual time
//! take them from here).

use std::{sync::Arc, time::Duration};

use rtdb_value::error::{Anomaly, Result};

use crate::{CpuMeter, Effects, Entropy, Monotonic, Pause, Tick, WallClock, WallTime};

/// Production passive host effects backed by OS wall time, Tokio monotonic time, OS CSPRNG, and thread CPU time.
pub struct SystemEffects;

impl SystemEffects {
    pub fn new() -> Self {
        Self
    }
}

impl Default for SystemEffects {
    fn default() -> Self {
        Self::new()
    }
}

impl Monotonic for SystemEffects {
    fn now(&self) -> Tick {
        Tick::from_tokio(tokio::time::Instant::now())
    }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        Box::pin(tokio::time::sleep_until(deadline.into_tokio()))
    }

    fn yield_now(&self) -> Pause<'_> {
        Box::pin(tokio::task::yield_now())
    }

    fn cooperate(&self) -> Pause<'_> {
        Box::pin(tokio::task::consume_budget())
    }

    /// `CLOCK_BOOTTIME` on Linux and `CLOCK_MONOTONIC` on Apple platforms, which keeps counting through sleep: the
    /// clock Logkeeper's `keyhome::BootClock` reads for key leases. This crate also builds for WASI, where `keyhome`
    /// does not, so it reads the clock itself; elsewhere there is none.
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    fn through_suspend(&self) -> Option<Duration> {
        #[cfg(target_os = "linux")]
        let clock = libc::CLOCK_BOOTTIME;
        #[cfg(target_vendor = "apple")]
        let clock = libc::CLOCK_MONOTONIC;
        let mut spec = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `spec` is a valid, writable timespec.
        let status = unsafe { libc::clock_gettime(clock, &mut spec) };
        if status != 0 {
            return None;
        }
        Some(Duration::new(u64::try_from(spec.tv_sec).ok()?, u32::try_from(spec.tv_nsec).ok()?))
    }
}

impl WallClock for SystemEffects {
    fn now(&self) -> WallTime {
        WallTime::from_system_time(std::time::SystemTime::now())
    }
}

impl Entropy for SystemEffects {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        rtdb_crypto::symmetric::fill_random(dest).map_err(|_| {
            Anomaly::from_code(crate::errors::ENTROPY, "Could not draw random bytes from the OS entropy source")
        })
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl CpuMeter for SystemEffects {
    fn thread_cpu(&self) -> Result<Duration> {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: clock_gettime writes only into the uniquely borrowed timespec.
        let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
        if status != 0 {
            return Err(Anomaly::from_code(crate::errors::THREAD_CPU, "Could not read thread CPU time from the OS"));
        }
        let secs = u64::try_from(ts.tv_sec).map_err(|_| {
            Anomaly::from_code(crate::errors::THREAD_CPU, "Negative thread CPU seconds")
        })?;
        let nanos = u32::try_from(ts.tv_nsec).map_err(|_| {
            Anomaly::from_code(crate::errors::THREAD_CPU, "Invalid thread CPU nanoseconds")
        })?;
        Ok(Duration::new(secs, nanos))
    }
}

/// The production [`Effects`] value: every port backed by one [`SystemEffects`].
pub fn effects() -> Effects {
    let host = Arc::new(SystemEffects::new());
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let cpu: Option<Arc<dyn CpuMeter>> = Some(Arc::clone(&host) as Arc<dyn CpuMeter>);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let cpu: Option<Arc<dyn CpuMeter>> = None;
    Effects::new(
        Arc::clone(&host) as Arc<dyn Monotonic>,
        Arc::clone(&host) as Arc<dyn WallClock>,
        host as Arc<dyn Entropy>,
        cpu,
    )
}

/// The OS monotonic clock as a shared port.
pub fn monotonic() -> Arc<dyn Monotonic> {
    Arc::new(SystemEffects::new())
}

/// The OS entropy source as a shared port.
pub fn entropy() -> Arc<dyn Entropy> {
    Arc::new(SystemEffects::new())
}

/// The OS wall clock as a shared port.
pub fn wall() -> Arc<dyn WallClock> {
    Arc::new(SystemEffects::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn system_effects_supply_entropy_and_wall_time() {
        let effects = effects();
        let first = effects.entropy().draw_u64().unwrap();
        let second = effects.entropy().draw_u64().unwrap();
        assert_ne!(first, second);
        let wall = effects.wall().now();
        assert!(wall.as_secs() > 1_600_000_000);
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        assert!(effects.cpu().unwrap().thread_cpu().is_ok());
    }
}
