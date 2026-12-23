//! The production effects: Logkeeper's host port (`logkeeper_contract::effects::Host`: Tokio's timeline, the boot
//! clock, OS wall time and the OS CSPRNG) and this crate's thread CPU meter (Pass G items 2 and 4; Pass O §3.2:
//! `MemoryMedia::new(Effects)` and every crate test that needs no virtual time take them from here).

use std::{sync::Arc, time::Duration};

use logkeeper_contract::effects::{Entropy, Host, Monotonic, WallClock};
use rtdb_value::error::{Anomaly, Result};

use crate::{CpuMeter, Effects};

/// The OS's current-thread CPU time.
pub struct ThreadCpu;

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl CpuMeter for ThreadCpu {
    #[allow(unsafe_code)]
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

/// The production [`Effects`] value: one [`Host`] port and the [`ThreadCpu`] meter.
pub fn effects() -> Effects {
    let host = Arc::new(Host::new());
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let cpu: Option<Arc<dyn CpuMeter>> = Some(Arc::new(ThreadCpu) as Arc<dyn CpuMeter>);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let cpu: Option<Arc<dyn CpuMeter>> = None;
    Effects::new(
        Arc::clone(&host) as Arc<dyn Monotonic>,
        Arc::clone(&host) as Arc<dyn WallClock>,
        host as Arc<dyn Entropy>,
        cpu,
    )
}

/// The host's monotonic timeline as a shared port.
pub fn monotonic() -> Arc<dyn Monotonic> {
    Arc::new(Host::new())
}

/// The host's entropy source as a shared port.
pub fn entropy() -> Arc<dyn Entropy> {
    Arc::new(Host::new())
}

/// The host's wall clock as a shared port.
pub fn wall() -> Arc<dyn WallClock> {
    Arc::new(Host::new())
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
