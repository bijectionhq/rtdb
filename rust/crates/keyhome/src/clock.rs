use std::time::Duration;

/// A clock that keeps counting while the process or host is suspended, which a cached key's lease is checked against
/// before every use: a key cached before a pause is never used more than [`crate::L_KEY`] past its unwrap.
pub trait LeaseClock: Send + Sync {
    fn now(&self) -> Duration;
}

/// `CLOCK_BOOTTIME` on Linux and `CLOCK_MONOTONIC` on Apple platforms, where it keeps counting through sleep.
/// `CLOCK_MONOTONIC` on Linux stops during suspend, so it is not used there.
#[derive(Clone, Copy, Debug, Default)]
pub struct BootClock;

impl LeaseClock for BootClock {
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    fn now(&self) -> Duration {
        #[cfg(target_os = "linux")]
        let clock = libc::CLOCK_BOOTTIME;
        #[cfg(target_vendor = "apple")]
        let clock = libc::CLOCK_MONOTONIC;
        let mut spec = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `spec` is a valid, writable timespec.
        let status = unsafe { libc::clock_gettime(clock, &mut spec) };
        assert_eq!(status, 0, "the boot-time clock is always available");
        Duration::new(u64::try_from(spec.tv_sec).unwrap_or(0), u32::try_from(spec.tv_nsec).unwrap_or(0))
    }

    #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
    fn now(&self) -> Duration {
        compile_error!("the key home needs a clock that counts through suspend on this platform");
    }
}

/// A cached value usable until `until` on a [`LeaseClock`].
pub(crate) struct Leased<T> {
    pub(crate) value: T,
    pub(crate) until: Duration,
}

impl<T: Clone> Leased<T> {
    pub(crate) fn live(&self, clock: &dyn LeaseClock) -> Option<T> {
        (clock.now() < self.until).then(|| self.value.clone())
    }
}
