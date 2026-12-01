use std::time::Duration;

use rtdb_types::{Anomaly, Result};
use rtdb_stream_journal::QuorumClock;

use super::ActivationAuthority;

pub(super) type ElapsedClock = dyn Fn() -> Option<Duration> + Send + Sync;

pub(super) const MAX_GRANT_MICROS: u64 = 5_000_000;
const CLOCK_RATE_BOUND_PPM: u64 = 1_000;
const PARTS_PER_MILLION: u64 = 1_000_000;

pub(super) const HOLDER_WINDOW: Duration = Duration::from_micros(
    MAX_GRANT_MICROS - rate_margin_micros(MAX_GRANT_MICROS),
);

pub(super) const DRAIN_WINDOW: Duration = Duration::from_micros(
    MAX_GRANT_MICROS + rate_margin_micros(MAX_GRANT_MICROS),
);
pub(super) const QUORUM_CLOCK_TIMEOUT: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(transparent)]
pub(in crate::multi) struct GrantExpiry(i64);

impl GrantExpiry {
    pub(super) fn after_closure(sample: &QuorumClock) -> Option<Self> {
        let upper = sample.bounds().iter().map(|bound| bound.upper_micros).max()?;
        (upper > 0).then_some(Self(upper.checked_add(DRAIN_WINDOW.as_micros().try_into().ok()?)?))
    }

    pub(super) fn elapsed(self, sample: &QuorumClock) -> bool {
        sample.bounds().len() >= sample.quorum()
            && sample.bounds().iter().all(|bound| bound.lower_micros >= self.0)
    }

    pub(super) fn valid(self) -> bool {
        self.0 > 0
    }
}

const fn rate_margin_micros(window: u64) -> u64 {
    (window * CLOCK_RATE_BOUND_PPM).div_ceil(PARTS_PER_MILLION)
}

pub(super) async fn wait_out(clock: &ElapsedClock, window: Duration) -> Result<()> {
    let started = clock().ok_or_else(unavailable)?;
    wait_from(clock, started, window).await
}

pub(super) async fn wait_from(clock: &ElapsedClock, started: Duration, window: Duration) -> Result<()> {
    loop {
        let elapsed = clock()
            .and_then(|now| now.checked_sub(started))
            .ok_or_else(unavailable)?;
        let Some(remaining) = window.checked_sub(elapsed).filter(|remaining| !remaining.is_zero()) else {
            return Ok(());
        };
        // Tokio's timer may pause in suspend. Sample the continuous clock
        // again shortly after resume.
        tokio::time::sleep(remaining.min(Duration::from_millis(100))).await;
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(super) fn continuous_now() -> Option<Duration> {
    #[cfg(target_os = "linux")]
    let clock = libc::CLOCK_BOOTTIME;
    #[cfg(target_os = "macos")]
    let clock = libc::CLOCK_MONOTONIC_RAW;

    let mut sample = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // clock_gettime writes only to the live, uniquely borrowed timespec.
    if unsafe { libc::clock_gettime(clock, &mut sample) } != 0 {
        return None;
    }
    let seconds = u64::try_from(sample.tv_sec).ok()?;
    let nanos = u32::try_from(sample.tv_nsec).ok()?;
    (nanos < 1_000_000_000).then(|| Duration::new(seconds, nanos))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(super) fn continuous_now() -> Option<Duration> {
    None
}

pub(super) fn unavailable() -> Anomaly {
    Anomaly::unsupported(
        "rtdb/activation-clock",
        "Activation requires a suspend-aware monotonic clock with a commissioned rate bound",
    )
}

impl ActivationAuthority {
    async fn sample_activation_clock(&self, name: &str) -> Option<QuorumClock> {
        let stream = self.control_stream(name).ok()?;
        let journal = &self.shard(name).await.ok()?.journal;
        tokio::time::timeout(QUORUM_CLOCK_TIMEOUT, journal.sample_clock(stream)).await.ok()?.ok()
    }

    pub(super) async fn grant_expiry_after_closure(&self, name: &str) -> Option<GrantExpiry> {
        if !self.record_grant_expiry { return None; }
        self.certify_grant_expiry(name).await
    }

    pub(super) async fn certify_grant_expiry(&self, name: &str) -> Option<GrantExpiry> {
        GrantExpiry::after_closure(&self.sample_activation_clock(name).await?)
    }

    pub(super) async fn observe_grant_expiry(
        &self, name: &str, observed_at: Option<Duration>, grant_expiry: Option<GrantExpiry>,
    ) -> Result<Option<&'static str>> {
        let elapsed = observed_at.and_then(|started| (self.clock)()?.checked_sub(started));
        if elapsed.is_some_and(|elapsed| elapsed >= DRAIN_WINDOW) {
            return Ok(Some("elapsed_clock"));
        }
        if let Some(expiry) = grant_expiry
            && self.sample_activation_clock(name).await.is_some_and(|sample| expiry.elapsed(&sample))
        {
            return Ok(Some("quorum_clock"));
        }
        if elapsed.is_none() && grant_expiry.is_none() { return Err(unavailable()); }
        Ok(None)
    }

    pub(super) async fn wait_for_grant_expiry(
        &self, name: &str, local_closure: Option<Duration>, grant_expiry: Option<GrantExpiry>,
    ) -> Result<&'static str> {
        let elapsed = async {
            match local_closure {
                Some(observed) => wait_from(self.clock.as_ref(), observed, DRAIN_WINDOW).await,
                None => wait_out(self.clock.as_ref(), DRAIN_WINDOW).await,
            }
        };
        let Some(grant_expiry) = grant_expiry else { return elapsed.await.map(|()| "elapsed_clock"); };
        let attested = async {
            loop {
                if self.sample_activation_clock(name).await.is_some_and(|sample| grant_expiry.elapsed(&sample)) {
                    return "quorum_clock";
                }
                tokio::time::sleep(QUORUM_CLOCK_TIMEOUT).await;
            }
        };
        tokio::select! {
            result = elapsed => result.map(|()| "elapsed_clock"),
            evidence = attested => Ok(evidence),
        }
    }
}
