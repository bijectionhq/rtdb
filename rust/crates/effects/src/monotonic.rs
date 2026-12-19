use std::{
    future::Future,
    ops::{Add, Sub},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

pub type Pause<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// The single monotonic instant used for spans, timers, waits, and query CPU windows.
/// Never persisted.
///
/// A tick stops while the host is suspended (Linux `CLOCK_MONOTONIC`, Apple `mach_absolute_time`), so it may only
/// schedule, wait, or end an interval whose holder loses nothing by overstaying it. A holder's safety interval (a head
/// lease) ends on [`Monotonic::through_suspend`], which keeps counting.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Tick(tokio::time::Instant);

impl Tick {
    pub fn from_tokio(instant: tokio::time::Instant) -> Self {
        Self(instant)
    }

    pub fn into_tokio(self) -> tokio::time::Instant {
        self.0
    }

    pub fn from_std(instant: std::time::Instant) -> Self {
        Self(tokio::time::Instant::from_std(instant))
    }

    pub fn into_std(self) -> std::time::Instant {
        self.0.into_std()
    }

    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        self.0.checked_add(duration).map(Self)
    }

    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        self.0.checked_sub(duration).map(Self)
    }

    pub fn saturating_add(self, duration: Duration) -> Self {
        self.checked_add(duration).unwrap_or(self)
    }

    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.0.saturating_duration_since(earlier.0)
    }

    pub fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
        self.0.checked_duration_since(earlier.0)
    }

    pub fn duration_since(self, earlier: Self) -> Duration {
        self.0.duration_since(earlier.0)
    }
}

impl Add<Duration> for Tick {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self::Output {
        Self(self.0 + rhs)
    }
}

impl Sub<Duration> for Tick {
    type Output = Self;

    fn sub(self, rhs: Duration) -> Self::Output {
        Self(self.0 - rhs)
    }
}

impl Sub<Tick> for Tick {
    type Output = Duration;

    fn sub(self, rhs: Tick) -> Self::Output {
        self.0.saturating_duration_since(rhs.0)
    }
}

/// What a transport cutoff counts a host suspend on, read beside its scheduling [`Tick`]: the host wall clock, or the
/// port's suspend-counting clock ([`Monotonic::through_suspend`]). The scheduling tick stops while the host is
/// suspended, so every cutoff keeps one of these arms. A relayed answer's cutoff is always `ThroughSuspend`
/// (monotonic-only): no host wall clock reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuspendSample {
    /// A host wall reading: the cutoff of an authority whose end is a wall-defined instant (a capability expiry).
    Wall(crate::wall::WallTime),
    /// A [`Monotonic::through_suspend`] reading of the same port as the tick.
    ThroughSuspend(Duration),
}

/// A relay hop's own clock sample, taken before it sends the request a relayed answer replies to (Lean
/// `Logkeeper.WitnessedTime.Relay`, the anchor `r`). The origin's keeper round begins after the request arrives, so the
/// true time since this sample bounds the true time since that round began: what the hop carries the origin's witness
/// forward by (`rtdb_value::relay`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayAnchor {
    tick: Tick,
    through_suspend: Option<Duration>,
}

impl RelayAnchor {
    /// Samples `monotonic` now, on its suspend-counting clock too when it has one.
    pub fn sample(monotonic: &dyn Monotonic) -> Self {
        Self { tick: monotonic.now(), through_suspend: monotonic.through_suspend() }
    }

    /// What `monotonic` has counted since this anchor: the larger of the scheduling clock's count and the
    /// suspend-counting clock's, so a suspend is counted whenever the port can count it. `None` when the anchor read a
    /// suspend-counting clock that can no longer be read: absent evidence of elapsed time never shortens a count.
    pub fn counted(&self, monotonic: &dyn Monotonic) -> Option<Duration> {
        let ticks = monotonic.now().saturating_duration_since(self.tick);
        match self.through_suspend {
            Some(then) => Some(ticks.max(monotonic.through_suspend()?.checked_sub(then)?)),
            None => Some(ticks),
        }
    }
}

/// Passive port issuing [`Tick`] and waiting on the same monotonic timeline.
pub trait Monotonic: Send + Sync {
    fn now(&self) -> Tick;
    fn sleep_until(&self, deadline: Tick) -> Pause<'_>;
    fn yield_now(&self) -> Pause<'_>;
    fn cooperate(&self) -> Pause<'_>;

    fn sleep(&self, duration: Duration) -> Pause<'_> {
        let deadline = self.now().saturating_add(duration);
        self.sleep_until(deadline)
    }

    /// Time since an arbitrary fixed origin on a clock that keeps counting while the host is suspended, at the rate of
    /// [`Self::now`]: what a holder measures a safety interval on, so that a suspend never lengthens what it holds.
    /// Readings of one port are comparable with each other only. `None` when the port has no such clock, and a holder
    /// then holds nothing: absent evidence of elapsed time never extends an interval.
    fn through_suspend(&self) -> Option<Duration> {
        None
    }
}

impl<M: Monotonic + ?Sized> Monotonic for &M {
    fn now(&self) -> Tick {
        (**self).now()
    }

    fn through_suspend(&self) -> Option<Duration> {
        (**self).through_suspend()
    }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        (**self).sleep_until(deadline)
    }

    fn yield_now(&self) -> Pause<'_> {
        (**self).yield_now()
    }

    fn cooperate(&self) -> Pause<'_> {
        (**self).cooperate()
    }
}

impl<M: Monotonic + ?Sized> Monotonic for Arc<M> {
    fn now(&self) -> Tick {
        (**self).now()
    }

    fn through_suspend(&self) -> Option<Duration> {
        (**self).through_suspend()
    }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        (**self).sleep_until(deadline)
    }

    fn yield_now(&self) -> Pause<'_> {
        (**self).yield_now()
    }

    fn cooperate(&self) -> Pause<'_> {
        (**self).cooperate()
    }
}
