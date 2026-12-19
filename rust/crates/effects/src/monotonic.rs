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

/// The longest span a host monotonic clock may count out so that it ends within `true_span` of true time, at the
/// slowest rate Premise ledger X-5 admits: two thirds of true time. A window derived from a remaining span of another
/// clock (a relayed wall deadline) is timed by this, since a write in progress ends only on the monotonic instant.
pub fn within_true_span(true_span: Duration) -> Duration {
    true_span / 3 * 2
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
