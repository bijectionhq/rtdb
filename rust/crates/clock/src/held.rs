//! Lease time measured across host suspension.
use std::time::Duration;

use bijection_effects::{Monotonic, Tick};

#[path = "held_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_step;

/// Both clocks of one port, read when something bounded in time was asked for or taken. The tick stops while the host is
/// suspended, so a lease, a freshness window or a cutoff that ends an authority is measured from here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldSince {
    tick: Tick,
    counted: Option<Duration>,
}

impl HeldSince {
    pub fn now(clock: &(impl Monotonic + ?Sized)) -> Self {
        // The count is read second here and first below, so without a suspend it never passes the ticks.
        let tick = clock.now();
        Self { tick, counted: clock.through_suspend() }
    }

    pub fn tick(&self) -> Tick { self.tick }

    /// The port's suspend count beside that tick, `None` on a port that keeps none.
    pub fn counted(&self) -> Option<Duration> { self.counted }

    /// How long ago this was on `clock`, the port it was read from: the longest there is once a suspend count that was
    /// there is lost or runs back ([`held_for`]).
    pub fn elapsed(&self, clock: &(impl Monotonic + ?Sized)) -> Duration {
        let counted = clock.through_suspend();
        held_for(clock.now().saturating_duration_since(self.tick), self.counted, counted)
    }

    /// The tick `window` from here ends at, less what the host was suspended for since. `None` once it has passed. A
    /// suspend after this call is not in the tick, so every use asks again.
    pub fn until(&self, window: Duration, clock: &(impl Monotonic + ?Sized)) -> Option<Tick> {
        let counted = clock.through_suspend();
        let now = clock.now();
        let ticks = now.saturating_duration_since(self.tick);
        let held = held_for(ticks, self.counted, counted);
        let (secs, nanos) = held_step::awake_window(window.as_nanos(), held.as_nanos(), ticks.as_nanos());
        let until = self.tick.saturating_add(Duration::new(secs, nanos));
        (now < until).then_some(until)
    }
}

/// How long a holder has held something since it read its two clocks: the larger of the scheduling `ticks` since then,
/// which stop during a host suspend, and the time between the suspend counts `counted_from` and `counted`.
/// A missing or reversed count bounds nothing, so
/// the holder has held it for the longest time there is.
pub fn held_for(ticks: Duration, counted_from: Option<Duration>, counted: Option<Duration>) -> Duration {
    let parts = |span: Duration| (span.as_secs(), span.subsec_nanos());
    let elapsed = held_step::elapsed_nanos(parts(ticks), counted_from.map(parts), counted.map(parts));
    let (secs, nanos) = held_step::elapsed_parts(elapsed);
    Duration::new(secs, nanos)
}
