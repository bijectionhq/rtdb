//! The paused clock of a Tokio test as the clock of the client.
use logkeeper_effects::{Monotonic, Pause, Tick};
use tokio::time::Instant;

pub(crate) struct TestClock;

impl Monotonic for TestClock {
    fn now(&self) -> Tick { Tick::from_std(Instant::now().into_std()) }
    fn sleep_until(&self, deadline: Tick) -> Pause<'_> { Box::pin(tokio::time::sleep_until(Instant::from_std(deadline.into_std()))) }
    fn yield_now(&self) -> Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> Pause<'_> { Box::pin(tokio::task::consume_budget()) }
}
