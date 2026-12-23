//! When the passes of this crate's loops are due. [`rtdb_effects::actor::run_passes`] runs them, one at a time.

use std::time::Duration;

use futures::{Stream, stream};
use tokio::time::MissedTickBehavior;

/// Due at once, and then every `period`. A tick that was read late moves the later ones.
pub(crate) fn every(period: Duration) -> impl Stream<Item = ()> {
    let mut ticks = tokio::time::interval(period);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    stream::unfold(ticks, |mut ticks| async move {
        ticks.tick().await;
        Some(((), ticks))
    })
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use rtdb_effects::actor::run_passes;
    use tokio::time::{Instant, sleep};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn passes_start_at_once_and_then_each_period_until_the_stop() {
        let began = Instant::now();
        let starts = RefCell::new(Vec::new());
        run_passes(every(Duration::from_secs(10)), sleep(Duration::from_secs(25)), || {
            starts.borrow_mut().push(began.elapsed().as_secs());
            sleep(Duration::from_secs(1))
        }).await;
        assert_eq!(starts.into_inner(), [0, 10, 20]);
    }
}
