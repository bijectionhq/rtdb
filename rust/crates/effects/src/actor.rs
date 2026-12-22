//! The one loop of an Active Object whose decisions are a pure core.
//!
//! [`contract::ActorCore`] decides: one message in, the next state and the effects to start out. [`drive`] carries out:
//! it owns the state, the choice between what arrives and what ends, and every effect that runs. An actor is then a core
//! and two arguments, a stream of what reaches it and a function from an effect to its future.

pub mod contract;
#[cfg(any(test, feature = "deterministic"))]
pub mod tla;

use std::{future::Future, pin::pin};

use contract::ActorCore;
use futures_util::{Stream, StreamExt, stream::FuturesUnordered};

/// Runs `core` until `arrivals` has ended and no effect runs, and answers its last state.
///
/// Every effect runs beside the others and gives back exactly one message, so a slow effect delays neither an arrival nor
/// another effect. No effect outlives the call: dropping it, which is how an owner cancels an actor, drops them all.
/// `arrivals` is polled again after each turn, and its `next` keeps its place across turns that an effect took.
pub async fn drive<C, M, E, F>(core: C, arrivals: impl Stream<Item = M>, start: impl Fn(E) -> F) -> C
where
    C: ActorCore<M, E>,
    F: Future<Output = M>,
{
    let mut core = core;
    let mut arrivals = pin!(arrivals.fuse());
    let mut running = FuturesUnordered::new();
    loop {
        let message = tokio::select! {
            Some(message) = arrivals.next() => message,
            Some(message) = running.next() => message,
            else => return core,
        };
        let (next, started) = core.step(message);
        core = next;
        for effect in started {
            running.push(start(effect));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::stream;

    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    enum News {
        Asked(u64),
        Waited(u64),
    }

    /// Waits as many seconds as it is asked, and keeps the order of what it was told.
    #[derive(Default)]
    struct Waits(Vec<News>);

    impl ActorCore<News, u64> for Waits {
        fn step(mut self, message: News) -> (Self, Vec<u64>) {
            let started = match message {
                News::Asked(seconds) => vec![seconds],
                News::Waited(_) => Vec::new(),
            };
            self.0.push(message);
            (self, started)
        }
    }

    async fn wait(seconds: u64) -> News {
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        News::Waited(seconds)
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_effect_delays_neither_an_arrival_nor_another_effect() {
        let arrivals = stream::iter([9, 1]).then(|seconds| async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            News::Asked(seconds)
        });
        let Waits(told) = drive(Waits::default(), arrivals, wait).await;
        assert_eq!(told, [News::Asked(9), News::Asked(1), News::Waited(1), News::Waited(9)]);
    }

    #[tokio::test(start_paused = true)]
    async fn effects_that_run_when_the_arrivals_end_are_still_told() {
        let Waits(told) = drive(Waits::default(), stream::iter([News::Asked(5)]), wait).await;
        assert_eq!(told, [News::Asked(5), News::Waited(5)]);
    }

    #[tokio::test]
    async fn an_actor_that_nothing_reaches_ends() {
        let Waits(told) = drive(Waits::default(), stream::empty(), wait).await;
        assert!(told.is_empty());
    }
}
