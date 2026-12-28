//! Tests what a dropped future leaves behind.
//!
//! A caller can go away at any await: its connection ends, a timeout wins, or a `select!` takes another arm. No prover here
//! says anything about that. [`at_every_await`] runs a piece of work once for each await at which it waits, drops it there,
//! and lets the test look at what is left. Each run gets a world of its own, so one drop does not hide the next.
//!
//! It drops the work only where the work waits. A lock that is free and a channel that has a value give no such place, so a
//! world must make the work wait where it matters, with a gate or with a store that answers later. The number that comes back
//! says how many places there were, and a test asserts it.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "cancel_step.rs"]
mod cancel_step;

pub use cancel_step::Cut;

use std::future::Future;
use std::pin::pin;
use std::task::Poll;

/// More waits than any work under test has. One that goes on for longer waits for something that never comes.
const MOST: usize = 10_000;

/// Runs `work` and drops it where it waits for the `waits`-th time. With zero it is dropped before its first poll.
pub async fn drop_at<T>(waits: usize, work: impl Future<Output = T>) -> Cut<T> {
    let mut work = pin!(work);
    let mut left = waits;
    std::future::poll_fn(|cx| {
        if cancel_step::drop_now(left) { return Poll::Ready(Cut::Dropped); }
        if let Poll::Ready(answer) = work.as_mut().poll(cx) { return Poll::Ready(Cut::Ended(answer)); }
        let (next, drop) = cancel_step::pending(left);
        left = next;
        if drop { Poll::Ready(Cut::Dropped) } else { Poll::Pending }
    }).await
}

/// Drops `work` before its first poll, at its first await, at its second, and so on until a run ends by itself. `check`
/// judges each world after its run. Answers how many awaits there were at which the work was dropped.
pub async fn at_every_await<W, T>(
    mut world: impl AsyncFnMut() -> W, mut work: impl AsyncFnMut(&W) -> T, mut check: impl AsyncFnMut(W, Cut<T>),
) -> usize {
    let mut waits = cancel_step::first_cut();
    loop {
        let made = world().await;
        let cut = drop_at(waits, work(&made)).await;
        let completed = cut.completed(waits);
        check(made, cut).await;
        if let Some(count) = completed { return count; }
        waits = cancel_step::next_cut(waits);
        assert!(cancel_step::below_limit(waits, MOST), "the work still waits after {MOST} waits");
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    #[tokio::test]
    async fn immediately_ready_work_returns_its_answer_after_the_unpolled_cut() {
        let mut answers = Vec::new();
        let waits = at_every_await(
            async || (),
            async |_| String::from("ready"),
            async |_, cut| answers.push(cut.ended()),
        ).await;
        assert_eq!(waits, 0);
        assert_eq!(answers, [None, Some(String::from("ready"))]);
    }

    /// Takes a claim, waits twice, and gives it back in code after the last await.
    async fn gives_back_late(claims: &Cell<u32>) {
        claims.set(claims.get() + 1);
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        claims.set(claims.get() - 1);
    }

    #[tokio::test]
    async fn every_await_is_reached_and_a_claim_that_stays_is_seen() {
        let mut left = Vec::new();
        let awaits = at_every_await(
            async || Cell::new(0),
            async |claims| gives_back_late(claims).await,
            async |claims, cut| left.push((claims.get(), cut.ended().is_some())),
        ).await;
        assert_eq!(awaits, 2);
        assert_eq!(left, [(0, false), (1, false), (1, false), (0, true)]);
    }

    #[tokio::test]
    async fn the_work_is_gone_when_the_world_is_judged() {
        struct Held<'a>(&'a Cell<u32>);
        impl Drop for Held<'_> {
            fn drop(&mut self) { self.0.set(self.0.get() - 1); }
        }
        let awaits = at_every_await(
            async || Cell::new(0),
            async |claims| {
                claims.set(claims.get() + 1);
                let _held = Held(claims);
                tokio::task::yield_now().await;
            },
            async |claims, _| assert_eq!(claims.get(), 0),
        ).await;
        assert_eq!(awaits, 1);
    }
}
