//! What the runner of a long act asks of it and sees of it.
//!
//! The runner asks the act to stop, and the act stops where that is safe, at one of its own steps ([`stops`]). The act says
//! when it waits for the turn of a database ([`waits_for_turn`]), so that the runner can limit that wait and nothing else.
//!
//! Both go through the task and not through the signatures between them. A task that the act spawns is not watched. An act that
//! goes on in a task of its own can take the request with it ([`ActWatch::part`]); its waits are its own.

use std::{
    future::{Future, poll_fn},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    task::Poll,
    time::Duration,
};

use bijection_effects::Monotonic;

#[path = "act_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod act_step;

#[derive(Default)]
struct Asks {
    asked: AtomicBool,
    short: AtomicBool,
}

#[derive(Default)]
struct Watched {
    asks: Arc<Asks>,
    waiting: AtomicU32,
    had_turn: AtomicBool,
}

tokio::task_local! {
    static WATCHED: Arc<Watched>;
}

/// One act, as its runner sees it.
#[derive(Clone, Default)]
pub struct ActWatch(Arc<Watched>);

/// Which waits for a turn [`ActWatch::kept_from_turn`] limits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turns {
    Each,
    /// Only a wait before the act has had any turn. For an act that has to run to its end once it had one.
    First,
}

impl ActWatch {
    /// A watch for a part of the act that runs here, to be spawned: what is asked of the act is asked of the part, and a part
    /// that stops short stops the act short. Without a watched act here it is a watch of its own.
    pub fn part() -> Self {
        Self(Arc::new(Watched { asks: WATCHED.try_with(|act| Arc::clone(&act.asks)).unwrap_or_default(), ..Watched::default() }))
    }

    /// Runs `act` under this watch.
    pub async fn over<T>(&self, act: impl Future<Output = T>) -> T { WATCHED.scope(Arc::clone(&self.0), act).await }

    /// Asks the act to stop at its next step. The caller polls the act again afterwards, in the same task.
    pub fn ask(&self) { self.0.asks.asked.store(true, Ordering::Relaxed); }

    /// Whether the act stopped at a step before its end, as it was asked. Its answer then speaks of what it did only.
    pub fn stopped_short(&self) -> bool { self.0.asks.short.load(Ordering::Relaxed) }

    /// Ends once the act has waited for `within` without a break for the turn of a database.
    ///
    /// It has to be polled after the act and by the same task, because the act alone changes what is read here.
    pub async fn kept_from_turn(&self, clock: &dyn Monotonic, within: Duration, turns: Turns) {
        let mut limit = None;
        poll_fn(|cx| {
            let acquired = self.0.had_turn.load(Ordering::Relaxed);
            let waiting = self.0.waiting.load(Ordering::Relaxed);
            if !crate::effects_step::timed_wait(turns == Turns::First, acquired, waiting) {
                limit = None;
                return Poll::Pending;
            }
            limit.get_or_insert_with(|| clock.sleep(within)).as_mut().poll(cx)
        }).await
    }
}

/// Whether this act was asked to stop. An act that gets `true` stops here and leaves the rest owed.
pub fn stops() -> bool {
    let asked = WATCHED.try_with(|act| {
        let asked = act.asks.asked.load(Ordering::Relaxed);
        if act_step::marks_short(asked, act.asks.short.load(Ordering::Relaxed)) { act.asks.short.store(true, Ordering::Relaxed); }
        asked
    });
    act_step::stops_here(asked.ok())
}

/// Whether this act has stopped short already ([`stops`]).
pub fn stopped_short() -> bool { WATCHED.try_with(|act| act.asks.short.load(Ordering::Relaxed)).unwrap_or(false) }

/// This act waits for the turn of a database until the answer is dropped or [`TurnWait::taken`].
pub fn waits_for_turn() -> TurnWait {
    let act = WATCHED.try_with(Arc::clone).ok();
    if let Some(act) = &act { act.waiting.fetch_add(1, Ordering::Relaxed); }
    TurnWait(act)
}

#[must_use = "the wait ends when this is dropped"]
pub struct TurnWait(Option<Arc<Watched>>);

impl TurnWait {
    pub fn taken(self) {
        if let Some(act) = &self.0 { act.had_turn.store(true, Ordering::Relaxed); }
    }
}

impl Drop for TurnWait {
    fn drop(&mut self) {
        if let Some(act) = &self.0 { act.waiting.fetch_sub(1, Ordering::Relaxed); }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::FutureExt;

    use super::*;

    #[test]
    fn only_a_first_turn_exempts_later_waits_under_the_first_policy() {
        use crate::effects_step::timed_wait;
        for waiting in [0, 1, 2, u32::MAX] {
            assert_eq!(timed_wait(true, false, waiting), waiting != 0);
            assert!(!timed_wait(true, true, waiting));
            for acquired in [false, true] {
                assert_eq!(timed_wait(false, acquired, waiting), waiting != 0);
            }
        }
    }

    #[tokio::test]
    async fn an_act_stops_only_when_asked_and_only_where_it_looks() {
        assert!(!stops(), "nobody watches this one");
        let watch = ActWatch::default();
        let act = watch.over(async {
            assert!(!stops());
            tokio::task::yield_now().await;
            assert!(!stopped_short(), "asked, but it has not looked yet");
            stops()
        });
        tokio::pin!(act);
        assert!(act.as_mut().now_or_never().is_none());
        watch.ask();
        assert!(!watch.stopped_short());
        assert!(act.await);
        assert!(watch.stopped_short());
    }

    #[tokio::test]
    async fn a_spawned_part_is_asked_with_its_act_and_waits_for_itself() {
        let watch = ActWatch::default();
        watch.ask();
        watch.over(async {
            let part = ActWatch::part();
            let stopped = tokio::spawn(async move {
                part.over(async {
                    let _wait = waits_for_turn();
                    stops()
                }).await
            }).await.unwrap();
            assert!(stopped && stopped_short());
        }).await;
        assert!(watch.stopped_short());
        assert!(!watch.0.had_turn.load(Ordering::Relaxed));
        assert!(!ActWatch::part().over(async { stops() }).await);
    }

    #[tokio::test(start_paused = true)]
    async fn only_an_unbroken_wait_for_a_turn_runs_out() {
        let clock = crate::system::monotonic();
        let within = Duration::from_secs(30);
        for (turns, runs_out) in [(Turns::Each, true), (Turns::First, false)] {
            let watch = ActWatch::default();
            let act = watch.over(async {
                // Long, and no wait for a turn.
                clock.sleep(within * 3).await;
                let wait = waits_for_turn();
                clock.sleep(within / 2).await;
                wait.taken();
                clock.sleep(within).await;
                let _wait = waits_for_turn();
                clock.sleep(within * 2).await;
            });
            let kept = tokio::select! {
                biased;
                () = act => false,
                () = watch.kept_from_turn(clock.as_ref(), within, turns) => true,
            };
            assert_eq!(kept, runs_out, "{turns:?}");
        }
        assert!(waits_for_turn().0.is_none());
        assert!(ActWatch::default().kept_from_turn(clock.as_ref(), within, Turns::Each).now_or_never().is_none());
    }
}
