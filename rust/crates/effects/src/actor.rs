//! The one loop of an Active Object whose decisions are a pure core.
//!
//! [`contract::ActorCore`] decides: one message in, the next state and the effects to start out. [`drive`] carries out:
//! it owns the state, the choice between what arrives and what ends, and every effect that runs. An actor is then a core
//! and two arguments, a stream of what reaches it and a function from an effect to its future.
//!
//! Two loops exist, because two kinds of actor do. Under [`drive`] every effect runs beside the others. Under
//! [`drive_exclusive`] one act runs at a time on what the actor alone holds, sources go in the order the state gives them,
//! and a source may end an act early.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod contract;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod exclusive;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod passes;
#[cfg(any(test, feature = "deterministic"))]
pub mod tla;

use std::{future::Future, pin::pin, task::Poll};

use contract::ActorCore;
use exclusive::{ExclusiveCore, Posture};
use futures_util::{Stream, StreamExt, future::{self, BoxFuture}, stream::{self, FuturesUnordered}};
use passes::{PassNews, Passes, StartPass};
use tokio::sync::Notify;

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

/// Sources of news for an exclusive actor `C`, by name, each as a future of its next news.
pub trait Sources<C: ExclusiveCore, N> {
    /// `core` says what a source waits for where the state decides it, such as a time.
    ///
    /// The driver asks again at every turn and drops what was not ready, so a future MUST lose nothing when it is dropped.
    /// A source whose progress has to outlive a turn keeps it in `self` and lends it out.
    fn sources(&mut self, core: &C) -> Vec<(C::Source, BoxFuture<'_, N>)>;
}

/// An actor with no source outside its desk: nothing interrupts its acts.
impl<C: ExclusiveCore, N> Sources<C, N> for () {
    fn sources(&mut self, _: &C) -> Vec<(C::Source, BoxFuture<'_, N>)> {
        Vec::new()
    }
}

/// What an exclusive actor holds and works on. Its own sources are heard only while the actor rests.
pub trait Desk<C: ExclusiveCore, N>: Sources<C, N> {
    /// Files what the news carries, and answers what the core has to know of it.
    fn hear(&mut self, news: N) -> C::Message;

    /// Carries out `act` to its answer. A source from outside may drop the future at any `.await`.
    fn carry_out(&mut self, act: C::Act) -> impl Future<Output = C::Message> + Send;
}

/// Runs `core` until its state is [`Posture::Ended`], and answers that state.
///
/// Where several listened sources are ready, the one that `core` ranks first is heard and the others stay ready. During an
/// act only `outside` is heard. It goes before the act's own answer, and the act is dropped before `desk` hears the news.
pub async fn drive_exclusive<C, N, D, O>(core: C, desk: &mut D, outside: &mut O) -> C
where
    C: ExclusiveCore,
    D: Desk<C, N>,
    O: Sources<C, N>,
{
    let mut core = core;
    loop {
        let message = match core.posture() {
            Posture::Ended => return core,
            Posture::Resting => {
                let mut sources = outside.sources(&core);
                sources.extend(desk.sources(&core));
                let news = first_ready(ranked(&core, sources)).await;
                desk.hear(news)
            }
            Posture::Acting(act) => {
                let interrupts = first_ready(ranked(&core, outside.sources(&core)));
                let ended = tokio::select! {
                    biased;
                    news = interrupts => Err(news),
                    message = desk.carry_out(act) => Ok(message),
                };
                ended.unwrap_or_else(|news| desk.hear(news))
            }
        };
        core = core.step(message);
    }
}

/// The sources that `core` listens to, in its order.
fn ranked<'a, C: ExclusiveCore, N>(
    core: &C, sources: Vec<(C::Source, BoxFuture<'a, N>)>,
) -> Vec<BoxFuture<'a, N>> {
    let mut listened: Vec<_> =
        sources.into_iter().filter_map(|(name, source)| core.rank(name).map(|rank| (rank, source))).collect();
    listened.sort_by_key(|(rank, _)| *rank);
    listened.into_iter().map(|(_, source)| source).collect()
}

/// The news of the first of `sources` that is ready, asked in their order at every wake.
async fn first_ready<N>(mut sources: Vec<BoxFuture<'_, N>>) -> N {
    future::poll_fn(|cx| {
        sources.iter_mut().find_map(|source| match source.as_mut().poll(cx) {
            Poll::Ready(news) => Some(Poll::Ready(news)),
            Poll::Pending => None,
        }).unwrap_or(Poll::Pending)
    }).await
}

/// Runs `pass` each time `due` yields, one at a time, until `stopped`: a yield during a pass starts one more after it.
///
/// `stopped` goes first where both are ready. A pass that runs then goes on to its end, and no other starts. `due` MUST
/// yield again for what a pass left due, and MAY yield more than once for the same work.
///
/// After a yield, `due` is asked again only once the pass that takes it up has begun. Work that falls due during a pass
/// stays due until the next one, so a `due` that reads it, such as a deadline that passed, is ready at every ask. Asked
/// at every turn, it would keep a processor busy for as long as the pass waits, and simulated time would never go on.
pub async fn run_passes<F: Future<Output = ()>>(
    due: impl Stream<Item = ()>, stopped: impl Future<Output = ()>, pass: impl Fn() -> F,
) {
    let begun = &Notify::new();
    let due = pin!(due);
    let due = stream::unfold((due, false), |(mut due, owed)| async move {
        if owed { begun.notified().await; }
        due.next().await.map(|()| (PassNews::Due, (due, true)))
    });
    let news = due.take_until(stopped).chain(stream::once(future::ready(PassNews::Stop)));
    drive(Passes::Resting, news, |StartPass| {
        let ended = pass();
        async move {
            begun.notify_one();
            ended.await;
            PassNews::Ended
        }
    }).await;
}

#[cfg(test)]
mod exclusive_tests;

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

    impl contract::Law<News, u64> for Waits {}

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

    #[tokio::test(start_paused = true)]
    async fn a_stop_waits_for_the_running_pass_and_starts_no_other() {
        let began = tokio::time::Instant::now();
        let starts = std::cell::RefCell::new(Vec::new());
        // Due at 2, 4, 6 seconds and so on. A pass takes 5.
        let due = stream::repeat(()).then(|()| tokio::time::sleep(Duration::from_secs(2)));
        run_passes(due, tokio::time::sleep(Duration::from_secs(9)), || {
            starts.borrow_mut().push(began.elapsed().as_secs());
            tokio::time::sleep(Duration::from_secs(5))
        }).await;
        assert_eq!(*starts.borrow(), [2, 7]);
        assert_eq!(began.elapsed(), Duration::from_secs(12));
    }

    /// The writer tick of a cell node did this: a deadline that passed during a visit made the tick ask for the next pass
    /// without a pause, for as long as the visit waited for its keepers.
    #[tokio::test(start_paused = true)]
    async fn work_that_stays_due_is_asked_for_once_during_a_pass() {
        let began = tokio::time::Instant::now();
        let (starts, asked) = (std::cell::RefCell::new(Vec::new()), std::cell::Cell::new(0));
        let due = stream::repeat(()).inspect(|()| {
            asked.set(asked.get() + 1);
            assert!(asked.get() < 100, "the work is asked for without a pause");
        });
        run_passes(due, tokio::time::sleep(Duration::from_secs(12)), || {
            starts.borrow_mut().push(began.elapsed().as_secs());
            tokio::time::sleep(Duration::from_secs(5))
        }).await;
        assert_eq!(*starts.borrow(), [0, 5, 10]);
        assert_eq!(asked.get(), 4, "one ask for each pass, and one for the pass that the stop refused");
        assert_eq!(began.elapsed(), Duration::from_secs(15));
    }

    #[tokio::test]
    async fn a_stop_goes_before_work_that_is_due() {
        run_passes(stream::repeat(()), future::ready(()), || async { panic!("a pass started after the stop") }).await;
    }

    #[tokio::test]
    async fn an_actor_that_nothing_reaches_ends() {
        let Waits(told) = drive(Waits::default(), stream::empty(), wait).await;
        assert!(told.is_empty());
    }
}
