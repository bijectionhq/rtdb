//! A clock that stands still until somebody moves it.
use std::{collections::BTreeMap, future::Future, pin::Pin, sync::{Arc, atomic::{AtomicI64, Ordering}}, task::{Context, Poll, Waker}, time::Duration};

use bijection_effects::{Monotonic, Pause, Spawned, Task, Tick, WallClock, WallTime};
use parking_lot::Mutex;

mod step;
use step::Wait;

/// Virtual time since the simulation began, and who waits for it.
pub(crate) struct SimClock {
    origin: Tick,
    line: Mutex<Line>,
}

#[derive(Default)]
struct Line {
    now: Duration,
    seats: u64,
    /// By deadline, and then in the order in which they began to wait.
    sleepers: BTreeMap<(Duration, u64), Waker>,
}

impl SimClock {
    pub(crate) fn new() -> Self {
        // A tick has no other form than one of the host's. Only the distance from this one is ever used.
        Self { origin: rtdb_effects::system::monotonic().now(), line: Mutex::default() }
    }

    pub(crate) fn elapsed(&self) -> Duration { self.line.lock().now }

    pub(crate) fn advance(&self, by: Duration) {
        let to = self.elapsed().saturating_add(by);
        self.advance_to(to);
    }

    /// Ends the earliest wait, if there is one. The log calls it when all its tasks wait, so it never waits in real time.
    pub(crate) fn step(&self) {
        let earliest = self.line.lock().sleepers.first_key_value().map(|((deadline, _), _)| *deadline);
        if let Some(deadline) = earliest { self.advance_to(deadline); }
    }

    fn advance_to(&self, to: Duration) {
        let due = {
            let mut line = self.line.lock();
            let boundary = step::wake_boundary(line.now, to);
            line.now = boundary.0;
            let later = line.sleepers.split_off(&boundary);
            std::mem::replace(&mut line.sleepers, later)
        };
        // A waker can poll its task at once, which asks for the time.
        for waker in due.into_values() { waker.wake(); }
    }
}

struct Sleep<'a> {
    clock: &'a SimClock,
    deadline: Duration,
    seat: Option<u64>,
}

impl Future for Sleep<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        let mut line = self.clock.line.lock();
        let seat = match step::registration(line.now.as_nanos(), self.deadline.as_nanos(), self.seat, &mut line.seats) {
            Wait::Ready => return Poll::Ready(()),
            Wait::Pending(seat) => seat,
            #[expect(clippy::panic, reason = "Sleep has no error channel and must stop before a sleeper takes the wake sentinel.")]
            Wait::Exhausted => panic!("simulated clock exhausted its sleeper seats"),
        };
        line.sleepers.insert((self.deadline, seat), context.waker().clone());
        drop(line);
        self.seat = Some(seat);
        Poll::Pending
    }
}

impl Drop for Sleep<'_> {
    fn drop(&mut self) {
        if let Some(seat) = self.seat { self.clock.line.lock().sleepers.remove(&(self.deadline, seat)); }
    }
}

impl Monotonic for SimClock {
    fn now(&self) -> Tick { self.origin.saturating_add(self.elapsed()) }

    fn sleep_until(&self, deadline: Tick) -> Pause<'_> {
        Box::pin(Sleep { clock: self, deadline: deadline.saturating_duration_since(self.origin), seat: None })
    }

    fn yield_now(&self) -> Pause<'_> { Box::pin(tokio::task::yield_now()) }

    fn cooperate(&self) -> Pause<'_> { Box::pin(tokio::task::consume_budget()) }

    fn through_suspend(&self) -> Option<Duration> { Some(self.elapsed()) }

    /// The log's own runtime has one thread, so its tasks take turns in one order.
    fn spawn(&self, task: Task) -> Result<Spawned, Task> {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return Err(task) };
        let running = runtime.spawn(task);
        Ok(Spawned::aborting(move || running.abort()))
    }
}

/// The host's wall clock, which goes with the virtual time and can be wrong by an amount.
pub(crate) struct SimWall {
    clock: Arc<SimClock>,
    epoch: i64,
    skew: AtomicI64,
}

impl SimWall {
    pub(crate) fn new(clock: Arc<SimClock>, epoch: i64) -> Self { Self { clock, epoch, skew: AtomicI64::new(0) } }

    pub(crate) fn skew(&self, micros: i64) { self.skew.store(micros, Ordering::SeqCst); }
}

impl WallClock for SimWall {
    fn now(&self) -> WallTime {
        let elapsed = self.clock.elapsed().as_micros();
        WallTime::from_micros(step::wall_micros(self.epoch, elapsed, self.skew.load(Ordering::SeqCst)))
    }
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, sync::atomic::AtomicUsize, task::Wake};

    use super::*;

    #[derive(Default)]
    struct Woken(AtomicUsize);

    impl Wake for Woken {
        fn wake(self: Arc<Self>) { self.0.fetch_add(1, Ordering::SeqCst); }
    }

    #[test]
    fn a_task_refused_outside_the_runtime_can_be_spawned_and_cancelled_inside_it() {
        let clock = SimClock::new();
        let (done, answer) = tokio::sync::oneshot::channel();
        let task = clock.spawn(Box::pin(async move { let _ = done.send(()); })).unwrap_err();
        tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
            let running = clock.spawn(task).ok().unwrap();
            drop(running);
            assert!(answer.await.is_err());
        });
    }

    #[test]
    #[should_panic(expected = "simulated clock exhausted its sleeper seats")]
    fn the_clock_stops_before_a_wait_can_take_the_split_sentinel() {
        let clock = SimClock::new();
        clock.line.lock().seats = u64::MAX - 1;
        let mut context = Context::from_waker(Waker::noop());
        let mut last = clock.sleep(Duration::from_secs(1));
        assert!(last.as_mut().poll(&mut context).is_pending());
        assert!(last.as_mut().poll(&mut context).is_pending());
        let mut another = clock.sleep(Duration::from_secs(1));
        let _ = another.as_mut().poll(&mut context);
    }

    #[test]
    fn a_step_ends_the_earliest_wait_alone_and_a_dropped_wait_holds_no_seat() {
        let clock = SimClock::new();
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(woken.clone());
        let mut context = Context::from_waker(&waker);
        let start = clock.now();
        let mut first = pin!(clock.sleep(Duration::from_secs(2)));
        let mut second = clock.sleep(Duration::from_secs(5));
        assert!(first.as_mut().poll(&mut context).is_pending() && second.as_mut().poll(&mut context).is_pending());
        clock.step();
        assert_eq!((clock.elapsed(), woken.0.load(Ordering::SeqCst)), (Duration::from_secs(2), 1));
        assert!(first.as_mut().poll(&mut context).is_ready() && second.as_mut().poll(&mut context).is_pending());
        drop(second);
        clock.step();
        assert_eq!(clock.now(), start + Duration::from_secs(2));
    }

    #[test]
    fn a_deadline_wakes_each_live_wait_once_with_its_latest_waker() {
        let clock = SimClock::new();
        let [old, new, peer] = [(); 3].map(|_| Arc::new(Woken::default()));
        let poll = |wait: &mut Pause<'_>, counter: &Arc<Woken>| {
            wait.as_mut().poll(&mut Context::from_waker(&Waker::from(counter.clone())))
        };
        let delay = Duration::from_secs(2);
        let deadline = clock.now() + delay;
        let mut first = clock.sleep_until(deadline);
        let mut second = clock.sleep_until(deadline);
        let mut cancelled = clock.sleep_until(deadline);
        assert!(poll(&mut first, &old).is_pending());
        assert!(poll(&mut second, &peer).is_pending());
        assert!(poll(&mut cancelled, &old).is_pending());
        assert!(poll(&mut first, &new).is_pending());
        drop(cancelled);

        clock.step();
        assert_eq!(clock.elapsed(), delay);
        let wakes = || [&old, &new, &peer].map(|counter| counter.0.load(Ordering::SeqCst));
        assert_eq!(wakes(), [0, 1, 1]);
        assert!(poll(&mut first, &new).is_ready());
        assert!(poll(&mut second, &peer).is_ready());
        clock.step();
        assert_eq!(wakes(), [0, 1, 1]);
    }

    #[test]
    fn the_wall_clock_goes_with_the_virtual_time_and_its_skew() {
        let clock = Arc::new(SimClock::new());
        let wall = SimWall::new(clock.clone(), 100);
        clock.advance(Duration::from_micros(7));
        assert_eq!(wall.now(), WallTime::from_micros(107));
        wall.skew(-50);
        assert_eq!(wall.now(), WallTime::from_micros(57));
    }
}
