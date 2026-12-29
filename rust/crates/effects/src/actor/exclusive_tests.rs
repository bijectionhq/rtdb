use std::time::Duration;

use futures_util::FutureExt;

use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Heard {
    Stop,
    Low,
    High,
    Done,
}

/// Rests first, then acts once, then has ended. It keeps the order of what it was told.
struct Script {
    told: Vec<Heard>,
    rests: usize,
    high_first: bool,
    interruptible: bool,
}

impl Script {
    fn new(rests: usize) -> Self {
        Self { told: Vec::new(), rests, high_first: true, interruptible: true }
    }

    fn rests(&self) -> bool {
        self.told.len() < self.rests
    }
}

impl exclusive::ExclusiveLaw for Script {}

impl ExclusiveCore for Script {
    type Source = Heard;
    type Message = Heard;
    type Act = ();

    fn step(mut self, message: Heard) -> Self {
        self.told.push(message);
        self
    }

    fn posture(&self) -> Posture<()> {
        match self.told.len().checked_sub(self.rests) {
            None => Posture::Resting,
            Some(0) => Posture::Acting(()),
            Some(_) => Posture::Ended,
        }
    }

    fn rank(&self, source: Heard) -> Option<u8> {
        match source {
            Heard::Stop => (!self.rests() && self.interruptible).then_some(0),
            Heard::High => self.rests().then_some(if self.high_first { 1 } else { 3 }),
            Heard::Low => self.rests().then_some(2),
            Heard::Done => None,
        }
    }
}

/// Every source is always ready, and an act takes `work`.
struct Bench {
    work: Duration,
    /// Set for as long as an act runs.
    busy: std::sync::Arc<std::sync::atomic::AtomicBool>,
    heard_while_busy: bool,
}

impl Bench {
    fn new(work: Duration) -> Self {
        Self { work, busy: Default::default(), heard_while_busy: false }
    }
}

impl Sources<Script, Heard> for Bench {
    fn sources(&mut self, _: &Script) -> Vec<(Heard, BoxFuture<'_, Heard>)> {
        let ready = |heard| (heard, future::ready(heard).boxed());
        // A source without a place is never polled.
        vec![ready(Heard::Low), ready(Heard::High), (Heard::Done, async { panic!("no one listens") }.boxed())]
    }
}

struct Busy(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Desk<Script, Heard> for Bench {
    fn hear(&mut self, news: Heard) -> Heard {
        self.heard_while_busy |= self.busy.load(std::sync::atomic::Ordering::SeqCst);
        news
    }

    async fn carry_out(&mut self, (): ()) -> Heard {
        self.busy.store(true, std::sync::atomic::Ordering::SeqCst);
        let _busy = Busy(std::sync::Arc::clone(&self.busy));
        tokio::time::sleep(self.work).await;
        Heard::Done
    }
}

/// Its act has its answer at the first poll.
struct ReadyAct;

impl Sources<Script, Heard> for ReadyAct {
    fn sources(&mut self, _: &Script) -> Vec<(Heard, BoxFuture<'_, Heard>)> {
        Vec::new()
    }
}

impl Desk<Script, Heard> for ReadyAct {
    fn hear(&mut self, news: Heard) -> Heard { news }
    async fn carry_out(&mut self, (): ()) -> Heard { Heard::Done }
}

/// `None` is ready from the start.
struct StopAt(Option<tokio::time::Instant>);

impl Sources<Script, Heard> for StopAt {
    fn sources(&mut self, _: &Script) -> Vec<(Heard, BoxFuture<'_, Heard>)> {
        let at = self.0;
        vec![(Heard::Stop, async move {
            if let Some(at) = at { tokio::time::sleep_until(at).await; }
            Heard::Stop
        }.boxed())]
    }
}

fn stop_after(seconds: u64) -> StopAt {
    StopAt(Some(tokio::time::Instant::now() + Duration::from_secs(seconds)))
}

#[tokio::test(start_paused = true)]
async fn the_state_orders_the_sources_that_are_ready() {
    let mut bench = Bench::new(Duration::ZERO);
    let high = drive_exclusive(Script::new(2), &mut bench, &mut ()).await;
    assert_eq!(high.told, [Heard::High, Heard::High, Heard::Done]);
    let low = drive_exclusive(Script { high_first: false, ..Script::new(2) }, &mut bench, &mut ()).await;
    assert_eq!(low.told, [Heard::Low, Heard::Low, Heard::Done]);
}

#[tokio::test(start_paused = true)]
async fn a_source_from_outside_drops_the_act_before_it_is_heard() {
    let began = tokio::time::Instant::now();
    let mut bench = Bench::new(Duration::from_secs(9));
    let script = drive_exclusive(Script::new(0), &mut bench, &mut stop_after(2)).await;
    assert_eq!(script.told, [Heard::Stop]);
    assert_eq!(began.elapsed(), Duration::from_secs(2));
    assert!(!bench.heard_while_busy);
}

#[tokio::test(start_paused = true)]
async fn an_act_that_the_state_guards_runs_to_its_answer() {
    let script = Script { interruptible: false, ..Script::new(0) };
    let script = drive_exclusive(script, &mut Bench::new(Duration::from_secs(9)), &mut stop_after(2)).await;
    assert_eq!(script.told, [Heard::Done]);
}

#[tokio::test(start_paused = true)]
async fn an_interrupt_goes_before_an_answer_that_is_ready_too() {
    let script = drive_exclusive(Script::new(0), &mut ReadyAct, &mut StopAt(None)).await;
    assert_eq!(script.told, [Heard::Stop]);
}
