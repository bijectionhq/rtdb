//! One controllable effect queue for a scheduled workload's I/O, so a seed replays the same interleaving.
use std::{future::Future, io, sync::Arc};

use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::Instant,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Owner {
    Host,
    Rtdb,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Effect {
    pub owner: Owner,
    pub endpoint: String,
    pub operation: String,
}

impl Effect {
    pub fn new(owner: Owner, endpoint: impl Into<String>, operation: impl Into<String>) -> Self {
        Self {
            owner,
            endpoint: endpoint.into(),
            operation: operation.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    Complete,
    Lose,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Decision {
    pub tick: u64,
    pub ready: Vec<Effect>,
    pub chosen: usize,
    pub outcome: Outcome,
}

struct Waiting {
    effect: Effect,
    release: oneshot::Sender<Outcome>,
}

#[derive(Clone)]
pub struct Io(mpsc::UnboundedSender<Waiting>);

impl Io {
    /// A cancelled operation leaves the queue without a completion.
    pub async fn wait(&self, effect: Effect) -> io::Result<Outcome> {
        let (release, outcome) = oneshot::channel();
        self.0
            .send(Waiting { effect, release })
            .map_err(|_| stopped())?;
        outcome.await.map_err(|_| stopped())
    }

    pub async fn complete(&self, effect: Effect) -> io::Result<()> {
        match self.wait(effect).await? {
            Outcome::Complete => Ok(()),
            Outcome::Lose => Err(io::Error::other(Lost)),
        }
    }
}

pub struct Scheduler {
    inbox: mpsc::UnboundedReceiver<Waiting>,
    waiting: Vec<Waiting>,
    random: u64,
    origin: Instant,
    trace: Vec<Decision>,
    quiescence: Quiescence,
}

/// Signals when the runtime has polled all runnable tasks. The scheduler uses
/// this boundary to collect ready effects without advancing virtual time.
#[derive(Clone, Default)]
pub struct Quiescence(Arc<Notify>);

impl Quiescence {
    /// Builds the sole paused deterministic runtime wired to signal this quiescence barrier on park.
    pub fn runtime(&self, seed: u64) -> io::Result<rtdb_effects::deterministic::DeterministicEffects> {
        let parked = self.0.clone();
        rtdb_effects::deterministic::DeterministicEffects::with_on_park(
            rtdb_effects::deterministic::Seed(seed),
            rtdb_effects::deterministic::DEFAULT_EPOCH,
            rtdb_effects::deterministic::FaultPlan::empty(),
            move || parked.notify_waiters(),
        )
        .map_err(io::Error::other)
    }
}

impl Scheduler {
    /// Construct inside the single-thread, paused runtime that owns the workload.
    pub fn new(seed: u64, quiescence: Quiescence) -> (Self, Io) {
        let (send, inbox) = mpsc::unbounded_channel();
        (
            Self {
                inbox,
                waiting: Vec::new(),
                random: seed,
                origin: Instant::now(),
                trace: Vec::new(),
                quiescence,
            },
            Io(send),
        )
    }

    /// Run under the chosen seed. On replay, verify the entire ready set and
    /// virtual tick before releasing each recorded effect.
    pub async fn drive<T>(
        &mut self,
        work: impl Future<Output = T>,
        replay: Option<&[Decision]>,
        mut inject: impl FnMut(&Effect) -> Outcome,
    ) -> io::Result<T> {
        self.drive_with(
            work,
            replay,
            |ready, chosen| (chosen, inject(&ready[chosen])),
            |_, _| (),
        )
        .await
    }

    /// Explore a legal choice from the ready set. The observer sees the actual
    /// decision in both recording and replay, including injected losses.
    pub async fn drive_with<T>(
        &mut self,
        work: impl Future<Output = T>,
        replay: Option<&[Decision]>,
        mut choose: impl FnMut(&[Effect], usize) -> (usize, Outcome),
        mut observed: impl FnMut(&Effect, Outcome),
    ) -> io::Result<T> {
        let mut work = std::pin::pin!(work);
        loop {
            if self.waiting.is_empty() {
                tokio::select! {
                    biased;
                    result = &mut work => return self.finish(result, replay),
                    waiting = self.inbox.recv() => self.waiting.push(waiting.ok_or_else(stopped)?),
                }
            }
            // Let the runtime finish polling work made runnable by the last completion.
            tokio::select! {
                biased;
                result = &mut work => return self.finish(result, replay),
                () = self.quiescence.0.notified() => {},
            }
            while let Ok(waiting) = self.inbox.try_recv() {
                self.waiting.push(waiting);
            }
            self.waiting.retain(|waiting| !waiting.release.is_closed());
            if self.waiting.is_empty() {
                continue;
            }
            self.waiting
                .sort_by(|left, right| left.effect.cmp(&right.effect));
            let ready: Vec<_> = self
                .waiting
                .iter()
                .map(|waiting| waiting.effect.clone())
                .collect();
            let tick =
                u64::try_from(self.origin.elapsed().as_millis()).map_err(io::Error::other)?;
            let (chosen, outcome) = match replay {
                Some(replay) => {
                    let expected = replay.get(self.trace.len()).ok_or_else(|| {
                        divergence(
                            self.trace.len(),
                            format_args!("recording ended before tick {tick} with {ready:?} ready"),
                        )
                    })?;
                    if expected.tick != tick {
                        return Err(divergence(
                            self.trace.len(),
                            format_args!("expected tick {}, reached tick {tick}", expected.tick),
                        ));
                    }
                    if expected.ready != ready {
                        return Err(divergence(
                            self.trace.len(),
                            format_args!("expected {:?} ready, got {ready:?}", expected.ready),
                        ));
                    }
                    if expected.chosen >= ready.len() {
                        return Err(divergence(
                            self.trace.len(),
                            format_args!(
                                "recorded choice {} is outside the ready set of {} effects",
                                expected.chosen,
                                ready.len()
                            ),
                        ));
                    }
                    (expected.chosen, expected.outcome)
                }
                None => {
                    let default = (draw(&mut self.random) % ready.len() as u64) as usize;
                    let (chosen, outcome) = choose(&ready, default);
                    if chosen >= ready.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "schedule choice outside ready set",
                        ));
                    }
                    (chosen, outcome)
                }
            };
            let waiting = self.waiting.remove(chosen);
            observed(&waiting.effect, outcome);
            self.trace.push(Decision {
                tick,
                ready,
                chosen,
                outcome,
            });
            let _ = waiting.release.send(outcome);
        }
    }

    pub fn trace(&self) -> &[Decision] {
        &self.trace
    }

    fn finish<T>(&self, result: T, replay: Option<&[Decision]>) -> io::Result<T> {
        if let Some(expected) = replay.filter(|expected| self.trace.len() != expected.len()) {
            return Err(divergence(
                self.trace.len(),
                format_args!(
                    "work ended before the {} recorded effects were exhausted",
                    expected.len()
                ),
            ));
        }
        Ok(result)
    }
}

fn draw(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut bits = *state;
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    bits ^ (bits >> 31)
}

#[derive(Debug)]
struct Lost;

impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("scheduled I/O loss")
    }
}

impl std::error::Error for Lost {}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "effect scheduler stopped")
}

fn divergence(step: usize, reason: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("effect replay diverged at {step}: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn concurrent(io: Io) -> [Outcome; 3] {
        let request = |owner, endpoint| io.wait(Effect::new(owner, endpoint, "write"));
        let (host, rtdb, other) = tokio::join!(
            request(Owner::Host, "fixture"),
            request(Owner::Rtdb, "fixture"),
            request(Owner::Rtdb, "other")
        );
        [host.unwrap(), rtdb.unwrap(), other.unwrap()]
    }

    #[test]
    fn replays_all_owners_and_detects_a_missing_ready_effect() {
        let run = |replay: Option<&[Decision]>| {
            let quiescence = Quiescence::default();
            quiescence
                .runtime(9)
                .unwrap()
                .block_on(async {
                    let (mut scheduler, io) = Scheduler::new(9, quiescence);
                    let result = scheduler
                        .drive(concurrent(io), replay, |effect| {
                            if effect.owner == Owner::Rtdb && effect.endpoint == "fixture" {
                                Outcome::Lose
                            } else {
                                Outcome::Complete
                            }
                        })
                        .await;
                    (result, scheduler.trace().to_vec())
                })
        };
        let (outcome, trace) = run(None);
        assert_eq!(
            outcome.unwrap(),
            [Outcome::Complete, Outcome::Lose, Outcome::Complete]
        );
        assert_eq!(trace[0].ready.len(), 3);
        assert!(trace.iter().all(|decision| decision.tick == 0));
        let (outcome, replayed) = run(Some(&trace));
        assert_eq!(
            outcome.unwrap(),
            [Outcome::Complete, Outcome::Lose, Outcome::Complete]
        );
        assert_eq!(replayed, trace);
        let mut missing = trace.clone();
        missing[0].ready.pop();
        let mut wrong_tick = trace.clone();
        wrong_tick[0].tick += 1;
        let mut wrong_index = trace.clone();
        wrong_index[0].chosen = wrong_index[0].ready.len();
        let short = trace[..2].to_vec();
        let mut long = trace.clone();
        long.push(trace[2].clone());
        for (tape, message) in [
            (missing, "diverged at 0"),
            (wrong_tick, "expected tick"),
            (wrong_index, "outside the ready set"),
            (short, "recording ended"),
            (long, "work ended before"),
        ] {
            assert!(
                run(Some(&tape))
                    .0
                    .unwrap_err()
                    .to_string()
                    .contains(message)
            );
        }
    }
}
