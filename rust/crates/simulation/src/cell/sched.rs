use std::{future::Future, io};

use crate::scheduler::{Decision, Effect, Io, Outcome, Quiescence, Scheduler};

use super::plan::component_seed;

pub struct SeedRun<T> {
    pub result: io::Result<T>,
    pub decisions: Vec<Decision>,
}

pub fn run_seed<T, Work: Future<Output = T>>(
    seed: u64,
    tape: Option<&[Decision]>,
    make_work: impl FnOnce(Io) -> Work,
    choose: impl FnMut(&[Effect], usize) -> (usize, Outcome),
    observed: impl FnMut(&Effect, Outcome),
) -> io::Result<SeedRun<T>> {
    run_seed_with_effects(seed, tape, |io, _| make_work(io), choose, observed)
}

pub fn run_seed_with_effects<T, Work: Future<Output = T>>(
    seed: u64,
    tape: Option<&[Decision]>,
    make_work: impl FnOnce(Io, rtdb_effects::Effects) -> Work,
    choose: impl FnMut(&[Effect], usize) -> (usize, Outcome),
    observed: impl FnMut(&Effect, Outcome),
) -> io::Result<SeedRun<T>> {
    let quiescence = Quiescence::default();
    let runtime = quiescence.runtime(component_seed(seed, 0))?;
    let effects = runtime.effects();
    Ok(runtime.block_on(async move {
        let (mut scheduler, io) = Scheduler::new(seed, quiescence);
        let result = scheduler
            .drive_with(make_work(io, effects), tape, choose, observed)
            .await;
        SeedRun {
            result,
            decisions: scheduler.trace().to_vec(),
        }
    }))
}
