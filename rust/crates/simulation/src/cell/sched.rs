use std::{future::Future, io};

use rtdb_logkeeper::testing::dst::{Decision, Effect, Io, Outcome, Quiescence, Scheduler};
use tokio::runtime::{Builder, RngSeed};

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
    let quiescence = Quiescence::default();
    let mut builder = Builder::new_current_thread();
    builder
        .enable_time()
        .start_paused(true)
        .rng_seed(RngSeed::from_bytes(&component_seed(seed, 0).to_le_bytes()));
    quiescence.install(&mut builder);

    let runtime = builder.build()?;
    Ok(runtime.block_on(async move {
        let (mut scheduler, io) = Scheduler::new(seed, quiescence);
        let result = scheduler
            .drive_with(make_work(io), tape, choose, observed)
            .await;
        SeedRun {
            result,
            decisions: scheduler.trace().to_vec(),
        }
    }))
}
