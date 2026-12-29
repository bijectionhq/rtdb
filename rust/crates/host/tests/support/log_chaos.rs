//! Faults that a seed draws for the log of a simulated cell, on the clock of its runtime.

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use bijection_effects::Entropy as _;
use rtdb_effects::deterministic::{Seed, SeededEntropy};
use rtdb_log::SourceId;

use crate::memory::LogCluster;

/// The client of the log gives a keeper this long to answer.
const PATIENCE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum LogFault {
    /// The keeper answers late.
    Slow,
    /// The keeper stores what it is sent, and the caller gives up before it says so.
    LostReply,
    /// The keeper is down and keeps its disk.
    Stopped,
    /// The keeper loses what its disk had not synced.
    PowerLoss,
    /// The write of a head lands without an answer.
    LostHeadReply,
    HeadsDown,
    KeysDown,
}

impl LogFault {
    const ALL: [Self; 7] = [
        Self::Slow, Self::LostReply, Self::Stopped, Self::PowerLoss, Self::LostHeadReply, Self::HeadsDown, Self::KeysDown,
    ];
}

/// Puts one fault after another on a keeper, the head register and the segment keys, until it is finished or dropped.
/// Every other keeper stays well, so a quorum always is.
pub struct LogChaos {
    task: tokio::task::JoinHandle<()>,
    logs: LogCluster,
    keeper: SourceId,
    seen: Arc<parking_lot::Mutex<BTreeMap<LogFault, u64>>>,
}

impl LogChaos {
    /// It runs on the runtime of the caller.
    pub fn start(logs: &LogCluster, keeper: SourceId, seed: Seed) -> Self {
        let seen: Arc<parking_lot::Mutex<BTreeMap<LogFault, u64>>> = Arc::default();
        let draws = SeededEntropy::new(seed.component(0x106C_4A05));
        let task = tokio::spawn(run(logs.clone(), keeper, draws, Arc::clone(&seen)));
        Self { task, logs: logs.clone(), keeper, seen }
    }

    /// Ends every fault, and says how often each one was put.
    pub fn finish(self) -> BTreeMap<LogFault, u64> { self.seen.lock().clone() }
}

impl Drop for LogChaos {
    fn drop(&mut self) {
        self.task.abort();
        self.logs.restart(self.keeper);
        self.logs.heal();
    }
}

#[allow(clippy::expect_used, clippy::indexing_slicing, reason = "Seeded entropy never fails, and the draw is below the length.")]
async fn run(
    logs: LogCluster, keeper: SourceId, draws: SeededEntropy, seen: Arc<parking_lot::Mutex<BTreeMap<LogFault, u64>>>,
) {
    let draw = |bound: u64| draws.draw_u64().expect("seeded entropy") % bound;
    let millis = |from: u64, below: u64| Duration::from_millis(from + draw(below - from));
    loop {
        tokio::time::sleep(millis(5, 120)).await;
        let fault = LogFault::ALL[draw(LogFault::ALL.len() as u64) as usize];
        *seen.lock().entry(fault).or_default() += 1;
        match fault {
            LogFault::Slow => {
                logs.delay(keeper, millis(2, 180));
                tokio::time::sleep(millis(20, 400)).await;
                logs.delay(keeper, Duration::ZERO);
            }
            LogFault::LostReply => {
                logs.hold_replies(keeper, PATIENCE + millis(1, 500));
                tokio::time::sleep(millis(20, 400)).await;
                logs.hold_replies(keeper, Duration::ZERO);
            }
            LogFault::Stopped => {
                logs.stop(keeper);
                tokio::time::sleep(millis(20, 400)).await;
                logs.restart(keeper);
            }
            LogFault::PowerLoss => logs.crash(keeper),
            LogFault::LostHeadReply => logs.lose_head_replies(1),
            LogFault::HeadsDown => {
                logs.set_heads_down(true);
                tokio::time::sleep(millis(5, 60)).await;
                logs.set_heads_down(false);
            }
            LogFault::KeysDown => {
                logs.set_keys_down(true);
                tokio::time::sleep(millis(5, 60)).await;
                logs.set_keys_down(false);
            }
        }
    }
}
