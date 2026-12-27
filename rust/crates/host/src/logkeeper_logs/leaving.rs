//! Ends this node when its served log is lost and the pool's keepers are not ([`super::give_up`]).

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use logkeeper_effects::WallClock;
use rtdb_cell::peer::keeper_probes::{KeeperProbes, Word};
use rtdb_cell_records::records::ControlRecords;
use rtdb_effects::plan::drive;
use rtdb_store::register::{NodeId, Pool};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::ServedLogWatch;
use super::give_up::{Act, Stays, Told, begin};

#[path = "leaving_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leaving_step;
use leaving_step as step;

/// The time between two tries. The asked node repeats one answer for as long.
const TRY_EVERY: Duration = Duration::from_secs(60);

/// What a node needs to end itself.
pub(crate) struct Leaving {
    pub(crate) watch: Arc<ServedLogWatch>,
    pub(crate) probes: KeeperProbes,
    pub(crate) records: ControlRecords,
    pub(crate) pool: Pool,
    pub(crate) node: NodeId,
    pub(crate) wall: Arc<dyn WallClock>,
    /// The normal stop: every database is handed over, and then the process ends.
    pub(crate) stop: Box<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
}

impl Leaving {
    /// Tries until this node leaves or `cancellation` fires. The hand-over itself is never cut off here.
    pub(crate) async fn run(&self, cancellation: CancellationToken) {
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return,
                () = self.watch.clock().sleep(TRY_EVERY) => {}
            }
            let end = self.leave().await;
            if let Some(Err(why)) = &end {
                tracing::warn!(node = %self.node.as_str(), ?why, "The served log is broken and this node stays");
            }
            if !step::tries_again(end.map(|end| end.is_ok())) { return; }
        }
    }

    /// One try. `None` where no break was told.
    pub(super) async fn leave(&self) -> Option<std::result::Result<(), Stays>> {
        let (number, lasted) = self.watch.told_break()?;
        let Ok(end) = drive(begin(millis(lasted)), |act| async move {
            Ok::<_, Infallible>(self.carry_out(number, act).await)
        }).await;
        Some(end)
    }

    async fn carry_out(&self, number: u64, act: Act) -> Told {
        match act {
            Act::Ask { nth } => self.ask(number, nth).await,
            Act::Look { .. } => if self.standing(number).is_some() { Told::Stands } else { Told::Back },
            Act::Win => self.win().await,
            Act::Leave => self.hand_over().await,
        }
    }

    async fn ask(&self, number: u64, nth: u8) -> Told {
        // Measured before the question is sent, so the roll began after the break if its age is no longer.
        let Some(failing) = self.standing(number) else { return Told::NoWord };
        match self.probes.ask(nth).await {
            Word::Took(age) => Told::Took { age: millis(age), failing: millis(failing) },
            Word::None => Told::NoWord,
            Word::Nobody => Told::Nobody,
        }
    }

    async fn win(&self) -> Told {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let answer = match self.records.win_served_exit(&self.pool, &self.node, now).await {
            Ok(won) => Some(won),
            Err(error) => {
                tracing::warn!(code = %error.code.name, "Nobody knows whether this node may leave its pool now, so it stays");
                None
            }
        };
        if step::exit_is_won(answer) { Told::Won } else { Told::NotWon }
    }

    async fn hand_over(&self) -> Told {
        tracing::error!(
            target: "rtdb::incident", node = %self.node.as_str(),
            "The served log of this node is lost and the pool's keepers take new segments, so the node hands its databases over and ends. The process that replaces it has a new served log",
        );
        (self.stop)().await;
        Told::Left
    }

    /// How long the break `number` has lasted, `None` once it is over.
    fn standing(&self, number: u64) -> Option<Duration> {
        step::standing(self.watch.told_break(), number)
    }
}

fn millis(time: Duration) -> u64 { step::told_millis(time.as_millis()) }

/// The row that stands before a log of this node is born.
pub(super) struct NodeRow {
    pub(super) records: ControlRecords,
    pub(super) pool: Pool,
    pub(super) node: NodeId,
}

impl rtdb_log::node_heads::OwnLogsRow for NodeRow {
    fn write(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { self.records.record_served_log(&self.pool, &self.node).await })
    }
}
