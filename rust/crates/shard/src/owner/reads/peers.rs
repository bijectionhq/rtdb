use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::TransactState;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::{Cut as Basis, TimedCut as Cut, Version}, error::{Anomaly, Result}, timestamp::Timestamp};

use crate::ShardPort;

use super::exact::fold_exact;
use crate::owner::reads::fresh::{READ_PATIENCE, ShardReader, retired_below};

/// The first and the longest pause between two queries of a shard's completeness.
const FIRST_PAUSE: Duration = Duration::from_millis(1);
const LONGEST_PAUSE: Duration = Duration::from_millis(50);

/// How many times a peer's published head may move while its forwarded frames are read before the read gives up.
const HEAD_RACES: usize = 16;

/// What a coordinator reads the other shards of its database through (SHARD-v1 §6.3 step 3): each running shard
/// writer's read side. The shard runtime registers every writer it runs.
#[async_trait::async_trait]
pub trait PeerReads: Send + Sync {
    /// The read side of `shard`'s running writer, `None` while no writer of it runs here.
    fn peer(&self, shard: ShardId) -> Option<ShardReader>;

    /// Opens an ordered binding read on a seated owner without a local writer.
    async fn refresh_binding_peer(&self, _shard: ShardId) -> Result<()> { Ok(()) }
}

/// The peer reads of one decision at version `before + 1`: every shard other than `own` read exactly at `before`.
pub(in crate) struct PeerContext<'a> {
    pub(in crate) own: ShardId,
    pub(in crate) peers: &'a Arc<dyn PeerReads>,
    pub(in crate) port: &'a Arc<dyn ShardPort>,
    pub(in crate) before: Version,
    pub(in crate) memory: Arc<MemoryBudget>,
    /// The shards whose shard-local rows the decision reads: this one alone for a single shard's write, every participant for a
    /// cross-shard transaction (SHARD-v2 R59: an escrowed bound's blocks, which no placement routes).
    pub(in crate) local: BTreeSet<ShardId>,
}

impl PeerContext<'_> {
    /// `shard`'s state exactly at `before`, and the cut to read it at (§6.2): once the shard is complete through
    /// `before` (V5), its writer's published head plus the frames of its stream home forwards above that head, a share
    /// folding at its slot. Where the head lies above `before`, it is read by MVCC at `before`, at the time of the version
    /// line there, by version (SHARD-v2 V11, R70): home's time of its last timed grant at or below `before`, else, where home's
    /// ledger no longer reaches it, the batch time the shard's own durable stream records at `before`. Never a time derived
    /// from the decision's own grant: under a non-decreasing clock the predecessor may share the grant's instant, and a row or
    /// deadline at that instant is judged there. The writer's own grant requests are not waited on: a participant's writer may be waiting on this very slot.
    ///
    /// **A shard that only reads takes no hold (SHARD-v2 R56).** Its read at `v − 1` waits for home's completeness answer
    /// ([`crate::multi::remote::peers::answers`]): every grant to it below `v` is framed and durable or voided, so what the
    /// coordinator reads is exactly the shard's durable prefix through `v − 1` (X2). Nothing the decision writes lies on
    /// this shard, and the shard's own later writes take versions above `v`, after the decision in the version order
    /// (V1), so they cannot change what the decision read, and the decision changes none of the rows they read. The
    /// shard is therefore neither sent `Hold v` nor waited for, and `Xact(v)` names it in no share. A shard the decision
    /// turns out to write is a miss and retries as a participant (§6.3 step 4).
    ///
    /// A decision whose `before` lies below the history floor the participant folded is refused
    /// [`rtdb_writer::errors::CUT_RETIRED`] (SHARD-v2 R1): never answered from retired history, before or after the wait.
    pub(in crate) async fn state_at(&self, shard: ShardId, buffers: &Arc<BufferPool>) -> Result<(TransactState, Cut)> {
        let reader = self.peers.peer(shard).ok_or_else(|| not_running(shard))?;
        self.state_at_from(&reader, buffers).await
    }

    /// Reads through the same reader the caller selected for tenure authentication.
    pub(in crate) async fn state_at_from(&self, reader: &ShardReader, buffers: &Arc<BufferPool>) -> Result<(TransactState, Cut)> {
        let shard = reader.shard();
        reader.require_not_retired(self.before)?;
        let complete = async {
            let mut pause = FIRST_PAUSE;
            // X2: home's Mark through `before`, then its completeness answer, as a participant on another machine is
            // asked ([`crate::multi::remote::peers::answers`]).
            while !crate::multi::remote::peers::answers(self.port.as_ref(), shard, self.before).await? {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            Ok::<(), Anomaly>(())
        };
        tokio::time::timeout(READ_PATIENCE, complete).await.map_err(|_| {
            Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A shard a cross-shard decision reads was not complete below its version in time")
                .with_context("shard", shard.0.into())
                .with_context("version", self.before.0.into())
        })??;
        for _ in 0..HEAD_RACES {
            let head = reader.head().ok_or_else(|| not_running(shard))?;
            retired_below(head.meta.raised_floor(), self.before)?;
            let after = head.cut().basis.version();
            let forwarded = self.port.forwarded(shard, after, Version(u64::MAX)).await?;
            // The writer trims what home forwards only above a head it published first: an unchanged head means every
            // frame above it is still forwarded.
            if reader.head().is_none_or(|now| now.cut() != head.cut()) {
                continue;
            }
            let mut state = crate::write::receipt::placed_state(head, Arc::clone(&self.memory));
            fold_exact(&mut state, buffers, &forwarded.frames, &[], self.before, shard).await?;
            let cut = state.cut();
            let at = if cut.basis.position() <= self.before.0 {
                cut
            } else {
                Cut { basis: Basis::new(cut.basis.database_id(), self.before.0), system_time: self.predecessor_time(&state, buffers).await? }
            };
            return Ok((state, at));
        }
        Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A shard's head kept moving while a cross-shard decision read it")
            .with_context("shard", shard.0.into()))
    }

    /// The time of the version line at `before`, by version (SHARD-v2 V11, R70, ix-interface 2): home's, where its ledger holds
    /// the predecessor; otherwise the batch time `state`, the shard's head, durably records at `before`, as a pinned read's
    /// durable fallback takes it ([`crate::owner::reads::index_read`]). `Timestamp::MIN` where nothing at or below `before` is recorded.
    async fn predecessor_time(&self, state: &TransactState, buffers: &Arc<BufferPool>) -> Result<Timestamp> {
        if let Some(time) = self.port.cut_time(self.before).await? {
            return Ok(time);
        }
        Ok(rtdb_fold_persisted::persisted::recorded_time(state.head(), buffers, self.before).await?.unwrap_or(Timestamp::MIN))
    }
}

/// The peer reads of shard `own`'s decision granted `version` at `time`, `None` without peers: it borrows the writer's
/// peers and port beside its pipeline, which the decision takes mutably.
pub(in crate::owner) fn peer_context<'a>(
    peers: Option<&'a Arc<dyn PeerReads>>, port: &'a Arc<dyn ShardPort>, own: ShardId, version: Version,
    memory: Arc<MemoryBudget>, local: BTreeSet<ShardId>,
) -> Option<PeerContext<'a>> {
    Some(PeerContext { own, peers: peers?, port, before: Version(version.0.saturating_sub(1)), memory, local })
}

pub(in crate::owner) fn not_running(shard: ShardId) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "No writer of a shard a cross-shard decision reads runs here")
        .with_context("shard", shard.0.into())
}
