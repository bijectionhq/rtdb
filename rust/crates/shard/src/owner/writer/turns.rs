//! A decision's reservation turn (SHARD-v2 R40, Bijection K1 points 3 to 7): the shard side of the database's one FIFO order.
//!
//! A request that carries a [`Turn`](rtdb_typed::reservation::Turn) (an attempt it holds, classes it yields to) is decided as
//! any other, at its granted version on the speculative head, by its owner or, across owners, by its `Xact`'s coordinator over
//! every owner's rows at `v - 1`. Before anything of a decision that appends is submitted or shared, its candidate changes
//! (each written row's image at the basis and the image it writes, every table it defines or drops; and its index delta) are
//! ordered by home's book ([`OwnerPort::order_turn`](crate::OwnerPort::order_turn)). The book admits the attempt (a lapsed
//! one ends `Expired`) and defers a submission that would change an earlier live turn it yields to: its decision is withdrawn
//! and its versions released, so it holds no effect, and it is answered `rtdb.tx/reservation-deferred` with the instant to be
//! ordered again. A decision that answers without appending (a replayed receipt above all) is never asked about, so a retry of
//! a settled attempt keeps its original receipt.
//!
//! An attempt whose request is answered with a receipt (committed, or refused by its conditions) settled, and its turn ends
//! ([`ShardWriter::finish_turns`]); one that ends in an error keeps its turn until it lapses, so its holder may retry within
//! the lease. N = 1 runs none of this: no shard writer decides there.

use crate::HeadPlacement as _;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{head::HeadState, persisted::ReadSet};
use rtdb_index::section::{IndexDelta, ScanDirection};
use rtdb_tx::transact::{GuardedWrite, Receipt};
use rtdb_typed::{model::TableName, reservation::OccupancyProbe, submit::TableChanges};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::speculation::SpeculativeHead;

use super::{ShardRequest, ShardWriter};
use crate::TurnAsk;

/// What a decision that appends would change: what a reservation's footprint is judged against.
pub(super) struct Candidate {
    changes: BTreeMap<TableName, TableChanges>,
    delta: IndexDelta,
    /// The decision's version and the head it read at its predecessor: where its occupancy evidence is read (R81).
    version: Version,
    base: HeadState,
}

/// The candidate of the decision `pipeline` staged at `position`, derived over the decision's read set `reads` at its basis `base`.
pub(super) fn candidate(pipeline: &SpeculativeHead, reads: &ReadSet, base: &HeadState, version: Version) -> Result<Candidate> {
    let Some((at, write)) = pipeline.newest_staged().filter(|(at, _)| *at == version.0) else {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision that appends staged its write at its version"));
    };
    Ok(Candidate {
        changes: rtdb_tx::typed::derive::candidate_changes(write, at, reads, base)?, delta: write.index().clone(),
        version, base: base.clone(),
    })
}

impl ShardWriter {
    /// Orders `request`'s decision, whose candidate is `candidate`, by home's book at `now` (SHARD-v2 R40): `Ok` where it may go
    /// on, or the error it is answered with (deferred behind an earlier turn, or its own attempt lapsed or unknown). A request
    /// that carries no turn is not asked about.
    ///
    /// R81: the owner reads the book ([`OwnerPort::check_turn`](crate::OwnerPort::check_turn)) and judges its candidate
    /// itself, with the certified predecessor occupancy of every candidate put inside an earlier turn's census interval
    /// ([`Self::certified_occupancy`]): a put at a place already occupied at the predecessor creates no place the rival's census
    /// missed, so it is not held behind it. A port that reaches no book this way orders through
    /// [`OwnerPort::order_turn`](crate::OwnerPort::order_turn), which holds every such put (no occupancy evidence).
    pub(super) async fn order_turn(&self, request: &GuardedWrite, candidate: &Candidate, now: Timestamp) -> Result<()> {
        let (Some(turn), Some((principal, _))) = (request.turn(), request.adapter_submit()) else { return Ok(()) };
        let ask = TurnAsk {
            database: self.head().cut().basis.database_id(), principal: *principal, turn, now,
            changes: &candidate.changes, delta: &candidate.delta,
        };
        let defer = match self.port.check_turn(ask.check()).await {
            Ok(check) => {
                let probes = check.occupancy_probes(&candidate.delta);
                let occupied = if probes.is_empty() { probes } else { self.certified_occupancy(candidate, probes).await? };
                check.defer_with_occupancy(&candidate.changes, &candidate.delta, &occupied)
            }
            Err(error) if error.code == rtdb_writer::errors::SHARD_UNSUPPORTED =>
                self.port.order_turn(ask).await.map_err(rtdb_tx::transact::reservation_order_refusal)?.defer,
            Err(error) => return Err(rtdb_tx::transact::reservation_order_refusal(error)),
        };
        match defer {
            Some(until) => Err(rtdb_tx::transact::reservation_deferred(until)),
            None => Ok(()),
        }
    }

    /// The `probes` (candidate puts inside an earlier turn's census interval) whose place is already occupied at the decision's
    /// ordered predecessor `v - 1` (SHARD-v2 R81, ix-census): positive retained occupancy at the probe's table generation, read
    /// at every owner of a placed table (this one through the head its decision read, every other through its peer at `v - 1`),
    /// each admitted under this writer's committed family mask so an erased version is no occupancy, kept to the cells the owner
    /// holds at `v - 1` and merged across owners, so every cell of a place split across owners counts
    /// ([`crate::owner::reads::census::merged_occupancy`]). Evidence only ever relaxes the deferral: an owner this writer cannot read (no peers,
    /// or a peer that does not answer at `v - 1`) supplies none, and a probe with none stays held, as without occupancy.
    async fn certified_occupancy<'a>(
        &self, candidate: &Candidate, probes: BTreeSet<OccupancyProbe<'a>>,
    ) -> Result<BTreeSet<OccupancyProbe<'a>>> {
        let base = &candidate.base;
        let placement = base.meta.shard_placement().clone();
        let before = Version(candidate.version.0.saturating_sub(1));
        let family = Arc::clone(base.snapshot().lineage_erasures());
        let mut heads = vec![(self.shard, base.clone())];
        if !placement.is_absent() {
            let memory = Arc::clone(self.pipeline.durable().memory());
            let peers = crate::owner::actor::peers::peer_context(self.peers.as_ref(), &self.port, self.shard, candidate.version, memory, BTreeSet::from([self.shard]));
            for shard in placement.placed_table_owners(self.shard).into_iter().filter(|shard| *shard != self.shard) {
                let Some(peers) = peers.as_ref() else { break };
                match peers.state_at(shard, &self.buffers).await {
                    Ok((state, _)) => heads.push((shard, state.head().clone())),
                    Err(error) => tracing::debug!(code = %error.code, shard = shard.0, "An owner supplies no occupancy evidence; its probes stay held"),
                }
            }
        }
        let heads: Vec<(ShardId, HeadState)> = heads.iter().map(|(shard, head)| (*shard, head.admit_lineage_erasures(&family))).collect();
        let mut occupied = BTreeSet::new();
        for probe in probes {
            let range = probe.range();
            let merged = crate::owner::reads::census::merged_occupancy(&heads, &placement, &self.buffers, self.buffers.read_memory(), probe.table, &range, before).await?;
            let read = merged.read();
            if rtdb_index::occupancy::has_retained(read.entries(&range, ScanDirection::Forward).map(Ok), probe.generation)? {
                occupied.insert(probe);
            }
        }
        Ok(occupied)
    }

    /// Ends the turn of each attempt among `requests` whose reply is a receipt: it settled. A turn home cannot be told of now
    /// ends when it lapses.
    pub(super) async fn finish_turns(&self, requests: &[ShardRequest], replies: &[Result<Receipt>]) {
        for (request, reply) in requests.iter().zip(replies) {
            let Some(ticket) = request.turn().and_then(|turn| turn.attempt.as_ref()) else { continue };
            if reply.is_ok() && let Err(error) = self.port.finish_turn(ticket).await {
                tracing::debug!(code = %error.code, shard = self.shard.0, "A settled attempt's turn ends when it lapses");
            }
        }
    }
}
