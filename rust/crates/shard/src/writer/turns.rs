//! A decision's reservation turn (SHARD-v2 R40, Bijection K1 points 3 to 7): the shard side of the database's one FIFO order.
//!
//! A request that carries a [`Turn`](rtdb_typed::reservation::Turn) (an attempt it holds, classes it yields to) is decided as
//! any other, at its granted version on the speculative head, by its owner or, across owners, by its `Xact`'s coordinator over
//! every owner's rows at `v - 1`. Before anything of a decision that appends is submitted or shared, its candidate changes
//! (each written row's image at the basis and the image it writes, every table it defines or drops; and its index delta) are
//! ordered by home's book ([`ShardPort::order_turn`](super::super::ShardPort::order_turn)). The book admits the attempt (a lapsed
//! one ends `Expired`) and defers a submission that would change an earlier live turn it yields to: its decision is withdrawn
//! and its versions released, so it holds no effect, and it is answered `rtdb.tx/reservation-deferred` with the instant to be
//! ordered again. A decision that answers without appending (a replayed receipt above all) is never asked about, so a retry of
//! a settled attempt keeps its original receipt.
//!
//! An attempt whose request is answered with a receipt (committed, or refused by its conditions) settled, and its turn ends
//! ([`ShardWriter::finish_turns`]); one that ends in an error keeps its turn until it lapses, so its holder may retry within
//! the lease. N = 1 runs none of this: no shard writer decides there.

use std::collections::BTreeMap;

use rtdb_fold_persisted::{head::HeadState, persisted::ReadSet};
use rtdb_index::section::IndexDelta;
use rtdb_tx::transact::{GuardedWrite, Receipt};
use rtdb_typed::{model::TableName, submit::TableChanges};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::speculation::SpeculativeHead;

use super::{ShardRequest, ShardWriter};
use super::super::port::TurnAsk;

/// What a decision that appends would change: what a reservation's footprint is judged against.
pub(super) struct Candidate {
    changes: BTreeMap<TableName, TableChanges>,
    delta: IndexDelta,
}

/// The candidate of the decision `pipeline` staged at `position`, derived over the decision's read set `reads` at its basis `base`.
pub(super) fn candidate(pipeline: &SpeculativeHead, reads: &ReadSet, base: &HeadState, position: u64) -> Result<Candidate> {
    let Some((at, write)) = pipeline.newest_staged().filter(|(at, _)| *at == position) else {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision that appends staged its write at its version"));
    };
    Ok(Candidate { changes: rtdb_tx::typed::derive::candidate_changes(write, at, reads, base)?, delta: write.index().clone() })
}

impl ShardWriter {
    /// Orders `request`'s decision, whose candidate is `candidate`, by home's book at `now` (SHARD-v2 R40): `Ok` where it may go
    /// on, or the error it is answered with (deferred behind an earlier turn, or its own attempt lapsed or unknown). A request
    /// that carries no turn is not asked about.
    pub(super) async fn order_turn(&self, request: &GuardedWrite, candidate: &Candidate, now: Timestamp) -> Result<()> {
        let (Some(turn), Some((principal, _))) = (request.turn(), request.adapter_submit()) else { return Ok(()) };
        let ask = TurnAsk {
            database: self.head().cut().basis.database_id(), principal: *principal, turn, now,
            changes: &candidate.changes, delta: &candidate.delta,
        };
        match self.port.order_turn(ask).await?.defer {
            Some(until) => Err(rtdb_tx::transact::reservation_deferred(until)),
            None => Ok(()),
        }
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
