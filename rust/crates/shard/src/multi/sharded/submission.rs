//! Routes requests to the owning writer and settles coordinated submissions.

use super::*;

impl Sharded {
    /// Routes `request` by its anchor place (SHARD-v1 §3 step 1) to the queue of the writer that owns it, home's for
    /// `HOME` and for every operation only home runs, starting every writer at rest first; the writer answers on
    /// `reply`. A writer that answers `Moved` catches up on the placement map and the request is routed again; past
    /// [`REROUTES`](crate::REROUTES) the `Moved` is the answer. Waits on nothing: the pipeline goes on at once.
    pub(crate) fn dispatch(&mut self, request: ShardRequest, reply: Reply) {
        self.resume();
        use crate::multi::erase_runs::{self, Admission};
        let mut job = Job { request: Work::Request(request), hops: 0, reply };
        if self.home.placement().scopes_erasure()
            && let Work::Request(request) = &job.request
            && let Some(key) = erase_runs::scoped_run(self.routes.owner(&job.request), request.transact())
            && let Reply::Receipt(reply) = job.reply
        {
            job.reply = match self.erase_runs.admit(key, request.transact(), request.into(), reply) {
                Admission::Join => return,
                Admission::Start(run) => Reply::Tracked(Box::new(run)),
                Admission::Separate(reply) => Reply::Receipt(reply),
            };
        }
        self.routes.enqueue(job);
    }

    /// Orders `commit`, a change of the anchor table, at the writer of the shard owning the cell `at` with every lane running,
    /// so the `Xact` it may be holds its participants (SHARD-v2 §5.1 K3, R37), then brings every writer to rest again and
    /// answers its receipt.
    pub(crate) async fn commit_anchors(&mut self, at: rtdb_value::cell::Cell, commit: rtdb_tx::anchors::AnchorCommit) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.resume();
        self.routes.dispatch(Job { request: Work::Anchors { at, commit }, hops: 0, reply: Reply::Receipt(reply) });
        let receipt = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every anchor change")));
        self.rest().await?;
        receipt
    }

    /// Answers `request` as [`Sharded::dispatch`] routes it, then brings every writer to rest and flushes each shard
    /// a shard over `U` asks: the serial entry point, after which every writer can be looked at ([`Sharded::writer`]).
    pub async fn transact(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        let (reply, answer) = oneshot::channel();
        self.dispatch(ShardRequest::Plain(request.clone()), Reply::Receipt(reply));
        let reply = answer.await
            .unwrap_or_else(|_| Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A shard writer answers every request")));
        self.rest().await?;
        // The anchors of the places several shards own sample them on the tick that follows every serial commit, as an unsplit
        // place advances at its own commit (SHARD-v2 R57 §3.1). A tick that cannot sample yet retries at the next one.
        self.sample_text().await?;
        self.enforce_flush().await?;
        reply
    }

    /// Routes a K12 resolution to the running Home lane so the other lanes remain available during its turn.
    pub(crate) async fn resolve_family(&mut self, resolution: &rtdb_tx::request::FamilyResolution) -> Result<Receipt> {
        self.resume();
        let (reply, answer) = oneshot::channel();
        self.routes.dispatch(Job { request: Work::Resolve(resolution.clone()), hops: 0, reply: Reply::Receipt(reply) });
        answer.await.unwrap_or_else(|_| Err(rtdb_writer::writer::pipeline_closed()))
    }
}
