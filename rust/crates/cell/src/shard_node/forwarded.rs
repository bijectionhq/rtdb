//! The seated end of an anchored peer exchange.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_database::transaction::AnchoredRequest;
use rtdb_effects::Monotonic;
use rtdb_fold_persisted::catalog::Admission;
use rtdb_net::{NetStream, timeout};
use rtdb_tx::transact::{Receipt, TransactState, peer as codec, read_until};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::Place};
use rtdb_shard::{ShardHandle, ShardRequest, is_moved};
use uuid::Uuid;

use super::{ForwardedSeat, NodeShards, SeatObservation, SeatReply};
use crate::peer::{self, REQUEST_WITHIN, seat::{ForwardSeat, SeatAction, SeatAnswer}};

pub struct SeatedRequests {
    node: Arc<NodeShards>,
    buffers: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn Monotonic>,
}

impl SeatedRequests {
    pub fn new(node: Arc<NodeShards>, buffers: Arc<BufferPool>, memory: Arc<MemoryBudget>, clock: Arc<dyn Monotonic>) -> Self {
        Self { node, buffers, memory, clock }
    }

    pub(crate) async fn retire_index_stage(
        &self, db: rtdb_store::register::Db, seat: ForwardedSeat, through: rtdb_value::coord::Version,
        table: rtdb_value::id::TableRef, jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    ) -> Result<bool> {
        let placement = self.node.source.observe_placement(db.0).await?.placement;
        if placement.epoch(seat.shard) != Some(seat.seat_epoch)
            || !placement.is_seated(seat.shard, &self.node.node)
            || placement.ranges_of(seat.shard).is_empty()
        {
            return Err(writer_unavailable());
        }
        let writer = self.node.shards.handle(db.0, seat.shard).await.ok_or_else(writer_unavailable)?;
        writer.retire_index_stage(seat.seat_epoch, through, table, jobs).await
    }

    pub(crate) async fn run_scope_job(
        &self, db: rtdb_store::register::Db, seat: ForwardedSeat, due: crate::due::ScopeJobDue,
    ) -> Result<crate::due_runner::node_executor::ScopeJobLeft> {
        let crate::due::ScopeJobDue::Placed(due) = due else {
            return Err(Anomaly::from_code(crate::errors::DUE_KEY, "A hold close is never owner-seat work"));
        };
        let placement = self.node.source.observe_placement(db.0).await?.placement;
        if due.owner != seat.shard
            || placement.epoch(seat.shard) != Some(seat.seat_epoch)
            || !placement.is_seated(seat.shard, &self.node.node)
            || placement.stream_of(seat.shard).is_none_or(|stream| stream.database() != due.database)
        {
            return Err(writer_unavailable());
        }
        let writer = self.node.shards.handle(db.0, seat.shard).await.ok_or_else(writer_unavailable)?;
        writer.run_scope_job(seat.seat_epoch, due).await.map(crate::due_runner::scope_ground::job_left)
    }

    pub(crate) async fn run_after_erase(
        &self, db: rtdb_store::register::Db, seat: ForwardedSeat, after: crate::due::AfterErase,
        opener: &rtdb_writer::DatabaseOpener,
    ) -> Result<()> {
        let placement = self.node.source.observe_placement(db.0).await?.placement;
        if after.owner != crate::due::DueTarget::Shard(seat.shard)
            || placement.epoch(seat.shard) != Some(seat.seat_epoch)
            || !placement.is_seated(seat.shard, &self.node.node)
            || placement.ranges_of(seat.shard).is_empty()
            || placement.stream_of(seat.shard).is_none_or(|stream| stream.database() != after.database)
        {
            return Err(writer_unavailable());
        }
        let opener = opener.clone();
        let writer = self.node.shards.handle(db.0, seat.shard).await.ok_or_else(writer_unavailable)?;
        writer.with_writer(move |writer| Box::pin(async move {
            require_epoch(writer.epoch(), seat)?;
            crate::due_runner::node_executor::run_shard_after_erase(&opener, writer, db, &after).await
        })).await?
    }

    pub(crate) async fn serve(&self, header: ForwardSeat, stream: &mut NetStream) -> Result<()> {
        let ForwardSeat { database, seat, place, action } = header;
        let reply = async {
            let request = timeout(self.clock.as_ref(), REQUEST_WITHIN, self.receive(action, place, stream)).await
                .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_FORWARD, "The seated peer did not send its request in time"))??;
            self.node.run_forwarded(database.uuid(), seat, place, request, &self.buffers, &self.memory).await
        }.await;
        peer::seat::write_reply(stream, reply).await
    }

    async fn receive(&self, action: SeatAction, place: Place, stream: &mut NetStream) -> Result<AnchoredRequest> {
        if place.is_home() {
            return Err(invalid());
        }
        let (scope, namespace) = match action {
            SeatAction::Transact { scope, namespace } => (scope, Some(namespace)),
            SeatAction::InternalTransact { scope } => (scope, None),
            SeatAction::Status { key, namespace } if (16..=64).contains(&key.len()) => {
                return Ok(AnchoredRequest::Status { key, namespace });
            }
            SeatAction::Status { .. } => return Err(invalid()),
        };
        peer::seat::write_answer(stream, &SeatAnswer::Ready).await?;
        let (bytes, funding) = peer::seat::read_body(stream, &self.memory).await?;
        let mut request = codec::decode(&bytes)?;
        if request.anchor != place || request.adapter.is_some()
            || !request.then.catalog.is_empty() || !request.otherwise.catalog.is_empty()
        {
            return Err(invalid());
        }
        request.request_memory = Some(funding);
        let visibility = scope.for_decision();
        Ok(match namespace {
            Some(namespace) => AnchoredRequest::Transact { request, visibility, namespace },
            None => AnchoredRequest::InternalTransact { request, visibility: Some(visibility) },
        })
    }
}

impl NodeShards {
    pub(super) async fn run_forwarded(
        &self, database: Uuid, seat: ForwardedSeat, place: Place, request: AnchoredRequest,
        buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    ) -> Result<SeatReply<Receipt>> {
        match self.admit_forwarded(database, seat, place).await? {
            SeatReply::Moved { placement } => return Ok(SeatReply::Moved { placement }),
            SeatReply::Answered(()) => {}
        }
        let Some(writer) = self.shards.handle(database, seat.shard).await else {
            return self.moved(database).await;
        };
        let transact = async |writer: ShardHandle, request| {
            writer.with_writer(move |writer| Box::pin(async move {
                require_epoch(writer.epoch(), seat).map_err(Anomaly::with_prior_use_unknown)?;
                writer.run(&[request]).await.pop().ok_or_else(writer_unavailable)?
            })).await?
        };
        let result = match request {
            AnchoredRequest::Transact { request, visibility, namespace } =>
                transact(writer, ShardRequest::native(request, visibility, namespace)).await,
            AnchoredRequest::Status { key, namespace } => tx_status(writer, seat, place, &key, namespace, buffers, memory).await,
            AnchoredRequest::InternalTransact { request, visibility } => {
                let request = match visibility {
                    Some(visibility) => ShardRequest::admitted(request, visibility),
                    None => ShardRequest::Plain(request),
                };
                transact(writer, request).await
            }
        };
        match result {
            Ok(receipt) => Ok(SeatReply::Answered(receipt)),
            Err(error) if is_moved(&error) => self.moved(database).await,
            Err(error) => Err(error),
        }
    }

    async fn moved(&self, database: Uuid) -> Result<SeatReply<Receipt>> {
        let SeatObservation { placement, .. } = self.source.observe_placement(database).await?;
        Ok(SeatReply::Moved { placement: Box::new(placement) })
    }
}

async fn tx_status(
    writer: ShardHandle, seat: ForwardedSeat, place: Place, key: &[u8], namespace: [u8; 32], buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
) -> Result<Receipt> {
    let reader = writer.with_writer(move |writer| Box::pin(async move {
        require_epoch(writer.epoch(), seat)?;
        Ok::<_, Anomaly>(writer.reader())
    })).await??;
    reader.fresh(None).await?;
    let head = reader.head().ok_or_else(writer_unavailable)?;
    read_anchored_status(head, place, key, namespace, buffers, memory).await
}

pub(super) async fn read_anchored_status(
    head: rtdb_fold_persisted::head::HeadState, place: Place, key: &[u8], namespace: [u8; 32],
    buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
) -> Result<Receipt> {
    let state = TransactState::new(head, Arc::clone(memory));
    let mut admission = Admission::read(memory)?;
    let first = BTreeSet::from([TransactState::anchored_receipt_read_key(key, Some(namespace), place)]);
    read_until(state.head(), buffers, &mut admission, first,
        |reads| state.anchored_tx_status(reads, key, Some(namespace), place, rtdb_tx::transact::ReceiptMatch::Key)).await.map(|(receipt, _)| receipt)
}

fn require_epoch(epoch: u64, seat: ForwardedSeat) -> Result<()> {
    if epoch != seat.seat_epoch {
        return Err(Anomaly::from_code(rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ShardMoved).code(),
            "The running writer no longer holds the forwarded epoch"));
    }
    Ok(())
}

fn writer_unavailable() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_SEAT_UNAVAILABLE, "The seated writer did not answer")
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_FORWARD, "The forwarded request does not match an anchored seat operation")
}
