//! Request-aware ingress after the pool node has terminated TLS and authorized the client.

use rtdb_shard::CapturedPlacement as _;
use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::{peer::Dialer, routing::seats::{SeatDestination, SeatReply}};
use rtdb_database::{DatabaseHandle, transaction::{AnchorRouter, AnchoredRequest}};
use rtdb_edge::ingress::Ingress;
use rtdb_tx::transact::Receipt;
use rtdb_value::{
    coord::DatabaseId,
    error::{Anomaly, BusyKind, ConflictKind, Kind, Result},
    id::Place,
};

pub(super) struct SeatRequests {
    pub ingress: Ingress,
    pub dialer: Dialer,
    pub memory: Arc<MemoryBudget>,
}

#[async_trait::async_trait]
impl AnchorRouter for SeatRequests {
    async fn route(&self, home: &DatabaseHandle, pool: &str, place: Place, request: AnchoredRequest) -> Result<Receipt> {
        let database = DatabaseId(home.database_id());
        let request = &request;
        let reply = self.ingress.forward_by_hint(pool, database, place.anchor_cell(), |route| async move {
            match route.destination {
                SeatDestination::Home => at_home(home, place, request).await,
                SeatDestination::Remote { member, seat } => {
                    match self.dialer.forward_seat(&route.pool, &member, database, seat, place, request, &self.memory, home.record_facts()).await? {
                        SeatReply::Answered(receipt) => home.settle_seated_receipt(receipt).await.map(SeatReply::Answered),
                        moved @ SeatReply::Moved { .. } => Ok(moved),
                    }
                }
            }
        }).await?;
        match reply {
            SeatReply::Answered(receipt) => Ok(receipt),
            SeatReply::Moved { .. } => {
                let error = Anomaly::from_code(moved_kind().code(), "The shard seat changed while routing the request");
                Err(match request {
                    AnchoredRequest::Status { .. } => error,
                    AnchoredRequest::Transact { .. } | AnchoredRequest::InternalTransact { .. } => error.with_prior_use_unknown(),
                })
            }
        }
    }
}

async fn at_home(home: &DatabaseHandle, place: Place, request: &AnchoredRequest) -> Result<SeatReply<Receipt>> {
    let head = home.current_head().await?;
    let placement = head.placement_view();
    if placement.seat_of(placement.owner(place.anchor_cell()).shard).is_some() {
        return Ok(SeatReply::Moved { placement: Box::new(placement.clone()) });
    }
    match home.execute_at_home(place, request.clone()).await {
        Ok(receipt) => Ok(SeatReply::Answered(receipt)),
        Err(error) if error.is(&moved_kind()) || error.is(&Kind::Busy(BusyKind::Busy)) => {
            // The local queue can close between the placement read and dispatch. Only committed movement
            // following a definite refusal supplies a redirect.
            if let Ok(head) = home.current_head().await {
                let placement = head.placement_view();
                if placement.seat_of(placement.owner(place.anchor_cell()).shard).is_some() {
                    return Ok(SeatReply::Moved { placement: Box::new(placement.clone()) });
                }
            }
            Err(error)
        }
        Err(error) => Err(error),
    }
}

fn moved_kind() -> Kind { Kind::Conflict(ConflictKind::ShardMoved) }
