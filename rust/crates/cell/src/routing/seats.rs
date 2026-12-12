//! The request-level route for an anchored single-shard request.

use std::future::Future;

use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::{Db, NodeId, Pool};
use rtdb_value::{cell::Cell, coord::DatabaseId, error::Result};

use crate::{head_access::SeatView, membership::{MemberStatus, Membership}, rank::Candidate};

use super::CellRouter;

/// A shard and epoch carried to its seated writer with the request's anchor place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ForwardedSeat {
    pub shard: ShardId,
    pub seat_epoch: u64,
}

impl ForwardedSeat {
    /// The receiving seat applies this check to authoritative placement before admitting the request: the shard owns the
    /// request's `cell` at the seat epoch and is seated here. A node that holds only some cells of a place answers `Moved`
    /// for the others (SHARD-v2 R57 §2).
    pub fn check_placement(self, node: &NodeId, cell: Cell, placement: &ShardPlacement) -> SeatReply<()> {
        let owner = placement.owner(cell);
        if owner.shard == self.shard && owner.epoch == Some(self.seat_epoch) && placement.is_seated(self.shard, node.as_str()) {
            SeatReply::Answered(())
        } else {
            SeatReply::Moved { placement: Box::new(placement.clone()) }
        }
    }
}

/// The request-aware transport's destination after the route has established the pool and database.
#[derive(Clone, Debug, PartialEq)]
pub enum SeatDestination {
    Home,
    Remote { member: Box<Candidate>, seat: ForwardedSeat },
}

#[derive(Clone, Debug, PartialEq)]
pub struct SeatRoute {
    pub pool: Pool,
    pub database: Db,
    pub destination: SeatDestination,
}

/// `Moved` is a pre-admission reply carrying the placement needed for one redirect.
#[derive(Debug)]
pub enum SeatReply<T> {
    Answered(T),
    Moved { placement: Box<ShardPlacement> },
}

impl CellRouter {
    async fn seat_member(&self, home: &Pool, pool: &Pool, node: &NodeId) -> Result<Option<Candidate>> {
        let now = crate::wall_millis(self.wall.as_ref());
        if let Some(view) = self.membership.pool(pool)
            && let MemberStatus::Live(record) = view.by_node(node, now)
        {
            return Ok(record.is_candidate(now, self.schemas.as_ref()).then(|| Candidate::of(record)));
        }
        let records = self.registers.control_records();
        if home != pool {
            let Some(view) = Membership::published(&records, pool).await? else { return Ok(None) };
            return Ok(match view.by_node(node, now) {
                MemberStatus::Live(record) if record.is_candidate(now, self.schemas.as_ref()) => Some(Candidate::of(record)),
                _ => None,
            });
        }
        Ok(records.read_member(pool, node).await?
            .map(|tagged| tagged.value)
            .filter(|record| &record.node == node && record.is_candidate(now, self.schemas.as_ref()))
            .map(Candidate::of))
    }

    /// Sends an anchored request for a database already resolved into a pool at client admission, routed by the `cell` of its
    /// anchor ([`rtdb_value::id::Place::anchor_cell`]).
    /// Only a definite `Moved` permits resending, once, to the owner in the returned placement.
    pub async fn forward_by_hint<T, F, Sent>(
        &self, seats: &SeatView, pool: &str, database: DatabaseId, cell: Cell, mut forward: F,
    ) -> Result<SeatReply<T>>
    where
        F: FnMut(SeatRoute) -> Sent,
        Sent: Future<Output = Result<SeatReply<T>>>,
    {
        let pool = Pool::new(pool);
        let database = Db(database.uuid());
        let mut destination_pool = pool.clone();
        let mut destination = SeatDestination::Home;
        if let Some(hint) = seats.hint_for(&pool, database, cell) {
            let candidate_pool = hint.destination.as_ref().unwrap_or(&pool);
            if self.registers.control_records().same_shard_scope(&pool, candidate_pool).await?
                && let Some(member) = self.seat_member(&pool, candidate_pool, &hint.node).await?
            {
                destination_pool = candidate_pool.clone();
                destination = SeatDestination::Remote { member: Box::new(member), seat: ForwardedSeat { shard: hint.shard, seat_epoch: hint.seat_epoch } };
            }
        }
        let first = forward(SeatRoute { pool: destination_pool, database, destination }).await?;
        let SeatReply::Moved { placement } = first else { return Ok(first) };
        let owner = placement.owner(cell);
        if let (Some(node), Some(seat_epoch)) = (placement.seat_of(owner.shard), owner.epoch) {
            let records = self.registers.control_records();
            let destination_pool = records.seat_routes().seat_destination(&pool, database, owner.shard, seat_epoch, node).await?
                .unwrap_or_else(|| pool.clone());
            if !records.same_shard_scope(&pool, &destination_pool).await? {
                return Ok(SeatReply::Moved { placement });
            }
            let Some(member) = self.seat_member(&pool, &destination_pool, &NodeId::new(node)).await? else {
                return Ok(SeatReply::Moved { placement });
            };
            let destination = SeatDestination::Remote { member: Box::new(member), seat: ForwardedSeat { shard: owner.shard, seat_epoch } };
            return forward(SeatRoute { pool: destination_pool, database, destination }).await;
        }
        forward(SeatRoute { pool, database, destination: SeatDestination::Home }).await
    }
}

#[cfg(test)]
mod tests {
    use std::{future::ready, sync::Arc, time::Duration};

    use rtdb_effects::system::SystemEffects;
    use rtdb_fold_persisted::history::PlacedRange;
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_store::register::Cell;
    use uuid::Uuid;

    use super::*;
    use crate::{records::{MemberRecord, MemberRole, RouteClaim, SeatHint}, registers::Registers};

    async fn routed() -> (CellRouter, SeatView, Pool, Db) {
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let cell = Cell::new("cell");
        let pool = Pool::new("one");
        let database = Db(Uuid::from_u128(1));
        records.bind_name(&cell, &pool, "orders", database, RouteClaim::Claim).await.unwrap();
        for (index, node) in ["previous", "current"].into_iter().enumerate() {
            let node = NodeId::new(node);
            let member = MemberRecord {
                node: node.clone(), instance: Uuid::from_u128(index as u128 + 1), zone: "zone".to_owned(),
                role: MemberRole::Node { writer_key: [index as u8; 32], addr: format!("[::1]:800{index}"),
                    cache: None, peer_cache: None, schemas: Default::default(), draining: false },
                expires_at_millis: i64::MAX, utilization: 0.0, writer_append_capacity: None, placement_load: None,
            };
            records.members().create(&records.member_key(&pool, &node).unwrap(), &member).await.unwrap();
        }
        let view = SeatView::default();
        let hint = SeatHint { database, shard: ShardId(1), places: vec![PlacedRange::Prefixes { start: 10, end: Some(20) }],
            node: NodeId::new("previous"), seat_epoch: 1, destination: None };
        view.install(pool.clone(), vec![hint.clone()]);
        view.install(Pool::new("other"), vec![SeatHint { node: NodeId::new("wrong-pool"), seat_epoch: 9, ..hint }]);
        (CellRouter::new(registers, cell, Duration::ZERO, None, Arc::new(SystemEffects::new())), view, pool, database)
    }

    #[tokio::test]
    async fn a_wrong_hint_redirects_once_using_the_returned_placement() {
        let (router, seats, pool, database) = routed().await;
        let place = rtdb_value::cell::Cell::in_place(rtdb_value::id::Place::At(15u32.to_be_bytes()), 0);
        let placement = ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: 10u32.to_be_bytes(), end: Some(20u32.to_be_bytes()) }],
            shard: ShardId(1), epoch: 2, seat: Some("current".to_owned()),
        }, 1).unwrap();
        let mut attempts = Vec::new();
        let result = router.forward_by_hint(&seats, pool.as_str(), database.0.into(), place, |route| {
            assert_eq!(route.pool, pool);
            assert_eq!(route.database, database);
            let SeatDestination::Remote { member, seat } = route.destination else { panic!("expected a remote seat"); };
            attempts.push((member.record.node.clone(), seat.seat_epoch));
            ready(Ok(seat.check_placement(&member.record.node, place, &placement)))
        }).await.unwrap();
        assert!(matches!(result, SeatReply::Answered(())));
        assert_eq!(attempts, [(NodeId::new("previous"), 1), (NodeId::new("current"), 2)]);
    }

    #[test]
    fn a_node_holding_only_some_cells_of_a_place_answers_moved_for_the_others() {
        use rtdb_value::{cell::Cell, id::Place};
        let place = Place::At(15u32.to_be_bytes());
        let half = 15u64 << 32 | 0x8000_0000;
        let placed = |shard: u32, node: &str, start: u64, end: u64| ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }],
            shard: ShardId(shard), epoch: 1, seat: Some(node.to_owned()),
        };
        let placement = ShardPlacement::default()
            .fold_record(&placed(1, "node-a", 15 << 32, half), 1).unwrap()
            .fold_record(&placed(2, "node-b", half, 16 << 32), 2).unwrap();
        assert!(placement.is_split(place));
        let seat = ForwardedSeat { shard: ShardId(1), seat_epoch: 1 };
        let node = NodeId::new("node-a");
        assert!(matches!(seat.check_placement(&node, Cell::in_place(place, 0x7fff_ffff), &placement), SeatReply::Answered(())), "the lower half is this seat's");
        let SeatReply::Moved { placement: carried } = seat.check_placement(&node, Cell::in_place(place, 0x8000_0000), &placement) else {
            panic!("a cell of the same place that another shard holds answers Moved");
        };
        assert_eq!(carried.owner(Cell::in_place(place, u32::MAX)).shard, ShardId(2), "the redirect names the owner of the other half");
        assert!(matches!(seat.check_placement(&NodeId::new("node-b"), Cell::in_place(place, 0), &placement), SeatReply::Moved { .. }), "and a seat elsewhere is never admitted");
    }

    #[tokio::test]
    async fn a_second_moved_is_returned_and_a_transport_error_is_never_retried() {
        let (router, seats, pool, database) = routed().await;
        let place = rtdb_value::cell::Cell::in_place(rtdb_value::id::Place::At(15u32.to_be_bytes()), 0);
        let mut calls = 0;
        let result = router.forward_by_hint(&seats, pool.as_str(), database.0.into(), place, |route| {
            calls += 1;
            if calls == 2 { assert!(matches!(route.destination, SeatDestination::Home)); }
            ready(Ok(SeatReply::<()>::Moved { placement: Box::default() }))
        }).await.unwrap();
        assert!(matches!(result, SeatReply::Moved { .. }));
        assert_eq!(calls, 2);

        calls = 0;
        let result = router.forward_by_hint::<(), _, _>(&seats, pool.as_str(), database.0.into(), place, |_| {
            calls += 1;
            ready(Err(rtdb_value::error::Anomaly::from_code(crate::errors::ROUTE, "Connection lost")))
        }).await.unwrap_err();
        assert_eq!(result.code, crate::errors::ROUTE);
        assert_eq!(calls, 1);
    }
}
