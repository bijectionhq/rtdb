//! Internal seat-intent journal. Placement under the home seat fence is authoritative.

use std::future::Future;

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_fold_persisted::history::{PlacedRange, ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::{CasOutcome, Db, NodeId, Pool, Register, RegisterKey};
use rtdb_value::{error::{Anomaly, Result}, id::Place};
use serde::{Deserialize, Serialize};

use super::{ROUTE_READS, SCAN_PAGE};

/// A durable intent to seat a remote shard, keyed by home database, shard and seat epoch in its pool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeatHint {
    pub database: Db,
    pub shard: ShardId,
    pub places: Vec<PlacedRange>,
    pub node: NodeId,
    pub seat_epoch: u64,
}

impl SeatHint {
    pub fn covers(&self, place: Place) -> bool { self.places.iter().any(|range| range.holds(place)) }

    /// Confirms the recorded seat and that it still owns some of the hinted range.
    pub(crate) fn matches_placement(&self, placement: &ShardPlacement) -> bool {
        placement.epoch(self.shard) == Some(self.seat_epoch) && placement.is_seated(self.shard, self.node.as_str())
            && placement.ranges_of(self.shard).iter().any(|current| self.places.iter().any(|hinted| overlaps(current, hinted)))
    }

    fn validate(&self) -> Result<()> {
        if self.shard == ShardId::HOME || self.node.as_str().is_empty() || self.places.is_empty()
            || self.places.iter().any(|range| match range {
                PlacedRange::Home => true,
                PlacedRange::Prefixes { start, end } => end.is_some_and(|end| end <= *start),
            })
        {
            return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "A remote seat hint names a node, a non-home shard and nonempty prefix ranges"));
        }
        Ok(())
    }
}

fn overlaps(left: &PlacedRange, right: &PlacedRange) -> bool {
    match (left, right) {
        (PlacedRange::Prefixes { start, end }, PlacedRange::Prefixes { start: other, end: other_end }) =>
            end.is_none_or(|end| *other < end) && other_end.is_none_or(|end| *start < end),
        _ => false,
    }
}

/// Passive access to the private seat records in each route partition.
#[derive(Clone)]
pub struct Routes {
    seats: Register<SeatHint>,
}

impl Routes {
    pub(crate) fn new(seats: Register<SeatHint>) -> Self { Self { seats } }

    fn key(&self, pool: &Pool, hint: &SeatHint) -> Result<RegisterKey> {
        self.seats.key(pool.as_str(), &[&hint.database.to_string(), &hint.shard.0.to_string(), &hint.seat_epoch.to_string()])
    }

    /// Appends the intent before the caller commits placement under the same seat epoch.
    /// An exact retry is idempotent and a different intent for the same epoch is a conflict.
    pub async fn record_seat_hint(&self, pool: &Pool, hint: &SeatHint) -> Result<()> {
        hint.validate()?;
        let key = self.key(pool, hint)?;
        match self.seats.create(&key, hint).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => match self.seats.read(&key).await? {
                Some(existing) if existing.value == *hint => Ok(()),
                _ => Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, "The shard seat epoch already has another intent")),
            },
        }
    }

    /// Commits the desk's already-admitted placement plan only after its exact remote intent is durable.
    /// The desk holds the home placement fence across both operations.
    pub async fn commit_seat_placement<'hint, T, Commit, Committed>(
        &self, pool: &Pool, hint: &'hint SeatHint, commit: Commit,
    ) -> Result<T>
    where
        Commit: FnOnce(&'hint SeatHint) -> Committed,
        Committed: Future<Output = Result<T>>,
    {
        self.record_seat_hint(pool, hint).await?;
        commit(hint).await
    }

    /// Lists the node's intents across the supplied pool partitions, scanning in bounded provider pages.
    /// The caller checks the returned intents against authoritative placement before using a seat.
    pub async fn seat_hints_for_node(&self, node: &NodeId, pools: &[Pool]) -> Result<Vec<(Pool, SeatHint)>> {
        let mut hints = Vec::new();
        for pool in pools {
            hints.extend(self.scan(pool, SCAN_PAGE).await?.into_iter()
                .filter(|hint| &hint.node == node)
                .map(|hint| (pool.clone(), hint)));
        }
        Ok(hints)
    }

    pub(crate) async fn seat_hints_in_pool(&self, pool: &Pool) -> Result<Vec<SeatHint>> {
        self.scan(pool, SCAN_PAGE).await
    }

    async fn scan(&self, pool: &Pool, limit: usize) -> Result<Vec<SeatHint>> {
        let prefix = self.seats.prefix(pool.as_str(), &[])?;
        let mut hints = Vec::new();
        let mut continuation = None;
        loop {
            let (page, next) = self.seats.scan_page(&prefix, continuation.as_ref(), limit).await?;
            let mut rows = stream::iter(page).map(|key| async move {
                let Some(row) = self.seats.read(&key).await? else { return Ok(None); };
                row.value.validate()?;
                if key != self.key(pool, &row.value)? {
                    return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "A seat hint differs from its journal key"));
                }
                Ok(Some(row.value))
            }).buffer_unordered(ROUTE_READS);
            while let Some(row) = rows.try_next().await? {
                hints.extend(row);
            }
            let Some(next) = next else { break; };
            if continuation.as_ref() == Some(&next) {
                return Err(super::unavailable("The seat journal scan repeated its continuation"));
            }
            continuation = Some(next);
        }
        Ok(hints)
    }

    /// Removes an exact observation once home's placement fences the hint's epoch.
    pub(crate) async fn compact_seat_hint(&self, pool: &Pool, hint: &SeatHint, placement: &ShardPlacement) -> Result<()> {
        if placement.epoch(hint.shard).is_some_and(|epoch| epoch > hint.seat_epoch) {
            let key = self.key(pool, hint)?;
            if let Some(observed) = self.seats.read(&key).await? && observed.value == *hint {
                self.seats.delete_tagged(&key, &observed.tag).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_store::register::{Cell, RegisterStore};

    use super::*;
    use crate::records::{ControlRecords, RouteChanges, RoutePosition};

    fn hint(shard: u32, node: &str, seat_epoch: u64) -> SeatHint {
        SeatHint { database: Db(uuid::Uuid::from_u128(1)), shard: ShardId(shard), seat_epoch, node: NodeId::new(node),
            places: vec![PlacedRange::Prefixes { start: 10, end: Some(20) }] }
    }

    #[tokio::test]
    async fn seat_intents_are_paged_idempotent_and_private_to_the_pool_partition() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let routes = records.seat_routes();
        let cell = Cell::new("cell");
        let pool = Pool::new("one");
        let elsewhere = Pool::new("two");
        let first = hint(1, "node-a", 1);
        let second = hint(2, "node-b", 1);
        routes.record_seat_hint(&pool, &first).await.unwrap();
        routes.record_seat_hint(&pool, &first).await.unwrap();
        routes.record_seat_hint(&pool, &second).await.unwrap();
        routes.record_seat_hint(&elsewhere, &first).await.unwrap();
        let conflict = routes.record_seat_hint(&pool, &hint(1, "node-b", 1)).await.unwrap_err();
        assert_eq!(conflict.code, crate::errors::LIFECYCLE_CONFLICT);
        assert_eq!(routes.scan(&pool, 1).await.unwrap(), [first.clone(), second]);
        assert_eq!(routes.seat_hints_for_node(&first.node, std::slice::from_ref(&pool)).await.unwrap(), [(pool.clone(), first)]);
        assert_eq!(records.route_changes(&cell, &pool, RoutePosition::ORIGIN, 10).await.unwrap(), RouteChanges::Page(vec![]));
        assert!(records.route_snapshot(&cell, &pool, None, 10).await.unwrap().routes.is_empty());
    }

    #[tokio::test]
    async fn an_orphan_survives_until_placement_proves_a_newer_epoch() {
        let routes = ControlRecords::on(RegisterStore::in_memory()).seat_routes();
        let pool = Pool::new("one");
        let orphan = hint(1, "node-a", 1);
        routes.record_seat_hint(&pool, &orphan).await.unwrap();
        let placement = ShardPlacement::default();
        routes.compact_seat_hint(&pool, &orphan, &placement).await.unwrap();
        assert_eq!(routes.seat_hints_in_pool(&pool).await.unwrap(), [orphan.clone()]);
        let newer = hint(1, "node-b", 2);
        routes.record_seat_hint(&pool, &newer).await.unwrap();
        let placement = placement.fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: 10u32.to_be_bytes(), end: Some(20u32.to_be_bytes()) }],
            shard: newer.shard, seat: Some(newer.node.to_string()), epoch: newer.seat_epoch,
        }, 1).unwrap();
        assert!(!orphan.matches_placement(&placement));
        assert!(newer.matches_placement(&placement));
        let unrelated = SeatHint { places: vec![PlacedRange::Prefixes { start: 20, end: None }], ..newer.clone() };
        assert!(!unrelated.matches_placement(&placement));
        routes.compact_seat_hint(&pool, &orphan, &placement).await.unwrap();
        assert_eq!(routes.seat_hints_in_pool(&pool).await.unwrap(), [newer]);
    }

    #[tokio::test]
    async fn a_seat_act_commits_placement_after_its_intent_is_durable() {
        let routes = ControlRecords::on(RegisterStore::in_memory()).seat_routes();
        let pool = Pool::new("one");
        let proposed = hint(1, "node-a", 1);
        let (reader, partition) = (&routes, &pool);
        let committed = routes.commit_seat_placement(&pool, &proposed, |admitted| async move {
            let listed = reader.seat_hints_for_node(&admitted.node, std::slice::from_ref(partition)).await?;
            assert_eq!(listed, [(partition.clone(), admitted.clone())]);
            Ok(admitted.seat_epoch)
        }).await.unwrap();
        assert_eq!(committed, 1);

        let conflicting = hint(1, "node-b", 1);
        let refused: Result<()> = routes.commit_seat_placement(&pool, &conflicting, |_| async {
            panic!("a conflicting intent must prevent placement");
        }).await;
        assert_eq!(refused.unwrap_err().code, crate::errors::LIFECYCLE_CONFLICT);
    }
}
