//! Internal seat-intent journal. Placement under the home seat fence is authoritative.

use std::future::Future;

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_fold_persisted::history::{PlacedRange, ShardPlacement};
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::register::{CasOutcome, Db, Domain, NodeId, Pool, Register, RegisterKey, RegisterPrefix};
use rtdb_value::{cell::Cell, error::{Anomaly, Result}};
use serde::{Deserialize, Serialize};

use super::{ROUTE_READS, SCAN_PAGE};

/// A durable intent to seat a remote shard, keyed by home database, shard and seat epoch in its pool.
///
/// `places` names the cells the shard is to hold, whole places as `Prefixes` and a slice of a place as `Cells`
/// (SHARD-v2 R57 §2). A hint is recorded before the `Place` that gives the ranges, so until that `Place` folds, a giver's
/// hint still names every cell it holds (a superset of what it will), and a false `Moved` is never answered for a cell it
/// still owns: [`Self::matches_placement`] asks only that some hinted cell is still the shard's. A node answers `Moved` for a
/// cell of a place that it holds only part of, by the placement ([`ForwardedSeat::check_placement`] in `routing`). A `Cells`
/// hint read by a node that predates them fails closed: the variant is unknown to it, and its scan refuses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeatHint {
    pub database: Db,
    pub shard: ShardId,
    pub places: Vec<PlacedRange>,
    pub node: NodeId,
    pub seat_epoch: u64,
    /// A foreign receiver, mirrored in that pool’s journal before placement commits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination: Option<Pool>,
}

impl SeatHint {
    /// Whether the hinted ranges hold `cell`.
    pub fn covers(&self, cell: Cell) -> bool { self.places.iter().any(|range| range.holds(cell)) }

    /// Confirms the recorded seat and that it still owns some of the hinted cells. The hinted and the current ranges are
    /// compared as coalesced cell ranges, so a range written as prefixes and the same cells written as cells, or two
    /// adjacent ranges and the one they make, are the same.
    pub(crate) fn matches_placement(&self, placement: &ShardPlacement) -> bool {
        placement.epoch(self.shard) == Some(self.seat_epoch) && placement.is_seated(self.shard, self.node.as_str())
            && {
                let hinted = PlacedRange::coalesced(&self.places);
                PlacedRange::coalesced(&placement.ranges_of(self.shard)).iter().any(|current| hinted.iter().any(|hinted| current.overlaps(hinted)))
            }
    }

    fn validate(&self) -> Result<()> {
        if self.shard == ShardId::HOME || self.node.as_str().is_empty() || self.places.is_empty()
            || self.places.iter().any(|range| range.cells().is_none())
        {
            return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "A remote seat hint names a node, a non-home shard and nonempty cell ranges"));
        }
        Ok(())
    }
}

/// Passive access to the private seat records in each route partition.
#[derive(Clone)]
pub struct Routes {
    seats: Register<SeatHint>,
    domain_seats: Register<SeatHint>,
}

impl Routes {
    pub(crate) fn new(seats: Register<SeatHint>, domain_seats: Register<SeatHint>) -> Self { Self { seats, domain_seats } }

    fn key(&self, pool: &Pool, hint: &SeatHint) -> Result<RegisterKey> {
        self.seats.key(pool.as_str(), &[&hint.database.to_string(), &hint.shard.0.to_string(), &hint.seat_epoch.to_string()])
    }

    /// Appends the intent before the caller commits placement under the same seat epoch.
    /// An exact retry is idempotent and a different intent for the same epoch is a conflict.
    pub async fn record_seat_hint(&self, pool: &Pool, hint: &SeatHint) -> Result<()> {
        hint.validate()?;
        let key = self.key(pool, hint)?;
        Self::record(&self.seats, &key, hint).await
    }

    fn domain_key(&self, domain: &Domain, pool: &Pool, hint: &SeatHint) -> Result<RegisterKey> {
        self.domain_seats.key(domain.as_str(), &[pool.as_str(), &hint.database.to_string(), &hint.shard.0.to_string(), &hint.seat_epoch.to_string()])
    }

    /// Publishes an already recorded foreign intent to the receiving pool through the storage domain’s private journal.
    pub(crate) async fn mirror_seat_hint(&self, domain: &Domain, pool: &Pool, hint: &SeatHint) -> Result<()> {
        let key = self.domain_key(domain, pool, hint)?;
        Self::record(&self.domain_seats, &key, hint).await
    }

    async fn record(register: &Register<SeatHint>, key: &RegisterKey, hint: &SeatHint) -> Result<()> {
        match register.create(key, hint).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => match register.read(key).await? {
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

    pub(crate) async fn seat_intent(&self, home: &Pool, database: Db, shard: ShardId, epoch: u64) -> Result<Option<SeatHint>> {
        let key = self.seats.key(home.as_str(), &[&database.to_string(), &shard.0.to_string(), &epoch.to_string()])?;
        let Some(row) = self.seats.read(&key).await? else { return Ok(None) };
        row.value.validate()?;
        if key != self.key(home, &row.value)? {
            return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "A seat hint differs from its journal key"));
        }
        Ok(Some(row.value))
    }

    /// Reads the pool recorded by the exact seat epoch in home's journal.
    pub async fn seat_destination(&self, home: &Pool, database: Db, shard: ShardId, epoch: u64, node: &str) -> Result<Option<Pool>> {
        Ok(self.seat_intent(home, database, shard, epoch).await?
            .filter(|hint| hint.node.as_str() == node).and_then(|hint| hint.destination))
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

    pub(crate) async fn domain_seat_hints(&self, domain: &Domain, pool: &Pool) -> Result<Vec<SeatHint>> {
        let prefix = self.domain_seats.prefix(domain.as_str(), &[pool.as_str()])?;
        Self::scan_keys(&self.domain_seats, &prefix, SCAN_PAGE, |hint| self.domain_key(domain, pool, hint)).await
    }

    async fn scan(&self, pool: &Pool, limit: usize) -> Result<Vec<SeatHint>> {
        let prefix = self.seats.prefix(pool.as_str(), &[])?;
        Self::scan_keys(&self.seats, &prefix, limit, |hint| self.key(pool, hint)).await
    }

    async fn scan_keys(
        register: &Register<SeatHint>, prefix: &RegisterPrefix, limit: usize,
        key_for: impl Fn(&SeatHint) -> Result<RegisterKey> + Sync,
    ) -> Result<Vec<SeatHint>> {
        let mut hints = Vec::new();
        let mut continuation = None;
        loop {
            let (page, next) = register.scan_page(prefix, continuation.as_ref(), limit).await?;
            let key_for = &key_for;
            let mut rows = stream::iter(page).map(|key| async move {
                let Some(row) = register.read(&key).await? else { return Ok(None); };
                row.value.validate()?;
                if key != key_for(&row.value)? {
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

    pub(crate) async fn compact_domain_seat_hint(&self, domain: &Domain, pool: &Pool, hint: &SeatHint, placement: &ShardPlacement) -> Result<()> {
        if placement.epoch(hint.shard).is_some_and(|epoch| epoch > hint.seat_epoch) {
            let key = self.domain_key(domain, pool, hint)?;
            if let Some(observed) = self.domain_seats.read(&key).await? && observed.value == *hint {
                self.domain_seats.delete_tagged(&key, &observed.tag).await?;
            }
        }
        Ok(())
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
    use rtdb_store::register::RegisterStore;

    use super::*;
    use crate::records::{ControlRecords, RouteChanges, RoutePosition};

    fn hint(shard: u32, node: &str, seat_epoch: u64) -> SeatHint {
        SeatHint { database: Db(uuid::Uuid::from_u128(1)), shard: ShardId(shard), seat_epoch, node: NodeId::new(node),
            places: vec![PlacedRange::Prefixes { start: 10, end: Some(20) }], destination: None }
    }

    fn cell(prefix: u32, coordinate: u32) -> rtdb_value::cell::Cell { rtdb_value::cell::Cell::in_place(rtdb_value::id::Place::At(prefix.to_be_bytes()), coordinate) }

    #[test]
    fn a_hint_covers_the_cells_of_its_ranges_and_a_slice_of_a_place_covers_only_its_own_cells() {
        let whole = hint(1, "node-a", 1);
        assert!(whole.covers(cell(10, 0)) && whole.covers(cell(19, u32::MAX)));
        assert!(!whole.covers(cell(20, 0)) && !whole.covers(rtdb_value::cell::Cell::Home));
        let slice = SeatHint { places: vec![PlacedRange::Cells { start: 10 << 32 | 0x8000_0000, end: Some(11 << 32) }], ..whole };
        assert!(!slice.covers(cell(10, 0x7fff_ffff)), "a node holding the upper half of a place answers for the lower half's cells by Moved");
        assert!(slice.covers(cell(10, 0x8000_0000)) && slice.covers(cell(10, u32::MAX)));
        assert!(!slice.covers(cell(11, 0)));
    }

    #[test]
    fn hints_compare_as_coalesced_ranges_and_a_givers_superset_hint_matches_until_its_place_folds() {
        let newer = hint(1, "node-b", 2);
        let placed = |range: PlaceRange| ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: vec![range], shard: newer.shard, seat: Some(newer.node.to_string()), epoch: newer.seat_epoch,
        }, 1).unwrap();
        // The hint names prefixes [10, 20); the placement holds the same cells written as two adjacent cell ranges.
        let split = placed(PlaceRange::Cells { start: (10u64 << 32).to_be_bytes(), end: Some((15u64 << 32 | 7).to_be_bytes()) })
            .fold_record(&ShardRecord::Place {
                places: vec![PlaceRange::Cells { start: (15u64 << 32 | 7).to_be_bytes(), end: Some((20u64 << 32).to_be_bytes()) }],
                shard: newer.shard, seat: None, epoch: newer.seat_epoch,
            }, 2).unwrap();
        assert!(newer.matches_placement(&split), "the same cells under another spelling still match");
        // The giver's hint, recorded before the Place that gives away the upper half, still names every cell it holds.
        let giver = placed(PlaceRange::Cells { start: (10u64 << 32).to_be_bytes(), end: Some((14u64 << 32).to_be_bytes()) });
        assert!(newer.matches_placement(&giver), "a superset hint is not a false Moved: some hinted cell is still the shard's");
        let disjoint = SeatHint { places: vec![PlacedRange::Cells { start: 14 << 32, end: Some(20 << 32) }], ..newer.clone() };
        assert!(!disjoint.matches_placement(&giver), "a hint naming none of the shard's cells does not match");
        assert!(SeatHint { places: vec![PlacedRange::Cells { start: 5, end: Some(5) }], ..newer.clone() }.validate().is_err(), "an empty cell range is no hint");
    }

    #[tokio::test]
    async fn seat_intents_are_paged_idempotent_and_private_to_the_pool_partition() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let routes = records.seat_routes();
        let cell = rtdb_store::register::Cell::new("cell");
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
