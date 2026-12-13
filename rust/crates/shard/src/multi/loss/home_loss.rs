//! The plan of a declared loss of home of a database of shards (SHARD-v2 R60 §2 "Home lost: successor D′", H1–H5, §5 P1, §6 RV2,
//! seam S5): what the successor `D′`, born at one shard, continues, read from home's durable root alone.
//!
//! - **The cut (§1).** `C = min(f_H, f_s of each other lost owner)`, then RC6 (`batch_at(t(C+1) − 1µs)`, the identity under strict
//!   times), which the caller supplies since it reads batch times. A shard whose stream never left home's log (stage 1) is lost with
//!   home, at the frontier of the root home lists for it.
//! - **The survivors (H2).** Every owner whose stream lives in a database of its own and that is not lost: each gets a transient seat
//!   that fences its orphaned writer, runs X6 and flushes to `C`. So does a giver merged above `C` (R60 P1 §4): its database is
//!   retired but not disposed of (P2′, [`crate::Sharded::collect_own_databases`]), and it holds its moved cells at `C`.
//! - **The birth at `u = C` (R60 P1 §4).** The listings are home's durable image and every owner's root at `C`, each read at the
//!   cells it held at `C` ([`successor_listings`]); the head is composed as a fork's at `u = C` ([`successor_head`]): kept counts as
//!   of `C` with the holder filter at `C` (K-b), refused `rtdb.shard/carry-unversioned` below a pre-K2 replace carry (K-c).
//! - **`P*` (P1).** The ranges each shard other than home held at `C`, from the placement map in home's durable root
//!   ([`ShardPlacement::cells_of_at`]). The map's trail of `Place` steps is not persisted, so a map restored from a root answers cuts
//!   from its own version on: a `Place` in `(C, f_H]` refuses `rtdb.shard/placement-trimmed` (the conservative reading, until the
//!   trail is persisted with the root).
//! - **The retired owners (H5).** Every database a `Prepare` of `D` created (`database_of(home, shard, version)`): the streams, the
//!   prepared and the retired databases home's durable map names, and those the `Prepare` records past the checkpoint name. Each ends
//!   as a retired owner of `D`, disposed only once `D′` materialized its fork ancestry and every carried R62 hold passed `C` or lapsed.
//! - **`F′` (RV2).** `D′`'s first version: above the version ceiling `D`'s ended head carries and above every version a surviving
//!   stream holds, so no version is reused.
//! - **Carried holds (§3).** An R62 cursor hold of `D` clamps `D′`'s floor: a cursor at or below `C` continues, one in `(C, F′)` is
//!   refused `feed-restored`.
//!
//! Nothing here runs at N = 1: a database of one shard has no placement, and its declared loss is today's.

use crate::shard_placement::ShardPlacement;
use crate::write::placement::PlacementFold;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) mod disposal;
mod successor;
pub(crate) use successor::{compose as compose_successor, require_unplaced_since};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{catalog::ShardRoot, history::{PlacedRange}};
use rtdb_value::{coord::{Lsn, Version}, error::{Anomaly, Result}};
use uuid::Uuid;

/// An owner of the lost database that survives home's loss (H2): its stream's database and the epoch its placement names, and for a
/// giver merged above the cut the version of its merge's `Place`: its database is retired, kept seatable by P2′, and the transient
/// seat flushes it to `C` all the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Survivor {
    pub shard: ShardId,
    pub database: Uuid,
    pub epoch: Option<u64>,
    pub merged: Option<Version>,
}

/// Where a cursor hold of the lost database stands against its successor (SHARD-v2 R60 §3, R62).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CarriedHold {
    /// At or below `C`: the cursor continues on `D′`, and the hold clamps `D′`'s floor.
    Continues,
    /// In `(C, F′)`: the versions it read were undone; the cursor is refused `feed-restored`.
    Restored,
}

/// The plan of `D′` (H1–H5), from home's durable root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HomeLossPlan {
    /// `C`, after RC6.
    pub cut: Version,
    /// The owners with a database of their own that are not lost, in shard order.
    pub survivors: Vec<Survivor>,
    /// `P*`: the ranges each shard other than home held at `C`. Home holds the rest.
    pub placed: BTreeMap<ShardId, Vec<PlacedRange>>,
    /// Every database a `Prepare` of the lost database created (H5).
    pub retired: BTreeSet<Uuid>,
}

impl HomeLossPlan {
    /// The plan of the successor of home, lost with its durable root at frontier `home_frontier`, whose map is `placement` and whose
    /// catalog lists `listed`. `lost` names every other owner declared lost with the frontier of its durable point; `prepared_past`
    /// names the databases the `Prepare` records past the checkpoint created; `snap` is RC6 over the lost database's batch times.
    /// Refused `rtdb.shard/topology-invalid` for a placement that names no shard (N = 1 has no home loss plan), and
    /// `rtdb.shard/placement-trimmed` when a `Place` lies between `C` and the map's version.
    pub fn of(
        placement: &ShardPlacement, listed: &[ShardRoot], home_frontier: Version, lost: &BTreeMap<ShardId, Version>,
        prepared_past: &[(ShardId, Uuid)], snap: impl FnOnce(Version) -> Result<Version>,
    ) -> Result<Self> {
        if placement.is_absent() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A database of one shard has no home-loss plan; its declared loss is the N = 1 one"));
        }
        let own: BTreeMap<ShardId, Uuid> = placement.own_streams().map(|(shard, stream)| (shard, stream.database())).collect();
        let listed_frontier = |shard: ShardId| listed.iter().filter(|root| root.shard == shard).map(|root| root.frontier).max();
        // A shard whose stream is home's log (stage 1) is lost with it: only the root home lists for it survives.
        let with_home = placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !own.contains_key(shard) && !placement.ranges_of(*shard).is_empty())
            .map(|shard| listed_frontier(shard).unwrap_or(Version(0)));
        let bound = lost.iter().filter(|(shard, _)| **shard != ShardId::HOME).map(|(_, frontier)| *frontier)
            .chain(with_home)
            .fold(home_frontier, Version::min);
        let cut = snap(bound)?;
        if cut > bound {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "RC6 never raises the cut"));
        }
        let current = own.iter().filter(|(shard, _)| !lost.contains_key(shard))
            .map(|(&shard, &database)| Survivor { shard, database, epoch: placement.epoch(shard), merged: None });
        // A giver merged above `C` held its moved cells at `C` (R60 P1 §4): P2′ kept its database, which gets a transient seat too.
        let merged_above = placement.merged_streams()
            .filter(|(database, merged)| merged.held_at(cut.0) && !own.values().any(|current| current == database))
            .map(|(database, merged)| Survivor {
                shard: merged.shard(), database, epoch: placement.epoch(merged.shard()), merged: Some(Version(merged.place())),
            });
        let survivors = current.chain(merged_above).collect();
        Ok(Self { cut, survivors, placed: placed_at(placement, cut)?, retired: retired_owners(placement, prepared_past) })
    }

    /// `F′` (RV2) lies above the ceiling, the inherited version frontier, and the child's birth coordinate.
    pub fn first_version(&self, ceiling: Option<Version>, inherited: Version, checkpoint: Lsn) -> Result<Version> {
        let above = ceiling.unwrap_or_default().max(inherited).max(self.cut)
            .max(crate::multi::fork::child_birth_version(checkpoint));
        above.0.checked_add(1).map(Version).ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
            "The lost database issued the last version of the line; no successor version is left"))
    }

    /// Where a cursor hold of `D` at `position` stands on `D′`, whose first version is `first` (R62, §3).
    pub fn carried_hold(&self, position: Version, first: Version) -> CarriedHold {
        if position <= self.cut || position >= first { CarriedHold::Continues } else { CarriedHold::Restored }
    }

    /// The owners that may have had a write in the undone interval `(C, …]` (S7): home, whose tail past its durable root is lost,
    /// and each owner whose surviving stream holds a frame above `C`, as `highest` names its highest version.
    pub fn undone_owners(&self, highest: &BTreeMap<ShardId, Version>) -> Vec<ShardId> {
        std::iter::once(ShardId::HOME)
            .chain(highest.iter().filter(|(_, version)| **version > self.cut).map(|(shard, _)| *shard))
            .collect::<BTreeSet<_>>().into_iter().collect()
    }
}

/// The listings of D′ at `u = cut` other than home's durable image (SHARD-v2 R60 P1 §4): every shard other than home that held a cell at
/// `cut`, with the newest of `roots` (each with the database it lies in) of the database that held the shard's stream at `cut`
/// ([`ShardPlacement::database_at`]: a giver merged above `cut` is its retired database) whose frontier reaches `cut`, installed
/// through `home`, and its cells at `cut` as its share. Refused `rtdb.shard/fork-unflushed` where such an owner lists no root at or
/// above `cut`: H2 flushes every survivor to `C`, and a lost owner's `f_s` is at or above it.
pub fn successor_listings(
    roots: &[rtdb_writer::runtime::SuccessorOwner], placement: &ShardPlacement, cut: Version,
) -> Result<Vec<crate::OwnerListing>> {
    // `u = C`: each owner's share is the cells it held at the birth's one version.
    let u = cut;
    let mut listings = Vec::new();
    for shard in placement.shards().filter(|&shard| shard != ShardId::HOME) {
        let share = rtdb_value::cell::CellMask::of(placement.cells_of_at(shard, u.0)?);
        if share.is_empty() {
            continue;
        }
        let database = placement.database_at(shard, cut.0);
        let owner = roots.iter()
            .filter(|owner| Some(owner.database) == database && owner.root.shard == shard && owner.root.frontier >= cut)
            .max_by_key(|owner| (owner.root.frontier, owner.root.through))
            .ok_or_else(|| Anomaly::from_code(crate::errors::FORK_UNFLUSHED,
                format!("Shard {} lists no root at or above the successor's cut; flush it under its transient seat", shard.0)))?;
        listings.push(crate::OwnerListing { shard, root: owner.root.clone(), head: owner.head.clone(), share });
    }
    Ok(listings)
}

/// The `Place` versions of `placement`'s trail that handed `shard` cells, home's merges included (SHARD-v2 R60 P1 K-c): every
/// version at which `shard` may have taken a replace carry. A superset of its replace carries, so the refusal it feeds is
/// conservative.
pub fn carry_places(placement: &ShardPlacement, shard: ShardId) -> Vec<Version> {
    placement.changes(0, u64::MAX).into_iter().filter(|change| change.to.shard == shard).map(|change| Version(change.version)).collect()
}

/// Refuses D′ at `cut` (SHARD-v2 R60 P1 K-c) where a listing, home's durable image `home` or an owner of `listings`, took a replace
/// carry above `cut` before its first carry under K2: that carry overwrote the listing's partial as of `cut`. Refused
/// `rtdb.shard/carry-unversioned`, naming the `Place`.
pub fn require_versioned_listings(
    home: &rtdb_fold_persisted::history::DbHead, listings: &[(ShardId, &rtdb_fold_persisted::history::DbHead)], placement: &ShardPlacement,
    cut: Version,
) -> Result<()> {
    home.require_versioned_carries(cut, carry_places(placement, ShardId::HOME))?;
    for (shard, meta) in listings {
        meta.require_versioned_carries(cut, carry_places(placement, *shard))?;
    }
    Ok(())
}

/// D′'s head at birth (SHARD-v2 R60 P1 §4, `u = C`, S5): K-c first ([`require_versioned_listings`]), then home's durable image composed
/// with every listing of [`successor_listings`] at its share ([`crate::child_catalog`]), and the head built at `u = C`
/// ([`crate::birth_head_at`]): the cut's cap at the root, kept counts as of `C` with the holder filter at `C`, grouped carries and
/// purge frontiers per listing.
#[allow(clippy::too_many_arguments)]
pub async fn successor_head(
    home: &rtdb_fold_persisted::head::HeadState, listings: &[crate::OwnerListing], placement: &ShardPlacement,
    locator: &rtdb_tx::typed::placer::Locator, point: crate::BirthPoint, child: Uuid, limits: rtdb_fold_persisted::meta::HeadLimits,
) -> Result<rtdb_fold_persisted::head::HeadState> {
    let cut = point.cut.basis.version();
    let metas: Vec<(ShardId, &rtdb_fold_persisted::history::DbHead)> = listings.iter().map(|listing| (listing.shard, listing.head.meta.as_ref())).collect();
    require_versioned_listings(&home.meta, &metas, placement, cut)?;
    let composed = crate::child_catalog(home.catalog(), listings, rtdb_fold_persisted::catalog::database_id(child), point.at).await?;
    let head = crate::birth_head_at(home, listings, composed, placement, locator, point, child, limits, cut)?;
    crate::multi::fork::admit_placed_birth(head)
}

/// `P*` at `cut` (R60 P1): the ranges each shard other than home held then, from the `Place` records `placement` folded.
fn placed_at(placement: &ShardPlacement, cut: Version) -> Result<BTreeMap<ShardId, Vec<PlacedRange>>> {
    let mut placed = BTreeMap::new();
    for shard in placement.shards().filter(|shard| *shard != ShardId::HOME) {
        let ranges: Vec<PlacedRange> = placement.cells_of_at(shard, cut.0)?.into_iter()
            .map(|cells| PlacedRange::of_cells(cells.start, cells.end.map_or(1u128 << 64, u128::from)))
            .collect();
        if !ranges.is_empty() {
            placed.insert(shard, ranges);
        }
    }
    Ok(placed)
}

/// Every database a `Prepare` of the lost database created (H5): the streams, the prepared and the retired databases its durable
/// map names, and `prepared_past`, those of the `Prepare` records past its checkpoint.
fn retired_owners(placement: &ShardPlacement, prepared_past: &[(ShardId, Uuid)]) -> BTreeSet<Uuid> {
    let owners = placement.owner_databases();
    owners.current.into_iter()
        .chain(owners.retired)
        .chain(placement.prepared().map(|(_, stream)| stream.database()))
        .chain(prepared_past.iter().map(|(_, database)| *database))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;

    // Guessed fixtures (unrun): databases `A` (shard 1) and `B` (shard 2) prepared and streamed, shard 1 given cells
    // `[100, 200)` at 10 and shard 2 `[200, 300)` at 20; `extra` places `[150, 200)` back with home at 35.
    const A: Uuid = Uuid::from_u128(0xa);
    const B: Uuid = Uuid::from_u128(0xb);

    fn place(start: u64, end: u64, shard: u32) -> ShardRecord {
        ShardRecord::Place { places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }], shard: ShardId(shard), epoch: 1, seat: None }
    }

    fn placement(extra: bool) -> ShardPlacement {
        let mut map = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 }, 1).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: A }, 2).unwrap()
            .fold_record(&place(100, 200, 1), 10).unwrap()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(2), database: B, capacity: 16 }, 11).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(2), database: B }, 12).unwrap()
            .fold_record(&place(200, 300, 2), 20).unwrap();
        if extra {
            map = map.fold_record(&place(150, 200, 0), 35).unwrap();
        }
        map
    }

    fn identity(cut: Version) -> Result<Version> { Ok(cut) }

    #[test]
    fn a_home_loss_cuts_at_the_lowest_lost_frontier_and_seats_each_survivor() {
        let lost = BTreeMap::from([(ShardId(2), Version(30))]);
        let plan = HomeLossPlan::of(&placement(false), &[], Version(40), &lost, &[], identity).unwrap();
        assert_eq!(plan.cut, Version(30), "C = min(f_H, f_s of each other lost owner)");
        assert_eq!(plan.survivors, vec![Survivor { shard: ShardId(1), database: A, epoch: Some(1), merged: None }]);
        assert_eq!(plan.placed.keys().copied().collect::<Vec<_>>(), vec![ShardId(1), ShardId(2)], "P* names every shard holding cells at C");
        let alone = HomeLossPlan::of(&placement(false), &[], Version(40), &BTreeMap::new(), &[], identity).unwrap();
        assert_eq!(alone.cut, Version(40), "with home alone lost, C = f_H");
        assert_eq!(alone.survivors.len(), 2);
    }

    #[test]
    fn rc6_snaps_the_cut_down_and_never_up() {
        let plan = HomeLossPlan::of(&placement(false), &[], Version(40), &BTreeMap::new(), &[], |cut| Ok(Version(cut.0 - 2))).unwrap();
        assert_eq!(plan.cut, Version(38));
        let raised = HomeLossPlan::of(&placement(false), &[], Version(40), &BTreeMap::new(), &[], |cut| Ok(Version(cut.0 + 1)));
        assert_eq!(raised.unwrap_err().code, crate::errors::TOPOLOGY_INVALID);
    }

    #[test]
    fn p_star_is_the_placement_at_the_cut_not_at_home_s_frontier() {
        let lost = BTreeMap::from([(ShardId(2), Version(30))]);
        let plan = HomeLossPlan::of(&placement(true), &[], Version(40), &lost, &[], identity).unwrap();
        assert_eq!(plan.placed[&ShardId(1)], vec![PlacedRange::of_cells(100, 200)], "at C = 30 shard 1 still held [100, 200)");
        let at_home = HomeLossPlan::of(&placement(true), &[], Version(40), &BTreeMap::new(), &[], identity).unwrap();
        assert_eq!(at_home.placed[&ShardId(1)], vec![PlacedRange::of_cells(100, 150)], "at C = f_H the map's own placement");
    }

    #[test]
    fn a_map_restored_from_a_root_refuses_a_cut_below_its_newest_place() {
        let restored: ShardPlacement = serde_json::from_slice(&serde_json::to_vec(&placement(true)).unwrap()).unwrap();
        let lost = BTreeMap::from([(ShardId(2), Version(30))]);
        let refused = HomeLossPlan::of(&restored, &[], Version(40), &lost, &[], identity).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::PLACEMENT_TRIMMED);
        assert!(HomeLossPlan::of(&restored, &[], Version(40), &BTreeMap::new(), &[], identity).is_ok(), "C = f_H reads the map itself");
    }

    #[test]
    fn the_successor_s_first_version_is_above_the_ceiling_and_every_surviving_stream() {
        let plan = HomeLossPlan::of(&placement(false), &[], Version(40), &BTreeMap::new(), &[], identity).unwrap();
        assert_eq!(plan.first_version(Some(Version(1 << 32)), Version(50), Lsn(0)).unwrap(), Version((1 << 32) + 1));
        assert_eq!(plan.first_version(Some(Version(10)), Version(50), Lsn(0)).unwrap(), Version(51));
        assert_eq!(plan.first_version(None, Version(0), Lsn(0)).unwrap(), Version(41), "never at or below C");
        assert_eq!(plan.first_version(Some(Version(u64::MAX)), Version(0), Lsn(0)).unwrap_err().code, crate::errors::TOPOLOGY_INVALID);
    }

    #[test]
    fn every_database_a_prepare_created_is_retired() {
        let late = Uuid::from_u128(0xc);
        let prepared_only = placement(false).fold_record(&ShardRecord::Prepare { shard: ShardId(3), database: Uuid::from_u128(0xd), capacity: 16 }, 36).unwrap();
        let plan = HomeLossPlan::of(&prepared_only, &[], Version(40), &BTreeMap::new(), &[(ShardId(4), late)], identity).unwrap();
        assert_eq!(plan.retired, BTreeSet::from([A, B, Uuid::from_u128(0xd), late]),
            "the streams, the prepared and those of the Prepare records past the checkpoint");
    }

    #[test]
    fn a_carried_hold_continues_at_or_below_the_cut_and_meets_the_marker_above_it() {
        let lost = BTreeMap::from([(ShardId(2), Version(30))]);
        let plan = HomeLossPlan::of(&placement(false), &[], Version(40), &lost, &[], identity).unwrap();
        let first = Version(51);
        assert_eq!(plan.carried_hold(Version(30), first), CarriedHold::Continues);
        assert_eq!(plan.carried_hold(Version(31), first), CarriedHold::Restored);
        assert_eq!(plan.carried_hold(Version(50), first), CarriedHold::Restored);
        let highest = BTreeMap::from([(ShardId(1), Version(44)), (ShardId(2), Version(30))]);
        assert_eq!(plan.undone_owners(&highest), vec![ShardId::HOME, ShardId(1)]);
    }

    /// SHARD-v2 R60 P1 §4, §11 "D′ with a giver merged above C" (unrun; guessed fixture: shard 2 merges back into home at 35, its
    /// `Stream{-> nil}` at 36): a giver merged above `C` is a survivor on its retired database, with its merge named, so H2 gives it
    /// a transient seat; a giver merged at or below `C` holds nothing at `C` and is none.
    #[test]
    fn a_giver_merged_above_the_cut_is_a_transient_survivor_on_its_retired_database() {
        let merged = placement(false)
            .fold_record(&place(200, 300, 0), 35).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(2), database: Uuid::nil() }, 36).unwrap();
        let plan = HomeLossPlan::of(&merged, &[], Version(30), &BTreeMap::new(), &[], identity).unwrap();
        assert!(plan.survivors.contains(&Survivor { shard: ShardId(2), database: B, epoch: Some(1), merged: Some(Version(35)) }),
            "the giver held [200, 300) at C = 30 and is seated on its retired database");
        assert_eq!(plan.placed[&ShardId(2)], vec![PlacedRange::of_cells(200, 300)], "P* names its cells at C");
        let after = HomeLossPlan::of(&merged, &[], Version(40), &BTreeMap::new(), &[], identity).unwrap();
        assert!(after.survivors.iter().all(|survivor| survivor.merged.is_none()), "merged at or below C: home holds its cells at C");
        assert_eq!(merged.database_at(ShardId(2), 30), Some(B), "the listing of shard 2 at C is its retired database's root");
    }

    /// SHARD-v2 R60 P1 K-c, §11 "D′ below a pre-K2 replace carry is refused" (unrun): a listing that took a carry at a `Place` above
    /// `C` before its first versioned carry is refused `rtdb.shard/carry-unversioned`; at or above that `Place`, it is not.
    #[test]
    fn a_successor_below_an_unversioned_carry_is_refused() {
        let map = placement(false);
        assert_eq!(carry_places(&map, ShardId(2)), vec![Version(20)]);
        let genesis = rtdb_fold_persisted::history::DbHead::genesis([1; 16]);
        let refused = require_versioned_listings(&genesis, &[(ShardId(2), &genesis)], &map, Version(15)).unwrap_err();
        assert_eq!(refused.code.name, "rtdb.shard/carry-unversioned", "the Place at 20 lies above C = 15 with no versioned carry since");
        assert!(require_versioned_listings(&genesis, &[(ShardId(2), &genesis)], &map, Version(20)).is_ok(), "C at the Place is exact");
    }

    #[test]
    fn a_database_of_one_shard_has_no_home_loss_plan() {
        let refused = HomeLossPlan::of(&ShardPlacement::default(), &[], Version(40), &BTreeMap::new(), &[], identity).unwrap_err();
        assert_eq!(refused.code, crate::errors::TOPOLOGY_INVALID);
    }
}
