//! The plan of a declared loss of home of a database of shards (SHARD-v2 R60 §2 "Home lost: successor D′", H1–H5, §5 P1, §6 RV2,
//! seam S5): what the successor `D′`, born at one shard, continues, read from home's durable root alone.
//!
//! - **The cut (§1).** `C = min(f_H, f_s of each other lost owner)`, then RC6 (`batch_at(t(C+1) − 1µs)`, the identity under strict
//!   times), which the caller supplies since it reads batch times. A shard whose stream never left home's log (stage 1) is lost with
//!   home, at the frontier of the root home lists for it.
//! - **The survivors (H2).** Every owner whose stream lives in a database of its own and that is not lost: each gets a transient seat
//!   that fences its orphaned writer, runs X6 and flushes to `C`.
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

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{catalog::ShardRoot, history::{PlacedRange, ShardPlacement}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use uuid::Uuid;

/// An owner of the lost database that survives home's loss (H2): its stream's database and the epoch its placement names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Survivor {
    pub shard: ShardId,
    pub database: Uuid,
    pub epoch: Option<u64>,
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
        let survivors = own.iter().filter(|(shard, _)| !lost.contains_key(shard))
            .map(|(&shard, &database)| Survivor { shard, database, epoch: placement.epoch(shard) })
            .collect();
        Ok(Self { cut, survivors, placed: placed_at(placement, cut)?, retired: retired_owners(placement, prepared_past) })
    }

    /// `F′` (RV2): one above both the version ceiling `D`'s ended head carries and the highest version any surviving stream holds.
    pub fn first_version(&self, ceiling: Option<Version>, highest_surviving: Version) -> Result<Version> {
        let above = ceiling.unwrap_or(Version(0)).max(highest_surviving).max(self.cut);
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
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};

    // Guessed fixtures (unrun): databases `A` (shard 1) and `B` (shard 2) prepared and streamed, shard 1 given cells
    // `[100, 200)` at 10 and shard 2 `[200, 300)` at 20; `extra` places `[150, 200)` back with home at 35.
    const A: Uuid = Uuid::from_u128(0xa);
    const B: Uuid = Uuid::from_u128(0xb);

    fn place(start: u64, end: u64, shard: u32) -> ShardRecord {
        ShardRecord::Place { places: vec![PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }], shard: ShardId(shard), epoch: 1, seat: None }
    }

    fn placement(extra: bool) -> ShardPlacement {
        let mut map = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: A }, 1).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: A }, 2).unwrap()
            .fold_record(&place(100, 200, 1), 10).unwrap()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(2), database: B }, 11).unwrap()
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
        assert_eq!(plan.survivors, vec![Survivor { shard: ShardId(1), database: A, epoch: Some(1) }]);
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
        assert_eq!(plan.first_version(Some(Version(1 << 32)), Version(50)).unwrap(), Version((1 << 32) + 1));
        assert_eq!(plan.first_version(Some(Version(10)), Version(50)).unwrap(), Version(51));
        assert_eq!(plan.first_version(None, Version(0)).unwrap(), Version(41), "never at or below C");
        assert_eq!(plan.first_version(Some(Version(u64::MAX)), Version(0)).unwrap_err().code, crate::errors::TOPOLOGY_INVALID);
    }

    #[test]
    fn every_database_a_prepare_created_is_retired() {
        let late = Uuid::from_u128(0xc);
        let prepared_only = placement(false).fold_record(&ShardRecord::Prepare { shard: ShardId(3), database: Uuid::from_u128(0xd) }, 36).unwrap();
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

    #[test]
    fn a_database_of_one_shard_has_no_home_loss_plan() {
        let refused = HomeLossPlan::of(&ShardPlacement::default(), &[], Version(40), &BTreeMap::new(), &[], identity).unwrap_err();
        assert_eq!(refused.code, crate::errors::TOPOLOGY_INVALID);
    }
}
