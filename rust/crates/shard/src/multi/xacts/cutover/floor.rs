//! R87 X.28 Z8. Plan the remaining work from a checked cutover marker.

use crate::write::placement::PlacementFold;
use rtdb_fold_persisted::history::ShardPlacement;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use uuid::Uuid;

use super::{OpenMode, in_flight};

/// A durable checked marker and the minimum fixed-point floor for that marker.
/// The caller opens the marker and establishes the minimum from the retained batch times.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CutoverFloor {
    marker: Version,
    minimum: Version,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FloorOpen {
    Complete,
    ReadAtOrAbove(Version),
    PublishRoots(Vec<(ShardId, Uuid)>),
    RaiseFloor(Version),
}

impl CutoverFloor {
    pub(crate) fn new(marker: Version, minimum: Version) -> Result<Self> {
        if marker == Version(0) || minimum < marker {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "The cutover floor must cover its checked marker"));
        }
        Ok(Self { marker, minimum })
    }

    /// Only actual listed frontiers count. The ordinary flush rule can cover an idle
    /// shard without publishing a new root, which does not suffice for cutover replay.
    fn roots_below_marker(
        &self, home: Uuid, placement: &ShardPlacement, mut listed: impl FnMut(ShardId, Uuid) -> Option<Version>,
    ) -> Vec<(ShardId, Uuid)> {
        std::iter::once((ShardId::HOME, home))
            .chain(placement.independent_streams().map(|(shard, stream)| (shard, stream.database())))
            .filter(|&(shard, database)| listed(shard, database).is_none_or(|frontier| frontier < self.marker))
            .collect()
    }

    pub(crate) fn plan_open(
        self, mode: OpenMode, home: Uuid, placement: &ShardPlacement, floor: Option<Version>,
        listed: impl FnMut(ShardId, Uuid) -> Option<Version>, oldest_pin: Option<Version>,
    ) -> Result<FloorOpen> {
        let publish_roots = self.roots_below_marker(home, placement, listed);
        let needs_raise = floor.is_none_or(|floor| floor < self.minimum);
        if publish_roots.is_empty() && !needs_raise {
            return Ok(FloorOpen::Complete);
        }
        match mode {
            OpenMode::ReadOnly => Ok(FloorOpen::ReadAtOrAbove(floor.map_or(self.minimum, |floor| floor.max(self.minimum)))),
            OpenMode::Writable => {
                if needs_raise && oldest_pin.is_some_and(|pin| pin < self.minimum) {
                    return Err(in_flight("A history pin or named floor protects a cut below the Xact cutover floor"));
                }
                if !publish_roots.is_empty() {
                    return Ok(FloorOpen::PublishRoots(publish_roots));
                }
                Ok(FloorOpen::RaiseFloor(self.minimum))
            }
        }
    }

    pub(crate) fn require_birth_roots(
        self, home: Uuid, placement: &ShardPlacement, listed: impl FnMut(ShardId, Uuid) -> Option<Version>,
    ) -> Result<()> {
        if !self.roots_below_marker(home, placement, listed).is_empty() {
            return Err(in_flight("The lost database has an owner root below its checked Xact cutover"));
        }
        Ok(())
    }

    /// Also used for the selected base of a historical giver that merged after the cut.
    pub(crate) fn require_birth_base(marker: Version, root: Option<Version>) -> Result<()> {
        if root.is_none_or(|frontier| frontier < marker) {
            return Err(in_flight("The surviving database's replay base precedes its checked Xact cutover"));
        }
        Ok(())
    }
}

impl FloorOpen {
    pub(crate) fn check_read(&self, cut: Version) -> Result<()> {
        if let Self::ReadAtOrAbove(floor) = self
            && cut < *floor
        {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The read cut precedes the Xact cutover floor")
                .with_context("position", cut.0.into()).with_context("floor", floor.0.into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;

    fn installed(owner: Uuid) -> ShardPlacement {
        let shard = ShardId(1);
        ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard, database: owner, capacity: 16 }, 2).unwrap()
            .fold_record(&ShardRecord::Place {
                places: vec![PlaceRange::of_cells(1, 5)], shard, epoch: 1, seat: None,
            }, 3).unwrap()
    }

    #[test]
    fn cutover_open_finishes_both_the_exact_owner_roots_and_the_fixed_point_floor() {
        let home = Uuid::from_u128(1);
        let owner = Uuid::from_u128(2);
        let placement = installed(owner);
        let boundary = CutoverFloor::new(Version(10), Version(12)).unwrap();
        let home_only = |shard, database| (shard == ShardId::HOME && database == home).then_some(Version(10));
        let all = |_, _| Some(Version(10));
        let open = |floor, listed: fn(ShardId, Uuid) -> Option<Version>| {
            boundary.plan_open(OpenMode::Writable, home, &placement, floor, listed, None).unwrap()
        };
        assert_eq!(boundary.plan_open(OpenMode::Writable, home, &placement, None, home_only, None).unwrap(),
            FloorOpen::PublishRoots(vec![(ShardId(1), owner)]));
        assert_eq!(open(Some(Version(12)), |shard, _| (shard == ShardId::HOME).then_some(Version(10))),
            FloorOpen::PublishRoots(vec![(ShardId(1), owner)]));
        assert_eq!(open(Some(Version(11)), all), FloorOpen::RaiseFloor(Version(12)));
        assert_eq!(open(Some(Version(12)), all), FloorOpen::Complete);
        let refused = boundary.plan_open(OpenMode::Writable, home, &placement, None, all, Some(Version(11))).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
    }

    #[test]
    fn interrupted_cutover_readers_refuse_old_cuts_and_birth_requires_marker_roots() {
        let home = Uuid::from_u128(1);
        let owner = Uuid::from_u128(2);
        let placement = installed(owner);
        let boundary = CutoverFloor::new(Version(10), Version(12)).unwrap();
        let stale = |_, _| Some(Version(9));
        let read = boundary.plan_open(OpenMode::ReadOnly, home, &placement, Some(Version(8)), stale, Some(Version(8))).unwrap();
        assert_eq!(read, FloorOpen::ReadAtOrAbove(Version(12)));
        assert_eq!(read.check_read(Version(11)).unwrap_err().code, rtdb_fold_persisted::errors::CUT_RETIRED);
        assert!(read.check_read(Version(12)).is_ok());
        let refused = boundary.require_birth_roots(home, &placement, stale).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        assert!(boundary.require_birth_roots(home, &placement, |_, _| Some(Version(10))).is_ok());
    }
}
