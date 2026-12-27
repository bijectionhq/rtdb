//! The non-rewindable generation floor register (R80).

use prost::Message;
use rtdb_typed_model::generation_floor::GenerationFloors;
use rtdb_value::{error::Result, schema::{Schema, SchemaId}};

use super::snapshots::{invalid, malformed, SNAPSHOT};
use crate::{proto, schemas::{GENERATION_FLOORS_ID, GENERATION_FLOORS_NAME}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GenerationFloorSection(pub GenerationFloors);

impl Schema for GenerationFloorSection {
    const NAME: &'static str = GENERATION_FLOORS_NAME;
    const ID: SchemaId = GENERATION_FLOORS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.0.is_empty() { return Err(invalid("A generation floor section names no protection")); }
        Ok(proto::GenerationFloors {
            floors: self.0.entries().iter().map(|(protection, floor)| proto::generation_floors::Floor {
                protection: Some(protection.to_vec()),
                minimum: checkpoint::write(*floor),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::GenerationFloors::decode(bytes).map_err(malformed)?;
        let mut floors = GenerationFloors::default();
        let entries = wire.floors.into_iter()
            .map(|entry| Ok((SNAPSHOT.fixed::<32>(entry.protection, "a generation floor's protection")?, entry.minimum))).collect::<Result<Vec<_>>>()?;
        SNAPSHOT.ascending(&entries, |(left, _), (right, _)| left < right, "the generation floors")?;
        for (protection, minimum) in entries {
            let floor = checkpoint::read(minimum).ok_or_else(|| invalid("A generation floor must be non-initial"))?;
            floors.raise(protection, floor);
        }
        if floors.is_empty() { return Err(invalid("A generation floor section names no protection")); }
        Ok(Self(floors))
    }
}

impl super::DbHead {
    pub fn generation_floors(&self) -> &GenerationFloors { &self.index.generation_floors.0 }

    /// Join the floors from an ordered decision or another listing of this owner's birth.
    pub fn with_generation_floors(&self, raised: &GenerationFloors) -> Self {
        let mut next = self.clone();
        next.index_mut().generation_floors.0.join(raised);
        next
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::generation_floor::GenerationFloor;
    use rtdb_value::{coord::{Cut, TimedCut, Version}, schema::Framed, timestamp::Timestamp};

    use super::*;
    use rtdb_catalog::publish::ForkEdge;
    use crate::{catalog::roots::base_inventory, history::{DbHead, restore::Restore}, meta::HeadLimits};

    #[test]
    fn a_missing_minimum_closes_the_last_generation_but_a_zero_floor_is_refused() -> Result<()> {
        let protection = [5; 32];
        let wire = |minimum| proto::GenerationFloors {
            floors: vec![proto::generation_floors::Floor { protection: Some(protection.to_vec()), minimum }],
        }.encode_to_vec();
        assert!(GenerationFloorSection::try_decode(&wire(Some(0))).is_err());
        for (minimum, floor) in [(Some(u64::MAX), GenerationFloor::AtLeast(u64::MAX)), (None, GenerationFloor::Exhausted)] {
            let bytes = wire(minimum);
            let restored = GenerationFloorSection::try_decode(&bytes)?;
            assert_eq!(restored.0.get(&protection), floor);
            assert_eq!(restored.encode()?, bytes);
        }
        Ok(())
    }

    #[test]
    fn equal_rows_after_reopen_do_not_authorize_reusing_a_closed_generation() -> Result<()> {
        use rtdb_typed_model::generation_floor::GenerationLease;
        use rtdb_value::key_id::GenerationUnit;

        let unit = GenerationUnit { protection: [7; 32], generation: 0 };
        let lease = GenerationLease::new([1; 16], 1, Timestamp(20), [unit]).unwrap();
        let base = DbHead::genesis([1; 16]);
        let mut raised = GenerationFloors::default();
        raised.raise(unit.protection, GenerationFloor::after(unit.generation));
        let reopened = DbHead::restore(&base.with_generation_floors(&raised).snapshots()?, &base_inventory())?;
        let admit = |head: &DbHead| GenerationFloors::default().require(
            |key| head.generation_floors().get(key), lease.at(Timestamp(19)), &[unit.to_unit()].into(), 0,
        );
        assert!(admit(&base).is_ok());
        assert!(matches!(admit(&reopened), Err(rtdb_typed_model::submit::Refusal::GenerationBelowFloor {
            floor: GenerationFloor::AtLeast(1), ..
        })));
        assert_eq!(reopened.generation_floors().purged().get(&unit.protection), Some(0));
        Ok(())
    }

    #[test]
    fn generation_floors_survive_checkpoint_restore_and_capped_fork() -> Result<()> {
        let parent = [1; 16];
        let child = [2; 16];
        let protection = [7; 32];
        let cut = |position, time| TimedCut { basis: Cut::new(parent, position), system_time: Timestamp(time) };
        let inventory = base_inventory();
        let mut raised = GenerationFloors::default();
        raised.raise(protection, GenerationFloor::AtLeast(8));
        raised.raise([8; 32], GenerationFloor::Exhausted);
        let entry = rtdb_history::Entry::new(vec![Framed::encode(&GenerationFloorSection(raised.clone()))?])?;
        let predecessor = DbHead::genesis(parent).advance(cut(1, 100))?;
        assert!(predecessor.fold(cut(2, 200).basis, Some(Timestamp(200)), None, &entry, &inventory).is_err());
        let head = predecessor.advance(cut(2, 200))?.with_generation_floors(&raised);
        let mut lower = GenerationFloors::default();
        lower.raise(protection, GenerationFloor::AtLeast(5));
        let head = head.with_generation_floors(&lower);
        let checkpoint = DbHead::restore(&head.snapshots()?, &inventory)?;
        let restored = checkpoint.restored(Restore {
            position: 1, cap: Timestamp(100), marker_commit: Some(Timestamp(100 + 1_000)), at: 3, through: 2, root: [4; 32],
            kept: None, scope_change: None, previous_marker: None,
        })?;
        let fork = DbHead::fork_child(&checkpoint, parent, child, 2, Some(cut(1, 100)), ForkEdge {
            predecessor: rtdb_catalog::page_names::database_id(uuid::Uuid::from_bytes(parent)), through: rtdb_value::coord::Lsn(2), frontier: rtdb_value::coord::Version(2), evidence: [4; 32],
        }, HeadLimits::default())?;
        for current in [head, checkpoint, restored, fork] {
            assert_eq!(current.generation_floors().get(&protection), GenerationFloor::AtLeast(8));
            assert_eq!(current.generation_floors().get(&[8; 32]), GenerationFloor::Exhausted);
            assert_eq!(current.generation_floors().get(&[9; 32]), GenerationFloor::INITIAL);
        }
        Ok(())
    }
}
