//! The purge frontier of each closed unit a root records (R60 RE5(a); SHARD-v2 §5.1 K11 at N > 1 only).
//!
//! Once an erase's K11 rewrite of an owner database's files completed (its pass's rewrite claim named the database holding
//! and its work record landed), the owner logs the completion as a control entry of its own stream, [`PurgeLogged`]: the
//! version it lands at becomes the head's purge frontier of every unit the erase closed. The frontier is a register of the
//! head, so every root cut at or above that version records it, a replay, a follower and a failover fold the same value,
//! and a successor that inherits a root reads what that root covered. A purge receipt counts the completion only once a
//! durable root of the owner records a purge frontier at or above it, and a successor re-purges every unit whose inherited
//! frontier is absent or below the newest completion the erase's progress records hold.
//!
//! Nothing is logged at N = 1, where no owner database is placed: the register is then empty and writes no snapshot, so a
//! database that never splits writes the bytes it always wrote.

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version},
    error::Result,
    schema::{Schema, SchemaId},
};

use super::snapshots::{id16, id32, invalid, malformed, required};
use crate::{proto, schemas::{PURGE_FRONTIERS_ID, PURGE_FRONTIERS_NAME, PURGE_LOGGED_ID, PURGE_LOGGED_NAME}};

impl super::DbHead {
    /// This head, a birth's child (SHARD-v2 R60 P1 §4), with the purge frontiers its composed root inherits from `listings`,
    /// the heads of home's image and of every `P*` owner's root ([`PurgeFrontiers::of_birth`]): what the RE5(b) re-purge of the
    /// child's root reads before the child serves, so a unit some listing never purged is re-purged over every composed file.
    pub fn with_birth_purge_frontiers(&self, listings: &[&super::DbHead]) -> Self {
        let frontiers: Vec<&BTreeMap<[u8; 32], u64>> = listings.iter().map(|listing| listing.purge_frontiers()).collect();
        let mut next = self.clone();
        next.index_mut().purge_frontiers = PurgeFrontiers::of_birth(&frontiers, self.head().basis.position());
        next
    }
}

/// An owner's log of the K11 completion of the erase at `erase` of `issuer`, which closed `units` (R60 RE5(a)): a control
/// entry of the owner's own stream, folded at the version it lands at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeLogged {
    pub issuer: DatabaseId,
    pub erase: Version,
    /// The units the erase closed, never empty: an erase that closes none has no K11 rewrite to log.
    pub units: BTreeSet<[u8; 32]>,
}

impl Schema for PurgeLogged {
    const NAME: &'static str = PURGE_LOGGED_NAME;
    const ID: SchemaId = PURGE_LOGGED_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.units.is_empty() {
            return Err(invalid("A logged purge names no unit"));
        }
        Ok(proto::PurgeLogged {
            issuer: Some(self.issuer.0.to_vec()),
            erase: Some(self.erase.0),
            units: self.units.iter().map(|unit| unit.to_vec()).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let logged = proto::PurgeLogged::decode(bytes).map_err(malformed)?;
        let issuer = DatabaseId(id16(logged.issuer, "a logged purge's issuer")?);
        let erase = Version(required(logged.erase, "a logged purge's erase position")?);
        let mut units = BTreeSet::new();
        for unit in logged.units {
            if !units.insert(id32(Some(unit), "a logged purge's unit")?) {
                return Err(invalid("A logged purge names a unit twice"));
            }
        }
        if units.is_empty() {
            return Err(invalid("A logged purge names no unit"));
        }
        Ok(Self { issuer, erase, units })
    }
}

/// The purge frontier of each closed unit: the version of the newest [`PurgeLogged`] that named it. Empty at N = 1.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PurgeFrontiers(BTreeMap<[u8; 32], u64>);

impl PurgeFrontiers {
    pub(crate) fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Folds `logged`, landed at `at`: each unit it names has its frontier raised to `at`, never lowered.
    pub(crate) fn log(&mut self, logged: &PurgeLogged, at: u64) {
        for unit in &logged.units {
            let frontier = self.0.entry(*unit).or_insert(at);
            *frontier = (*frontier).max(at);
        }
    }

    pub(crate) fn frontiers(&self) -> &BTreeMap<[u8; 32], u64> { &self.0 }

    /// The frontiers a birth composing `listings` inherits (SHARD-v2 R60 P1 §4, RE5(b) per listing): a unit's lowest frontier
    /// over every listing, and none where some listing records none, since a file two listings share may hold the unit's
    /// rows under either and is purged only as far as the less purged of them. Each is lowered to `basis`, the child's first
    /// position, which no frontier of its head may exceed: a lower frontier only re-purges more.
    pub(crate) fn of_birth(listings: &[&BTreeMap<[u8; 32], u64>], basis: u64) -> Self {
        let Some((first, rest)) = listings.split_first() else { return Self::default() };
        Self(first.iter()
            .filter_map(|(unit, at)| rest.iter().try_fold(*at, |lowest, listing| listing.get(unit).map(|other| lowest.min(*other)))
                .map(|lowest| (*unit, lowest.min(basis))))
            .collect())
    }

    /// A restored register: one that records nothing is never written, and no frontier lies above the head that holds it.
    pub(crate) fn validate(&self, cut: TimedCut) -> Result<()> {
        if self.is_empty() || self.0.values().any(|at| *at > cut.basis.position()) {
            return Err(invalid("A purge frontier snapshot must record a frontier at or below the checkpoint's cut"));
        }
        Ok(())
    }
}

impl Schema for PurgeFrontiers {
    const NAME: &'static str = PURGE_FRONTIERS_NAME;
    const ID: SchemaId = PURGE_FRONTIERS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::PurgeFrontiers {
            frontiers: self.0.iter().map(|(unit, at)| proto::purge_frontiers::Frontier { unit: Some(unit.to_vec()), at: Some(*at) }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::PurgeFrontiers::decode(bytes).map_err(malformed)?;
        let mut frontiers = BTreeMap::new();
        for frontier in snapshot.frontiers {
            let unit = id32(frontier.unit, "a purge frontier's unit")?;
            if frontiers.insert(unit, required(frontier.at, "a purge frontier's version")?).is_some() {
                return Err(invalid("A purge frontier snapshot names a unit twice"));
            }
        }
        Ok(Self(frontiers))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

    use super::*;

    fn logged(units: &[u8]) -> PurgeLogged {
        PurgeLogged { issuer: DatabaseId([1; 16]), erase: Version(4), units: units.iter().map(|unit| [*unit; 32]).collect() }
    }

    /// R60 P1 §4, RE5(b) (unrun): a birth inherits each unit's lowest frontier over its listings, none where one listing
    /// records none, never above the child's first position.
    #[test]
    fn a_birth_takes_the_lower_purge_frontier_of_its_listings_and_none_where_one_lacks_it() {
        let home = BTreeMap::from([([1; 32], 30), ([2; 32], 10), ([3; 32], 50)]);
        let owner = BTreeMap::from([([1; 32], 20), ([3; 32], 90)]);
        let born = PurgeFrontiers::of_birth(&[&home, &owner], 40);
        assert_eq!(born.frontiers(), &BTreeMap::from([([1; 32], 20), ([3; 32], 40)]),
            "the lower of the two, lowered to the basis; a unit the owner never purged is re-purged");
        assert!(PurgeFrontiers::of_birth(&[], 40).is_empty());
        assert_eq!(PurgeFrontiers::of_birth(&[&home], 100).frontiers(), &home, "one listing keeps its frontiers");
    }

    /// R60 RE5(a) (unrun): a logged completion raises the purge frontier of each unit it names to the version it landed at,
    /// never lowers it, and leaves every other unit's frontier, or its absence, alone.
    #[test]
    fn a_logged_purge_raises_the_frontier_of_each_unit_it_names_and_never_lowers_one() {
        let mut frontiers = PurgeFrontiers::default();
        assert!(frontiers.is_empty(), "a database that never logged a purge records nothing");
        frontiers.log(&logged(&[7, 8]), 40);
        frontiers.log(&logged(&[8]), 55);
        frontiers.log(&logged(&[7]), 30);
        assert_eq!(frontiers.frontiers(), &BTreeMap::from([([7; 32], 40), ([8; 32], 55)]));
        assert!(!frontiers.frontiers().contains_key(&[9; 32]));
    }

    /// R60 RE5(a), §8 (unrun): the record and the register round-trip, an empty or repeated unit is refused, and a register
    /// that records nothing or a frontier above its head is not a valid snapshot.
    #[test]
    fn a_purge_record_and_its_register_round_trip_and_refuse_what_is_not_canonical() {
        let record = logged(&[7, 8]);
        assert_eq!(PurgeLogged::try_decode(&record.encode().unwrap()).unwrap(), record);
        assert!(logged(&[]).encode().is_err(), "a logged purge names a unit");
        let repeated = proto::PurgeLogged { issuer: Some(vec![1; 16]), erase: Some(4), units: vec![vec![7; 32], vec![7; 32]] };
        assert!(PurgeLogged::try_decode(&repeated.encode_to_vec()).is_err());

        let mut frontiers = PurgeFrontiers::default();
        frontiers.log(&record, 40);
        let restored = PurgeFrontiers::try_decode(&frontiers.encode().unwrap()).unwrap();
        assert_eq!(restored, frontiers);
        let at = |position| TimedCut { basis: Cut::new([1; 16], position), system_time: Timestamp(10) };
        assert!(restored.validate(at(40)).is_ok());
        assert!(restored.validate(at(39)).is_err(), "no frontier lies above the head that holds it");
        assert!(PurgeFrontiers::default().validate(at(40)).is_err(), "an empty register writes no snapshot");
    }
}
