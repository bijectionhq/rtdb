//! The versioning of a head's kept-count carries (SHARD-v2 R60 P1 K2).
//!
//! A kept-count carry that **replaces** (a receiver that held no cell of the place takes the giver's partial as its own) was
//! destructive: the receiver's stale entries of the place were deleted, so its partial as of a version below the `Place` was
//! gone, and a D′ birth at a cut C below it could not count the place exactly. K2 makes every carry versioned. The giver's
//! partial is absorbed under the `Place` that moved it, as an absorb is, and the place is recorded **superseded** at the
//! `Place`'s version: the head view (own entries not superseded, every absorbed entry not superseded) is today's answer, and the
//! view as of any version `u` ([`crate::history::DbHead::kept_carries_as_of`]) keeps what the head held then. Once P2′ holds,
//! the carries below a version are folded ([`crate::history::DbHead::fold_versioned_carries`]), never pruned.
//!
//! The register also records the version of the first carry made under K2 (K-c): a replace carry below it was destructive, so
//! no D′ cut below such a carry is exact ([`crate::history::DbHead::require_versioned_carries`]).
//!
//! Nothing is carried at N = 1: the register is then empty and writes no snapshot, so a database that never splits writes the
//! bytes it always wrote.

use prost::Message;
use rtdb_index::section::SectionKey;
use rtdb_value::{
    coord::Version,
    error::Result,
    id::TableRef,
    schema::{Schema, SchemaId},
};

use super::snapshots::{id32, invalid, malformed, required};
use crate::{meta::Map, proto, schemas::{CARRIES_FOLDED_ID, CARRIES_FOLDED_NAME, VERSIONED_CARRIES_ID, VERSIONED_CARRIES_NAME}};

/// The replace carries a head took, by (projection section, place, version of the `Place` that moved the place's partial), and
/// the version of its first carry under K2. Empty at N = 1.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct VersionedCarries {
    /// Each replace carry: from its version on, the place's own entries admitted below it and its partials absorbed under an
    /// earlier `Place` are stale copies of an earlier ownership.
    pub(crate) superseded: Map<(SectionKey, Vec<u8>, u64), ()>,
    /// The version of the first carry made under K2, `None` until one is made.
    pub(crate) since: Option<Version>,
}

impl VersionedCarries {
    pub(crate) fn is_empty(&self) -> bool { self.superseded.is_empty() && self.since.is_none() }

    /// A restored register: one that records nothing is never written, and one that records a replace carry records the first
    /// carry under K2, which a replace carry sets. The versions are not bounded by the checkpoint's cut: an idle owner's data
    /// head can lie below the global version of a `Place` it adopted (SHARD-v2 V11, R70).
    pub(crate) fn validate(&self) -> Result<()> {
        if self.since.is_none() {
            return Err(invalid("A versioned-carries snapshot must record its first carry"));
        }
        Ok(())
    }
}

impl Schema for VersionedCarries {
    const NAME: &'static str = VERSIONED_CARRIES_NAME;
    const ID: SchemaId = VERSIONED_CARRIES_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::VersionedCarries {
            superseded: self.superseded.keys().map(|(section, place, version)| proto::versioned_carries::Superseded {
                schema: Some(section.table.schema.clone()), table: Some(section.table.table.clone()),
                generation: Some(section.generation), projection: Some(section.identity.to_vec()),
                place: Some(place.clone()), version: Some(*version),
            }).collect(),
            since: self.since.map(|since| since.0),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::VersionedCarries::decode(bytes).map_err(malformed)?;
        let mut superseded = Map::new();
        for entry in snapshot.superseded {
            let section = SectionKey {
                table: TableRef::new(&required(entry.schema, "a superseded place's schema")?, &required(entry.table, "a superseded place's table")?),
                generation: required(entry.generation, "a superseded place's generation")?,
                identity: id32(entry.projection, "a superseded place's projection")?,
            };
            let key = (section, required(entry.place, "a superseded place")?, required(entry.version, "a superseded place's version")?);
            if superseded.insert(key, ()).is_some() {
                return Err(invalid("A versioned-carries snapshot names one carry twice"));
            }
        }
        Ok(Self { superseded, since: snapshot.since.map(Version) })
    }
}

/// Home's global control record that P2′ holds at `through`⁺ (SHARD-v2 R60 P1 K-a): every owner folds the kept-count carries of every
/// `Place` at or below `through` into its own entries ([`crate::history::DbHead::fold_versioned_carries`]). A control section, so it
/// folds at the head's cut on the live head and on every replay alike: the fold point is the record, never a node's view of the
/// owners' frontiers. Logged only by the home of a placed database, and admitted with the placement map's families.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CarriesFolded {
    pub through: Version,
}

impl Schema for CarriesFolded {
    const NAME: &'static str = CARRIES_FOLDED_NAME;
    const ID: SchemaId = CARRIES_FOLDED_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(proto::CarriesFolded { through: Some(self.through.0) }.encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let record = proto::CarriesFolded::decode(bytes).map_err(malformed)?;
        Ok(Self { through: Version(required(record.through, "the version the carries fold through")?) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SHARD-v2 R60 P1 K2 (unrun): the register round-trips, and one that records no first carry is refused.
    #[test]
    fn a_versioned_carries_snapshot_round_trips_and_refuses_an_empty_register() {
        let section = SectionKey { table: TableRef::new("app", "rows"), generation: 1, identity: [7; 32] };
        let mut carries = VersionedCarries { since: Some(Version(10)), ..VersionedCarries::default() };
        carries.superseded.insert((section, b"place".to_vec(), 12), ());
        let restored = VersionedCarries::try_decode(&carries.encode().unwrap()).unwrap();
        assert_eq!(restored, carries);
        assert!(restored.validate().is_ok());
        assert!(VersionedCarries::default().validate().is_err(), "an empty register writes no snapshot");
        assert!(VersionedCarries::default().is_empty());
    }
}
