//! Stable stored-object names and references.

#[path = "object_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod object_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod path;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod physical;

use std::{fmt, str::FromStr};

use crate::{coord::SpaceId, hash::Digest};
use rtdb_value::{error::{Anomaly, Result}, ordered_hex::{invalid_storage_key, lex_hex}};
use uuid::Uuid;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The namespace of a stored object's name, including catalog pages and producer allocations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct ObjectSpace([u8; 32]);

#[cfg(verus_keep_ghost)]
verus! {
    impl ObjectSpace {
        pub closed spec fn namespace(self) -> Seq<u8> { self.0@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ObjectSpace {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.namespace() == bytes@))]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.namespace()))]
    pub const fn bytes(self) -> [u8; 32] { self.0 }
}

impl ObjectSpace {
    pub fn producer(allocation: Uuid) -> Self {
        SpaceId::producer(allocation).into()
    }

    /// The UUID v4 allocation encoded by this space, when it belongs to a default producer.
    pub fn allocation_uuid(self) -> Option<Uuid> {
        Some(Uuid::from_bytes(object_step::producer_allocation(&self.0)?))
    }
}

impl From<SpaceId> for ObjectSpace {
    fn from(space: SpaceId) -> Self { Self(space.0) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectName {
    pub space: ObjectSpace,
    pub seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub name: ObjectName,
    pub digest: Digest,
}

/// The immutable address of an allocation within one storage root.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PhysicalObjectName {
    pub database_id: Uuid,
    pub sequence: u64,
}

impl PhysicalObjectName {
    /// Maps the allocation to its identity in the shared history.
    pub fn history_name(self) -> ObjectName {
        ObjectName {
            space: ObjectSpace::producer(self.database_id),
            seq: self.sequence,
        }
    }

    /// Resolves an allocation made by a UUID v4 producer in the default storage namespace.
    pub fn from_history_name(name: ObjectName) -> Option<Self> {
        Some(Self { database_id: name.space.allocation_uuid()?, sequence: name.seq })
    }
}

/// The store key of a published object: flush and compaction outputs, and the files derived from them, are named under
/// a producer's allocation, not under their table's slug.
pub fn published_object_key(name: ObjectName) -> Result<String> {
    PhysicalObjectName::from_history_name(name).map(|name| name.to_string()).ok_or_else(|| Anomaly::from_code(rtdb_value::errors::UNRESOLVABLE_OBJECT_NAME, "A published object name is not a default-producer allocation"))
}

impl fmt::Display for PhysicalObjectName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "~objects/{}/{}",
            self.database_id.simple(),
            lex_hex(self.sequence),
        )
    }
}

impl FromStr for PhysicalObjectName {
    type Err = Anomaly;

    fn from_str(key: &str) -> Result<Self> {
        let (database, sequence) = physical::read_key(key.as_bytes()).ok_or_else(|| invalid_storage_key(key))?;
        Ok(Self { database_id: Uuid::from_bytes(database), sequence })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_keys_have_one_encoding_per_allocation() {
        let database_id = Uuid::from_u128(0xa);
        for sequence in [0, 15, 16, u64::MAX] {
            let name = PhysicalObjectName {
                database_id,
                sequence,
            };
            assert_eq!(
                name.to_string().parse::<PhysicalObjectName>().unwrap(),
                name
            );
        }
        for alias in [
            "~objects/0000000000000000000000000000000A/00",
            "~objects/00000000-0000-0000-0000-00000000000a/00",
            "~objects/0000000000000000000000000000000a/100",
            "~objects/0000000000000000000000000000000a/0A",
            "~objects/0000000000000000000000000000000a/Fffffffffffffffff",
            "~objects/0000000000000000000000000000000a/0a0",
            "~objects/0000000000000000000000000000000a/0é",
            "~objects/0000000000000000000000000000000a0a",
            "~objects/0000000000000000000000000000000/00",
            "~objects/0000000000000000000000000000000a/",
            "~objectx/0000000000000000000000000000000a/00",
            "~objects/0000000000000000000000000000000a/00/extra",
            "tables/public$docs/data/l00-rc-b00.arrow",
        ] {
            assert!(alias.parse::<PhysicalObjectName>().is_err(), "{alias}");
        }
    }

    #[test]
    fn a_bounded_object_scan_keeps_the_database_and_half_open_sequence_interval() {
        let key = |id, sequence| PhysicalObjectName { database_id: Uuid::from_u128(id), sequence }.to_string();
        let low = key(16, 15);
        let high = key(16, 256);
        let bounds = rtdb_value::key_bounds::KeyBounds { low: low.as_bytes(), high: Some(high.as_bytes()) };
        for id in [15, 16, 17] {
            for sequence in [0, 14, 15, 16, 255, 256, u64::MAX] {
                let name = key(id, sequence);
                let recovered = name.parse::<PhysicalObjectName>().unwrap();
                assert_eq!(bounds.contains(name.as_bytes()),
                    recovered.database_id.as_u128() == 16 && (15..256).contains(&recovered.sequence));
            }
        }
    }

    #[test]
    fn producer_names_round_trip_exactly_the_uuid_variant_and_version_the_library_reports() {
        for variant in [0x00, 0x7f, 0x80, 0xbf, 0xc0, 0xff] {
            for version in 0..=u8::MAX {
                let mut bytes = [0x5a; 16];
                bytes[6] = version;
                bytes[8] = variant;
                let allocation = Uuid::from_bytes(bytes);
                let space = ObjectSpace::producer(allocation);
                let accepted = allocation.get_variant() == uuid::Variant::RFC4122 && allocation.get_version_num() == 4;
                assert_eq!(space.allocation_uuid(), accepted.then_some(allocation));
            }
        }
        let allocation = Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
        for i in 0..16 {
            let mut foreign = ObjectSpace::producer(allocation).bytes();
            foreign[i] = 1;
            assert_eq!(ObjectSpace::from_bytes(foreign).allocation_uuid(), None);
        }
    }

    #[test]
    fn physical_keys_preserve_fresh_allocation_identity_in_history() {
        let key = "~objects/00000000000040008000000000000001/110";
        let name = key.parse::<PhysicalObjectName>().unwrap();
        let history = name.history_name();
        assert_eq!(history.space.bytes(), [
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 1,
        ]);
        assert_eq!(PhysicalObjectName::from_history_name(history), Some(name));
        let mut nonlocal = history;
        nonlocal.space.0[0] = 1;
        assert_eq!(PhysicalObjectName::from_history_name(nonlocal), None);
        let reserved = ObjectName {
            space: ObjectSpace::from_bytes([0; 32]),
            ..history
        };
        assert_eq!(PhysicalObjectName::from_history_name(reserved), None);
        assert_eq!(published_object_key(history).unwrap(), key);
        assert!(published_object_key(reserved).is_err());
    }
}
