use rtdb_format::{
    journal::{ObjectId, ObjectKind},
    keys::PhysicalObjectName,
};
use rtdb_reclaim::{Digest, Grant, Incarnation, Name};
use uuid::{Uuid, Variant};

use crate::{ObjectKey, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectCoordinate {
    Default(PhysicalObjectName),
    Store(ObjectId),
}

impl ObjectCoordinate {
    pub fn from_listing(key: &ObjectKey, database: Incarnation) -> Option<Self> {
        if let Ok(name) = key.as_str().parse::<PhysicalObjectName>() {
            return is_default_producer(name.incarnation).then_some(Self::Default(name));
        }
        let id = key.as_str().parse::<ObjectId>().ok()?;
        (id.database.as_u128() == database.0 && id.to_string() == key.as_str())
            .then_some(Self::Store(id))
    }

    pub fn from_grant(grant: &Grant) -> Option<Self> {
        let Name::Obj(producer, sequence) = grant.name() else {
            return None;
        };
        let uuid = Uuid::from_u128(producer.0);
        if is_default_producer(uuid) {
            return Some(Self::Default(PhysicalObjectName {
                incarnation: uuid,
                sequence,
            }));
        }
        let kind = match producer.0 >> 64 {
            1 => ObjectKind::File,
            2 => ObjectKind::Manifest,
            _ => return None,
        };
        Some(Self::Store(ObjectId {
            database: Uuid::from_u128(grant.database().0),
            kind,
            epoch: producer.0 as u64,
            seq: sequence,
            digest: grant.digest()?,
        }))
    }

    pub fn name(self) -> Name {
        match self {
            Self::Default(name) => {
                Name::Obj(Incarnation(name.incarnation.as_u128()), name.sequence)
            }
            Self::Store(id) => {
                let kind = match id.kind {
                    ObjectKind::File => 1_u128,
                    ObjectKind::Manifest => 2,
                };
                Name::Obj(Incarnation((kind << 64) | u128::from(id.epoch)), id.seq)
            }
        }
    }

    pub fn key(self) -> Result<ObjectKey> {
        ObjectKey::new(match self {
            Self::Default(name) => name.to_string(),
            Self::Store(id) => id.to_string(),
        })
    }

    pub fn recorded_digest(self) -> Option<Digest> {
        match self {
            Self::Default(_) => None,
            Self::Store(id) => Some(id.digest),
        }
    }
}

fn is_default_producer(incarnation: Uuid) -> bool {
    incarnation.get_variant() == Variant::RFC4122 && incarnation.get_version_num() == 4
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listings_preserve_the_store_database_epoch_kind_and_sequence() {
        let database = Uuid::from_u128(23);
        let original = ObjectId {
            database,
            kind: ObjectKind::File,
            epoch: u64::MAX,
            seq: u64::MAX,
            digest: [0xab; 32],
        };
        let Name::Obj(file, sequence) = ObjectCoordinate::Store(original).name() else {
            panic!("a store file must name an object");
        };
        assert_eq!(sequence, u64::MAX);
        let manifest = ObjectId {
            kind: ObjectKind::Manifest,
            ..original
        };
        assert_ne!(
            ObjectCoordinate::Store(manifest).name(),
            Name::Obj(file, sequence)
        );
        let key = ObjectCoordinate::Store(original).key().unwrap();
        let owner = Incarnation(database.as_u128());
        assert_eq!(
            ObjectCoordinate::from_listing(&key, owner),
            Some(ObjectCoordinate::Store(original))
        );
        assert!(ObjectCoordinate::from_listing(&key, Incarnation(24)).is_none());
        let alias = ObjectKey::new(key.as_str().replace("abab", "ABAB")).unwrap();
        assert!(ObjectCoordinate::from_listing(&alias, owner).is_none());

        let reserved = PhysicalObjectName {
            incarnation: Uuid::from_u128(file.0),
            sequence,
        };
        let alias = ObjectKey::new(reserved.to_string()).unwrap();
        assert!(ObjectCoordinate::from_listing(&alias, owner).is_none());
    }
}
