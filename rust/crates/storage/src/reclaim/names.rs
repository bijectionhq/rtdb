use rtdb_format::{
    db_log::{ObjectId, ObjectKind},
    keys::PhysicalObjectName,
};
use rtdb_reclaim::{Digest, Grant, DatabaseId, Name};
use rtdb_types::kernel::ObjectName;
use uuid::{Uuid, Variant};

use crate::{ObjectKey, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectCoordinate {
    Default(PhysicalObjectName),
    Store(ObjectId),
}

/// Embeds a deployment's existing UUID in the shared database id namespace.
pub fn legacy_database_id(uuid: Uuid) -> DatabaseId {
    padded_uuid(*uuid.as_bytes())
}

fn padded_uuid(uuid: [u8; 16]) -> DatabaseId {
    let mut database_id = [0; 32];
    database_id[16..].copy_from_slice(&uuid);
    DatabaseId(database_id)
}

fn uuid_bytes(database_id: DatabaseId) -> Option<[u8; 16]> {
    let [prefix, uuid] = database_id.0.as_chunks::<16>().0 else {
        unreachable!("database id width")
    };
    (*prefix == [0; 16]).then_some(*uuid)
}

impl ObjectCoordinate {
    pub fn from_listing(key: &ObjectKey, database: DatabaseId) -> Option<Self> {
        if let Ok(name) = key.as_str().parse::<PhysicalObjectName>() {
            return is_default_producer(name.database_id).then_some(Self::Default(name));
        }
        let id = key.as_str().parse::<ObjectId>().ok()?;
        (legacy_database_id(id.database) == database && id.to_string() == key.as_str())
            .then_some(Self::Store(id))
    }

    pub fn from_grant(grant: &Grant) -> Option<Self> {
        let Name::Obj(ObjectName { database_id, seq }) = grant.name() else {
            return None;
        };
        let producer = uuid_bytes(*database_id)?;
        let uuid = Uuid::from_bytes(producer);
        if is_default_producer(uuid) {
            return Some(Self::Default(PhysicalObjectName {
                database_id: uuid,
                sequence: *seq,
            }));
        }
        let kind = match u64::from_be_bytes(producer[..8].try_into().expect("kind width")) {
            1 => ObjectKind::File,
            2 => ObjectKind::Manifest,
            _ => return None,
        };
        Some(Self::Store(ObjectId {
            database: Uuid::from_bytes(uuid_bytes(grant.database())?),
            kind,
            epoch: u64::from_be_bytes(producer[8..].try_into().expect("epoch width")),
            seq: *seq,
            digest: grant.digest()?,
        }))
    }

    pub fn name(self) -> Name {
        let (database_id, seq) = match self {
            Self::Default(name) => (legacy_database_id(name.database_id), name.sequence),
            Self::Store(id) => {
                let mut producer = [0; 16];
                let kind = match id.kind {
                    ObjectKind::File => 1_u64,
                    ObjectKind::Manifest => 2,
                };
                producer[..8].copy_from_slice(&kind.to_be_bytes());
                producer[8..].copy_from_slice(&id.epoch.to_be_bytes());
                (padded_uuid(producer), id.seq)
            }
        };
        Name::Obj(ObjectName { database_id, seq })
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

fn is_default_producer(database_id: Uuid) -> bool {
    database_id.get_variant() == Variant::RFC4122 && database_id.get_version_num() == 4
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
        let file_name = ObjectCoordinate::Store(original).name();
        let Name::Obj(file) = &file_name else {
            panic!("a store file must name an object");
        };
        assert_eq!(file.seq, u64::MAX);
        let manifest = ObjectId {
            kind: ObjectKind::Manifest,
            ..original
        };
        assert_ne!(ObjectCoordinate::Store(manifest).name(), file_name);
        let key = ObjectCoordinate::Store(original).key().unwrap();
        let owner = legacy_database_id(database);
        assert_eq!(
            ObjectCoordinate::from_listing(&key, owner),
            Some(ObjectCoordinate::Store(original))
        );
        assert!(ObjectCoordinate::from_listing(&key, DatabaseId([0xff; 32])).is_none());
        let alias = ObjectKey::new(key.as_str().replace("abab", "ABAB")).unwrap();
        assert!(ObjectCoordinate::from_listing(&alias, owner).is_none());

        let reserved = PhysicalObjectName {
            database_id: Uuid::from_bytes(uuid_bytes(file.database_id).unwrap()),
            sequence: file.seq,
        };
        let alias = ObjectKey::new(reserved.to_string()).unwrap();
        assert!(ObjectCoordinate::from_listing(&alias, owner).is_none());
        let mut expanded = owner.0;
        expanded[0] = 1;
        assert!(ObjectCoordinate::from_listing(&key, DatabaseId(expanded)).is_none());
    }
}
