//! Directories of the object store that one database alone owns.

use crate::{error::{Error, Result}, key::ObjectKey};
use rtdb_storage_encoding::coord::SpaceId;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scoped_path_step;

/// A directory whose every object belongs to `database`.
///
/// Its constructors take the name of a family and write the database's component themselves, so no caller can hand over the
/// directory of a whole family, or that of another database under this one's name. The directories of two databases in one
/// family hold no common object. [`Self::object`] is the one way from a name to a key: the name is relative, and says
/// nothing of the database.
///
/// A bare key is no such directory:
///
/// ```compile_fail,E0308
/// use rtdb_unit_contract::ObjectKey;
/// use rtdb_unit_contract::scoped_path::ScopedObjectPath;
/// fn sweep(_: ScopedObjectPath) {}
/// sweep(ObjectKey::new("data/domain/adapter-seals").unwrap());
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedObjectPath {
    database: Uuid,
    path: ObjectKey,
}

impl ScopedObjectPath {
    /// The directory of `database` in `family`, named by its id without hyphens.
    pub fn new(family: impl rtdb_value::error::Wording, database: Uuid) -> Result<Self> {
        Self::named(family, database, database.simple().to_string())
    }

    /// The directory of `database` in `family`, named by its id with hyphens.
    pub fn hyphenated(family: impl rtdb_value::error::Wording, database: Uuid) -> Result<Self> {
        Self::named(family, database, database.hyphenated().to_string())
    }

    /// The directory of `database` in `family`, named by its catalog space.
    pub fn catalog(family: impl rtdb_value::error::Wording, database: Uuid) -> Result<Self> {
        Self::named(family, database, rtdb_storage_encoding::ordered_hex::hex_bytes(&SpaceId::catalog(database.into()).0))
    }

    fn named(family: impl rtdb_value::error::Wording, database: Uuid, component: String) -> Result<Self> {
        Ok(Self { database, path: ObjectKey::new(family)?.join(&ObjectKey::new(component)?)? })
    }

    pub fn database(&self) -> Uuid { self.database }

    pub fn key(&self) -> &ObjectKey { &self.path }

    pub fn into_key(self) -> ObjectKey { self.path }

    /// The key of the object that this directory holds as `name`.
    pub fn object(&self, name: impl rtdb_value::error::Wording) -> Result<ObjectKey> { self.path.join(&ObjectKey::new(name)?) }

    /// The name that `key` has in this directory, or `None` for a key outside it. Takes the text of a key, which a stored
    /// record may hold.
    pub fn name<'a>(&self, key: &'a str) -> Option<&'a str> {
        key.get(scoped_path_step::name_start(key.as_bytes(), self.path.as_str().as_bytes())?..)
    }

    /// `key`, listed under this directory, as an object of its database. Refuses a key that lies elsewhere.
    pub fn admit(&self, key: ObjectKey) -> Result<ObjectKey> {
        if key.is_under(&self.path) { Ok(key) } else { Err(Error::InvalidInventory { key: key.to_string() }) }
    }
}

impl std::fmt::Display for ScopedObjectPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { std::fmt::Display::fmt(&self.path, f) }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: Uuid = Uuid::from_u128(1);
    const OTHER: Uuid = Uuid::from_u128(2);

    #[test]
    fn a_directory_ends_in_the_name_of_its_database() {
        assert_eq!(ScopedObjectPath::new("held-answers", OWN).unwrap().to_string(), format!("held-answers/{}", OWN.simple()));
        assert_eq!(ScopedObjectPath::hyphenated("db", OWN).unwrap().to_string(), format!("db/{OWN}"));
        let space = rtdb_storage_encoding::ordered_hex::hex_bytes(&SpaceId::catalog(OWN.into()).0);
        assert_eq!(ScopedObjectPath::catalog("catalog", OWN).unwrap().to_string(), format!("catalog/{space}"));
        for family in ["", "/db", "db/", "keys", "a/../b"] {
            assert!(ScopedObjectPath::new(family, OWN).is_err(), "{family:?}");
        }
    }

    #[test]
    fn a_name_is_relative_and_returns_from_its_key() {
        let [own, other] = [OWN, OTHER].map(|database| ScopedObjectPath::new("data/d/adapter-seals", database).unwrap());
        let key = own.object("restores/1").unwrap();
        assert_eq!(key.as_str(), format!("data/d/adapter-seals/{}/restores/1", OWN.simple()));
        assert_eq!(own.name(key.as_str()), Some("restores/1"));
        assert_eq!(other.name(key.as_str()), None);
        assert_ne!(other.object("restores/1").unwrap(), key);
        assert_eq!(own.name(own.key().as_str()), None);
        for name in ["", "/restores", "../x", "a//b"] {
            assert!(own.object(name).is_err(), "{name:?}");
        }
    }

    #[test]
    fn a_directory_admits_its_own_objects_and_none_of_another_database() {
        let [own, other] = [OWN, OTHER].map(|database| ScopedObjectPath::hyphenated("db", database).unwrap());
        let root = own.object("roots/1").unwrap();
        assert_eq!(own.admit(root.clone()).unwrap(), root);
        assert!(matches!(other.admit(root.clone()), Err(Error::InvalidInventory { key }) if key == root.as_str()));
        let beside = ObjectKey::new(format!("db/{OWN}0/roots/1")).unwrap();
        assert!(own.admit(beside).is_err());
    }
}
