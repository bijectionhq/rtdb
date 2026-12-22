//! Directories of the object store that one database alone owns.

use rtdb_blob::{error::{Error, Result}, key::ObjectKey};
use rtdb_value::coord::SpaceId;
use uuid::Uuid;

/// A directory whose every object belongs to `database`.
///
/// Its last component names the database, so it is no directory of a whole family, and the directories of two databases in
/// one family hold no common object. [`Self::admit`] takes from a listing only what lies under it.
///
/// A bare key is no such directory:
///
/// ```compile_fail,E0308
/// use rtdb_blob::ObjectKey;
/// use rtdb_unit_store::scoped_path::ScopedObjectPath;
/// fn sweep(_: ScopedObjectPath) {}
/// sweep(ObjectKey::new("data/domain/adapter-seals").unwrap());
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedObjectPath {
    database: Uuid,
    path: ObjectKey,
}

impl ScopedObjectPath {
    /// `path` as a directory of `database`. Refuses one whose last component is neither the id of `database` nor the name
    /// of its catalog space.
    pub fn directory(database: Uuid, path: impl Into<String>) -> Result<Self> {
        let path = ObjectKey::new(path)?;
        let last = path.as_str().rsplit('/').next().unwrap_or_default();
        let named = last == database.simple().to_string() || last == database.hyphenated().to_string()
            || last == rtdb_value::ordered_hex::hex_bytes(&SpaceId::catalog(database.into()).0);
        if named { Ok(Self { database, path }) } else { Err(Error::InvalidInventory { key: path.to_string() }) }
    }

    pub fn database(&self) -> Uuid { self.database }

    pub fn key(&self) -> &ObjectKey { &self.path }

    pub fn into_key(self) -> ObjectKey { self.path }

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
    fn a_directory_that_does_not_end_in_its_database_is_refused() {
        for path in ["data/d/adapter-seals".to_owned(), format!("db/{OTHER}"), format!("held-answers/{}", OTHER.simple()),
            format!("db/{OWN}/roots"), format!("held-answers/{}0", OWN.simple())]
        {
            assert!(matches!(ScopedObjectPath::directory(OWN, path.clone()), Err(Error::InvalidInventory { key }) if key == path));
        }
        for path in [format!("db/{OWN}"), format!("held-answers/{}", OWN.simple())] {
            assert_eq!(ScopedObjectPath::directory(OWN, path.clone()).unwrap().to_string(), path);
        }
    }

    #[test]
    fn a_directory_admits_its_own_objects_and_none_of_another_database() {
        let [own, other] = [OWN, OTHER].map(|database| ScopedObjectPath::directory(database, format!("db/{database}")).unwrap());
        let root = ObjectKey::new(format!("db/{OWN}/roots/1")).unwrap();
        assert_eq!(own.admit(root.clone()).unwrap(), root);
        assert!(matches!(other.admit(root.clone()), Err(Error::InvalidInventory { key }) if key == root.as_str()));
        let beside = ObjectKey::new(format!("db/{OWN}0/roots/1")).unwrap();
        assert!(own.admit(beside).is_err());
    }
}
