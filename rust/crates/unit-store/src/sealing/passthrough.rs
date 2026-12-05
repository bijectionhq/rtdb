//! Writes to the plaintext families of [`crate::unit_name::KeyFamily`].
//! A [`Passthrough`] is built only by a constructor that fixes its family's root, so a plaintext write can name neither a
//! sealed family nor a key in no family. Every plaintext object is a publication: a write repeats over identical bytes and
//! conflicts over any other.

use bytes::Bytes;
use uuid::Uuid;

use rtdb_store::Condition;
use rtdb_store::{error::Error, key::ObjectKey, error::Result};
use crate::ObjectStore;

/// The roots whose objects are revisions of a replaceable value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Register {
    /// `roots/`: the root registry.
    Roots,
    /// `lineage/`: fork-family manifests.
    Lineage,
    /// `unrooted/`: unrooted-publication manifests.
    Unrooted,
}

impl Register {
    pub fn root(self) -> &'static str {
        match self {
            Self::Roots => "roots",
            Self::Lineage => "lineage",
            Self::Unrooted => "unrooted",
        }
    }
}

/// One write to a plaintext family.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Passthrough {
    key: ObjectKey,
}

impl Passthrough {
    /// `disposed/<database>/<version>`: one publication of a disposal tombstone.
    pub fn tombstone(database: Uuid, version: Uuid) -> Result<Self> {
        Self::publication(format!("disposed/{}/{}", database.simple(), version.simple()))
    }

    /// `db/<database>/roots/<name>`: a root object.
    pub fn root_object(database: Uuid, name: &str) -> Result<Self> {
        Self::publication(format!("db/{database}/roots/{}", segment(name)?))
    }

    /// `<register>/<name>`: one revision of a replaceable value. A register holds values, not leases: a writer that
    /// finds its exact bytes already there has written the same value.
    pub(crate) fn register_revision(register: Register, name: &str) -> Result<Self> {
        Self::publication(format!("{}/{}", register.root(), segment(name)?))
    }

    /// `family/<database>`: the record of a database's place in its fork family.
    pub(crate) fn birth_record(database: Uuid) -> Result<Self> {
        Self::publication(format!("family/{}", database.simple()))
    }

    /// `tags/<name>`: an empty upload tag.
    pub fn upload_tag(name: &str) -> Result<Self> {
        Self::publication(format!("tags/{}", segment(name)?))
    }

    /// `collection/<name>`: a collection record of names and positions.
    pub fn collection(name: &str) -> Result<Self> {
        Self::publication(format!("collection/{}", segment(name)?))
    }

    /// `~rtdb-v1/<name>`: a token key the key service wrapped.
    pub(crate) fn wrapped_token_key(name: &str) -> Result<Self> {
        Self::publication(format!("~rtdb-v1/{}", segment(name)?))
    }

    fn publication(key: String) -> Result<Self> {
        Ok(Self { key: ObjectKey::new(key)? })
    }

    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Writes `bytes`; a key holding other bytes reports [`Error::ConflictingObject`].
    pub async fn write(&self, store: &dyn ObjectStore, bytes: Bytes) -> Result<Option<rtdb_value::position::PhysicalObjectPublication>> {
        store.put_if(&self.key, bytes, Condition::AbsentOrIdentical).await?.publication(&self.key)
    }
}

fn segment(name: &str) -> Result<&str> {
    if name.is_empty() || name.starts_with('/') {
        return Err(Error::InvalidKey(name.to_owned()));
    }
    Ok(name)
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;
    use crate::memory_store::MemoryStore;
    use crate::unit_name::KeyFamily;

    #[test]
    fn each_passthrough_names_its_plaintext_family() {
        let database = Uuid::from_u128(7);
        let cases = [
            (Passthrough::tombstone(database, Uuid::from_u128(8)).unwrap(), KeyFamily::DisposalTombstone),
            (Passthrough::root_object(database, "00000000000000000001").unwrap(), KeyFamily::RootOfPositions),
            (Passthrough::register_revision(Register::Roots, "a/0000000000000001").unwrap(), KeyFamily::RegistryOfNames),
            (Passthrough::register_revision(Register::Lineage, "a/0000000000000001").unwrap(), KeyFamily::ManifestOfIds),
            (Passthrough::register_revision(Register::Unrooted, "a/0000000000000001").unwrap(), KeyFamily::ManifestOfIds),
            (Passthrough::birth_record(database).unwrap(), KeyFamily::ManifestOfIds),
            (Passthrough::upload_tag("a/b").unwrap(), KeyFamily::UploadTag),
            (Passthrough::collection("custody-due/a").unwrap(), KeyFamily::CollectionOfNames),
            (Passthrough::wrapped_token_key("a/b").unwrap(), KeyFamily::WrappedTokenKey),
        ];
        for (write, family) in cases {
            assert_eq!(KeyFamily::of(write.key()).unwrap(), family, "{}", write.key());
            assert!(!family.sealed());
        }
        assert!(Passthrough::collection("").is_err());
        assert!(Passthrough::upload_tag("/a").is_err());
    }

    #[tokio::test]
    async fn a_passthrough_write_repeats_over_its_own_bytes_and_conflicts_over_others() {
        let store = MemoryStore::default();
        for write in [Passthrough::register_revision(Register::Lineage, "a/0000000000000001").unwrap(), Passthrough::collection("retired/a").unwrap()] {
            write.write(&store, Bytes::from_static(b"one")).await.unwrap();
            write.write(&store, Bytes::from_static(b"one")).await.unwrap();
            assert!(matches!(write.write(&store, Bytes::from_static(b"two")).await, Err(Error::ConflictingObject(_))), "{}", write.key());
        }
    }
}
