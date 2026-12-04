//! Writes to the plaintext families of [`super::unit_store::KeyFamily`].
//! A [`Passthrough`] is built only by a constructor that fixes its family's root and the precondition the family's writes
//! take, so a plaintext write can name neither a sealed family nor a key in no family, nor choose its own precondition.

use bytes::Bytes;
use uuid::Uuid;

use crate::{Error, ObjectKey, ObjectStore, Precondition, Result};

/// The roots whose objects are revisions of a replaceable value, each created by a claim.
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
    precondition: Precondition,
}

impl Passthrough {
    /// `disposed/<database>`: an empty tombstone.
    pub fn tombstone(database: Uuid) -> Result<Self> {
        Self::publication(format!("disposed/{}", database.simple()))
    }

    /// `db/<database>/roots/<name>`: a root object.
    pub fn root_object(database: Uuid, name: &str) -> Result<Self> {
        Self::publication(format!("db/{database}/roots/{}", segment(name)?))
    }

    /// `<register>/<name>`: one revision of a replaceable value. It is a claim, so of two writers creating the same
    /// revision one loses, even with the same bytes.
    pub fn register_revision(register: Register, name: &str) -> Result<Self> {
        Ok(Self { key: ObjectKey::new(format!("{}/{}", register.root(), segment(name)?))?, precondition: Precondition::Absent })
    }

    /// `family/<database>`: the record of a database's place in its fork family.
    pub fn birth_record(database: Uuid) -> Result<Self> {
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
    pub fn wrapped_token_key(name: &str) -> Result<Self> {
        Self::publication(format!("~rtdb-v1/{}", segment(name)?))
    }

    fn publication(key: String) -> Result<Self> {
        Ok(Self { key: ObjectKey::new(key)?, precondition: Precondition::AbsentOrIdentical })
    }

    pub fn key(&self) -> &ObjectKey {
        &self.key
    }

    /// Writes `bytes` under the family's precondition; a key that fails it reports [`Error::ConflictingObject`].
    pub async fn write(&self, store: &dyn ObjectStore, bytes: Bytes) -> Result<Option<rtdb_types::PhysicalObjectPublication>> {
        store.write(&self.key, bytes, self.precondition).await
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
    use super::*;
    use crate::{MemoryStore, sealing::unit_store::KeyFamily};

    #[test]
    fn each_passthrough_names_its_plaintext_family_and_takes_its_precondition() {
        let database = Uuid::from_u128(7);
        let cases = [
            (Passthrough::tombstone(database).unwrap(), KeyFamily::EmptyTombstone, Precondition::AbsentOrIdentical),
            (Passthrough::root_object(database, "00000000000000000001").unwrap(), KeyFamily::RootOfPositions, Precondition::AbsentOrIdentical),
            (Passthrough::register_revision(Register::Roots, "a/0000000000000001").unwrap(), KeyFamily::RegistryOfNames, Precondition::Absent),
            (Passthrough::register_revision(Register::Lineage, "a/0000000000000001").unwrap(), KeyFamily::ManifestOfIds, Precondition::Absent),
            (Passthrough::register_revision(Register::Unrooted, "a/0000000000000001").unwrap(), KeyFamily::ManifestOfIds, Precondition::Absent),
            (Passthrough::birth_record(database).unwrap(), KeyFamily::ManifestOfIds, Precondition::AbsentOrIdentical),
            (Passthrough::upload_tag("a/b").unwrap(), KeyFamily::UploadTag, Precondition::AbsentOrIdentical),
            (Passthrough::collection("custody-due/a").unwrap(), KeyFamily::CollectionOfNames, Precondition::AbsentOrIdentical),
            (Passthrough::wrapped_token_key("a/b").unwrap(), KeyFamily::WrappedTokenKey, Precondition::AbsentOrIdentical),
        ];
        for (write, family, precondition) in cases {
            assert_eq!(KeyFamily::of(write.key()).unwrap(), family, "{}", write.key());
            assert!(!family.sealed());
            assert_eq!(write.precondition, precondition, "{}", write.key());
        }
        assert!(Passthrough::collection("").is_err());
        assert!(Passthrough::upload_tag("/a").is_err());
    }

    #[tokio::test]
    async fn a_register_revision_is_a_claim_and_a_publication_repeats_with_the_same_bytes() {
        let store = MemoryStore::default();
        let revision = Passthrough::register_revision(Register::Lineage, "a/0000000000000001").unwrap();
        revision.write(&store, Bytes::from_static(b"one")).await.unwrap();
        assert!(matches!(revision.write(&store, Bytes::from_static(b"one")).await, Err(Error::ConflictingObject(_))));

        let record = Passthrough::collection("retired/a").unwrap();
        record.write(&store, Bytes::from_static(b"one")).await.unwrap();
        record.write(&store, Bytes::from_static(b"one")).await.unwrap();
        assert!(matches!(record.write(&store, Bytes::from_static(b"two")).await, Err(Error::ConflictingObject(_))));
    }
}
