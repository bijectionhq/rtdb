//! Writes to the plaintext families of [`crate::unit_name::KeyFamily`].
//! A [`Passthrough`] is built only by a constructor that fixes its family's root, so a plaintext write can name neither a
//! sealed family nor a key in no family. Every plaintext object is a publication: a write repeats over identical bytes and
//! conflicts over any other.

#[path = "passthrough_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod passthrough_step;
use passthrough_step as step;

use crate::unit_store::UnitStore;
use bytes::Bytes;
use uuid::Uuid;

use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use rtdb_value::error::{Anomaly, Code};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_frame;
use record_frame::Unread;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod root_name;
use root_name::RootName;

/// The roots whose objects are registers: replaceable values and their index entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Register {
    /// `lineage/`: fork-family manifests.
    Lineage,
}

impl Register {
    pub fn root(self) -> &'static str {
        match self {
            Self::Lineage => "lineage",
        }
    }
}

/// One write to a plaintext family.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Passthrough {
    key: ObjectKey,
}

impl Passthrough {
    /// `db/<database>/roots`: the directory of every root object of a database, its birth root and those its writers cut.
    pub fn roots(database: Uuid) -> Result<ObjectKey> { ObjectKey::new(format!("db/{database}/roots")) }

    /// `db/<database>/roots/<name>`: a root object.
    pub fn root_object(database: Uuid, name: &RootName) -> Result<Self> {
        Self::publication(format!("{}/{}", Self::roots(database)?, root_name::write(name)))
    }

    /// An object under a name that no writer gives a root.
    #[cfg(any(test, feature = "test-support"))]
    pub fn misnamed_root(database: Uuid, name: &str) -> Result<Self> {
        Self::publication(format!("{}/{}", Self::roots(database)?, segment(name)?))
    }

    /// The one root object a database is born with, written before any writer of it exists.
    pub fn birth_root(database: Uuid) -> Result<Self> { Self::root_object(database, &RootName::Birth) }

    /// The copy that the holder of the head's `version` stores of a birth root whose object does not open. A stored name is
    /// never written over, so the copy takes a name of its own, below every root a writer can name.
    pub fn birth_copy(database: Uuid, version: u64) -> Result<Self> {
        Self::root_object(database, &RootName::BirthCopy { version })
    }

    /// `<register>/<name>`: one register object, replaced only by tag-CAS, or an index entry written once.
    pub fn register_entry(register: Register, name: &str) -> Result<Self> {
        Self::publication(format!("{}/{}", register.root(), segment(name)?))
    }

    /// `family/<database>`: the record of a database's place in its fork family.
    pub fn birth_record(database: Uuid) -> Result<Self> {
        Self::publication(format!("family/{}", database.simple()))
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
    pub async fn write(&self, store: &UnitStore, bytes: Bytes) -> Result<()> {
        store.put(&self.key, bytes).await
    }
}

/// Deletes `key`, treating an already absent object as deleted.
pub async fn delete_missing_ok(store: &UnitStore, key: &ObjectKey) -> rtdb_value::error::Result<()> {
    crate::answer_step::found(store.delete(key).await)?;
    Ok(())
}

/// `body` behind the leading byte that names its record format (L8).
pub fn framed(format: u8, body: &[u8]) -> Bytes {
    Bytes::from(record_frame::write(format, body))
}

/// The body of a record `what` framed at `format`, refusing a record of any other format before reading its body.
/// `unknown` is the record family's own code for a format this node does not know; an empty record is
/// [`crate::errors::EMPTY_RECORD`].
pub fn unframed<'a>(bytes: &'a [u8], format: u8, unknown: Code, what: &str) -> rtdb_value::error::Result<&'a [u8]> {
    match record_frame::read(bytes, format) {
        Ok(body) => Ok(body),
        Err(Unread::Foreign(found)) => Err(Anomaly::from_code(unknown, format!("{what} format {found} is not known to this node"))),
        Err(Unread::Empty) => Err(Anomaly::from_code(crate::errors::EMPTY_RECORD, format!("{what} is empty"))),
    }
}

fn segment(name: &str) -> Result<&str> {
    if !step::valid_segment(name.as_bytes().first().copied()) {
        return Err(Error::InvalidKey(name.to_owned()));
    }
    Ok(name)
}

/// Delays retries after a conditional write loses. The first attempt has no delay.
pub struct CasBackoff {
    clock: std::sync::Arc<dyn bijection_effects::Monotonic>,
    jitter: u64,
    ceiling_ms: u64,
}

impl CasBackoff {
    pub(crate) fn new(clock: std::sync::Arc<dyn bijection_effects::Monotonic>, jitter: u64) -> Self {
        Self { clock, jitter, ceiling_ms: 0 }
    }

    pub async fn wait(&mut self) {
        let ceiling = self.ceiling_ms;
        self.ceiling_ms = step::next_ceiling(ceiling);
        if !step::needs_delay(ceiling) { return; }
        self.jitter = step::advance_seed(self.jitter);
        let first = step::mix_first(self.jitter).wrapping_mul(0xbf58476d1ce4e5b9);
        let second = step::mix_second(first).wrapping_mul(0x94d049bb133111eb);
        let delay = step::delay_ms(ceiling, step::mix_last(second));
        self.clock.sleep(std::time::Duration::from_millis(delay)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unit_name::KeyFamily;

    #[test]
    fn each_passthrough_names_its_plaintext_family() {
        let database = Uuid::from_u128(7);
        let cases = [
            (Passthrough::root_object(database, &RootName::Birth).unwrap(), KeyFamily::RootOfPositions),
            (Passthrough::register_entry(Register::Lineage, "a/0000000000000001").unwrap(), KeyFamily::ManifestOfIds),
            (Passthrough::birth_record(database).unwrap(), KeyFamily::ManifestOfIds),
            (Passthrough::wrapped_token_key("a/b").unwrap(), KeyFamily::WrappedTokenKey),
        ];
        for (write, family) in cases {
            assert_eq!(KeyFamily::of(write.key()).unwrap(), family, "{}", write.key());
            assert!(!family.sealed());
        }
        assert!(Passthrough::wrapped_token_key("").is_err());
        assert!(Passthrough::wrapped_token_key("/a").is_err());
    }

    #[test]
    fn retries_keep_the_first_attempt_free_and_cap_the_delay() {
        let mut ceiling = 0;
        for next in [2, 4, 8, 16, 32, 64, 64] {
            assert_eq!(step::needs_delay(ceiling), ceiling != 0);
            ceiling = step::next_ceiling(ceiling);
            assert_eq!(ceiling, next);
            assert_eq!(step::delay_ms(ceiling, 0), ceiling / 2);
            assert_eq!(step::delay_ms(ceiling, ceiling / 2), ceiling);
        }
    }

    #[test]
    fn a_framed_record_reads_back_only_at_its_own_format() {
        const TEST_FORMAT: Code = Code::new("rtdb/test-format", rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported));
        let bytes = framed(1, b"body");
        assert_eq!(unframed(&bytes, 1, TEST_FORMAT, "A test record").unwrap(), b"body");
        let refused = unframed(&bytes, 2, TEST_FORMAT, "A test record").unwrap_err();
        assert_eq!((refused.kind, refused.code.name), (rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::Unsupported), "rtdb/test-format"));
        let empty = unframed(&[], 1, TEST_FORMAT, "A test record").unwrap_err();
        assert_eq!(empty.code, crate::errors::EMPTY_RECORD);
        assert!(empty.is(&crate::errors::EMPTY_RECORD.kind));
    }

    #[tokio::test]
    async fn a_passthrough_write_repeats_over_its_own_bytes_and_conflicts_over_others() {
        let store = crate::memory::units();
        for write in [Passthrough::register_entry(Register::Lineage, "a/0000000000000001").unwrap(), Passthrough::wrapped_token_key("retired/a").unwrap()] {
            write.write(&store, Bytes::from_static(b"one")).await.unwrap();
            write.write(&store, Bytes::from_static(b"one")).await.unwrap();
            assert!(matches!(write.write(&store, Bytes::from_static(b"two")).await, Err(Error::ConflictingObject(_))), "{}", write.key());
        }
    }
}
