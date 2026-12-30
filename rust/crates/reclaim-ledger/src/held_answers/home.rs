//! Where the held answers of a database are kept, and the key that names and seals them.

use std::fmt::Write as _;

use bytes::Bytes;
use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use rtdb_storage_encoding::read_token::AnswerHandle;
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record};
use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// The key of the bodies of a lineage's held answers.
struct HeldAnswerKey;

impl KeySource for HeldAnswerKey {
    const DOMAIN: &'static str = "rtdb/held-answer/body/v1";
}

/// How much longer a stored answer is than its body.
pub const ANSWER_SEAL_BYTES: usize = match Record::sealed_size(false, 0) { Some(bytes) => bytes, None => 0 };

/// Where the held answers of one database are kept, and the lineage key that names and seals them.
///
/// A body names the units and the places of the rows that the answer read, so it is stored under a key of the lineage. The
/// same body at the same address gives the same bytes, because a second reader compares what it finds with what it would
/// store. A body that does not open is no answer, also one that an earlier build stored without a key.
///
/// The digest of an answer's body is no part of its object's name. A lister of the bucket could compare it with the digest
/// of a guessed answer until the lease ends, without a read of the body.
#[derive(Clone, Debug)]
pub struct AnswerHome {
    database: Uuid,
    names: ObjectNameKey,
}

impl AnswerHome {
    pub fn new(database: Uuid, names: ObjectNameKey) -> Self { Self { database, names } }

    pub fn database(&self) -> Uuid { self.database }

    /// Every answer held for `database`.
    pub fn directory(database: Uuid) -> Result<ScopedObjectPath> { ScopedObjectPath::new("held-answers", database) }

    /// The object that holds the answer of `handle`. Its cut stays readable, because a floor retires by cut. No body without a
    /// key stands under such a name.
    pub fn key(&self, handle: AnswerHandle) -> Result<ObjectKey> {
        let mut name = format!("{:016x}/", handle.position);
        let address = Sha256::new_with_prefix(b"rtdb/held-answer/sealed-name/v1\0").chain_update(handle.digest).finalize().into();
        for byte in self.names.name(&address) {
            write!(&mut name, "{byte:02x}").map_err(|error| Error::Unsent(error.to_string()))?;
        }
        Self::directory(self.database)?.object(name)
    }

    fn body_key(&self) -> KeyMaterial<HeldAnswerKey> {
        KeyMaterial::new(self.names.name(&Sha256::digest(b"rtdb/held-answer/body-key/v1\0").into()))
    }

    fn binding(key: &ObjectKey) -> Binding { Binding::new("rtdb/held-answer").with_str(key.as_str()) }

    /// The bytes stored under `key` for the answer `body`.
    pub fn seal(&self, key: &ObjectKey, body: &[u8]) -> rtdb_value::error::Result<Bytes> {
        Ok(Record::seal(&self.body_key(), &Self::binding(key), NonceMode::Derived, body)?.into_bytes())
    }

    /// The answer that the bytes `sealed` under `key` hold, if they are one.
    pub fn open(&self, key: &ObjectKey, sealed: &[u8]) -> Option<Bytes> {
        let body = Record::open_bytes(&self.body_key(), &Self::binding(key), sealed).ok()?;
        Some(Bytes::copy_from_slice(&body))
    }
}
