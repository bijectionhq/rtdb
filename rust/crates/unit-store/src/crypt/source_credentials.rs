//! External sources' credentials, kept in the storage domain's key home.
//!
//! A credential is named by a [`CredentialRef`] and kept beside the key home's own objects, in its two buckets, at
//! `source-credentials/<domain>/<name>`. Each holds a random data key wrapped by the key home's KMS and the credential
//! sealed under that key, both bound to the domain and the name, so the fold, a checkpoint, a fork child and every
//! request that declares a source carry the name and never the secret. A credential is the domain's, not a lineage's:
//! a create names its source's credential before the database, and so its lineage, exists.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut, BufMut};
use keyhome::{Key32, KeyBucket, Kms};
use rtdb_types::source::CredentialRef;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

/// A source's credential, dereferenced from the key home: the connection its kind opens, secret included, encoded by that
/// kind. Zeroed when dropped, and never printed.
pub struct SourceSecret(zeroize::Zeroizing<Vec<u8>>);

impl SourceSecret {
    pub fn new(bytes: Vec<u8>) -> Self { Self(zeroize::Zeroizing::new(bytes)) }

    pub fn expose(&self) -> &[u8] { &self.0 }
}

impl std::fmt::Debug for SourceSecret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("SourceSecret([redacted])") }
}

/// Where a source factory dereferences a binding's [`CredentialRef`]: the storage domain's key home.
#[async_trait]
pub trait SourceCredentials: Send + Sync {
    /// The credential `credential` names; refuses `rtdb/source-credential` when it names no key-home entry.
    async fn dereference(&self, credential: &CredentialRef) -> Result<SourceSecret>;
}

const MAGIC: &[u8; 8] = b"RTDBSC1\0";

/// Passive: the domain's source credentials, read from and written to the key home's buckets.
pub struct KeyHomeSourceCredentials {
    domain: String,
    primary: Arc<dyn KeyBucket>,
    secondary: Arc<dyn KeyBucket>,
    kms: Arc<dyn Kms>,
}

impl KeyHomeSourceCredentials {
    /// The source credentials of `domain`, over the key home's `primary` and `secondary` buckets and its `kms`.
    pub fn new(domain: &str, primary: Arc<dyn KeyBucket>, secondary: Arc<dyn KeyBucket>, kms: Arc<dyn Kms>) -> Result<Self> {
        if domain.is_empty() || domain.contains('/') {
            return Err(Anomaly::incorrect("rtdb/source-credential", format!("The key-home domain {domain:?} is not one path segment")));
        }
        Ok(Self { domain: domain.to_owned(), primary, secondary, kms })
    }

    fn path(&self, credential: &CredentialRef) -> Result<String> {
        let name = credential.key_home_name();
        if name.contains('/') || name.chars().any(char::is_control) {
            return Err(Anomaly::incorrect("rtdb/source-credential", format!("{name:?} is not a key-home credential name")));
        }
        Ok(format!("source-credentials/{}/{name}", self.domain))
    }

    fn context(&self, credential: &CredentialRef) -> Vec<u8> {
        [b"rtdb/source-credential/v1/", self.domain.as_bytes(), b"/", credential.key_home_name().as_bytes()].concat()
    }

    /// Stores `secret` as `credential`, in both buckets, replacing what it held: the operator's provisioning and
    /// rotation. A running source reads the new credential when it next opens.
    pub async fn put(&self, credential: &CredentialRef, secret: &SourceSecret) -> Result<()> {
        let path = self.path(credential)?;
        let context = self.context(credential);
        let key = Key32::random().map_err(key_home)?;
        let wrapped = self.kms.wrap(&context, &key).await.map_err(key_home)?;
        let sealed = keyhome::seal(&key, &context, secret.expose()).map_err(key_home)?;
        let length = u32::try_from(wrapped.len()).map_err(|_| Anomaly::fault("rtdb/key-home", "A wrapped key exceeds its length field"))?;
        let mut bytes = BytesMut::with_capacity(MAGIC.len() + 4 + wrapped.len() + sealed.len());
        bytes.put_slice(MAGIC);
        bytes.put_u32(length);
        bytes.put_slice(&wrapped);
        bytes.put_slice(&sealed);
        let bytes = bytes.freeze();
        self.primary.put(&path, bytes.clone(), None).await.map_err(key_home)?;
        self.secondary.put(&path, bytes, None).await.map_err(key_home)?;
        Ok(())
    }

    async fn stored(&self, path: &str) -> Result<Option<Bytes>> {
        let found = match self.primary.get(path).await {
            Ok(found) => found,
            Err(keyhome::Error::Unavailable(_)) => self.secondary.get(path).await.map_err(key_home)?,
            Err(error) => return Err(key_home(error)),
        };
        Ok(found.map(|(bytes, _)| bytes))
    }
}

#[async_trait]
impl SourceCredentials for KeyHomeSourceCredentials {
    async fn dereference(&self, credential: &CredentialRef) -> Result<SourceSecret> {
        let path = self.path(credential)?;
        let Some(bytes) = self.stored(&path).await? else {
            return Err(Anomaly::incorrect("rtdb/source-credential",
                format!("The source credential {} names no key-home entry", credential.key_home_name())));
        };
        let corrupt = || Anomaly::fault("rtdb/key-home", format!("The source credential {} is malformed", credential.key_home_name()));
        let rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(corrupt)?;
        let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
        let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| corrupt())?;
        if rest.len() < length { return Err(corrupt()); }
        let (wrapped, sealed) = rest.split_at(length);
        let context = self.context(credential);
        let key = self.kms.unwrap(&context, wrapped).await.map_err(key_home)?;
        Ok(SourceSecret::new(keyhome::open(&key, &context, sealed).map_err(key_home)?))
    }
}

fn key_home(error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Unavailable(_) | keyhome::Error::Busy(_) | keyhome::Error::Conflict => Anomaly::new(AnomalyCategory::Unavailable,
            "rtdb/key-home", format!("The key home gives no source credential: {error}")),
        error => Anomaly::fault("rtdb/key-home", format!("The key home gives no source credential: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use keyhome::{MemoryKeyBucket, MemoryKms};

    use super::*;

    fn credentials(domain: &str, primary: &Arc<MemoryKeyBucket>, secondary: &Arc<MemoryKeyBucket>) -> KeyHomeSourceCredentials {
        let kms: Arc<dyn Kms> = Arc::new(MemoryKms::new(Key32::new([3; 32])));
        KeyHomeSourceCredentials::new(domain, Arc::clone(primary) as Arc<dyn KeyBucket>, Arc::clone(secondary) as Arc<dyn KeyBucket>, kms).unwrap()
    }

    #[tokio::test]
    async fn a_put_credential_dereferences_to_its_secret_and_the_buckets_hold_no_plaintext() {
        let (primary, secondary) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let home = credentials("d", &primary, &secondary);
        let name = CredentialRef::new("orders-pg").unwrap();
        home.put(&name, &SourceSecret::new(b"hunter2".to_vec())).await.unwrap();
        assert_eq!(home.dereference(&name).await.unwrap().expose(), b"hunter2");
        for bucket in [&primary, &secondary] {
            assert_eq!(bucket.paths(), ["source-credentials/d/orders-pg"]);
            let (stored, _) = bucket.get("source-credentials/d/orders-pg").await.unwrap().unwrap();
            assert!(!stored.windows(7).any(|window| window == b"hunter2"));
        }
        home.put(&name, &SourceSecret::new(b"rotated".to_vec())).await.unwrap();
        assert_eq!(home.dereference(&name).await.unwrap().expose(), b"rotated", "a put replaces the credential");
    }

    #[tokio::test]
    async fn a_credential_names_one_entry_of_its_own_domain() {
        let (primary, secondary) = (Arc::new(MemoryKeyBucket::new("a")), Arc::new(MemoryKeyBucket::new("b")));
        let name = CredentialRef::new("orders-pg").unwrap();
        credentials("d", &primary, &secondary).put(&name, &SourceSecret::new(b"secret".to_vec())).await.unwrap();
        let missing = credentials("d", &primary, &secondary).dereference(&CredentialRef::new("absent").unwrap()).await.unwrap_err();
        assert_eq!((missing.code.as_str(), missing.category), ("rtdb/source-credential", AnomalyCategory::Incorrect));
        let other = credentials("e", &primary, &secondary).dereference(&name).await.unwrap_err();
        assert_eq!(other.code, "rtdb/source-credential", "another domain's home holds no such entry");
        let nested = credentials("d", &primary, &secondary).dereference(&CredentialRef::new("a/b").unwrap()).await.unwrap_err();
        assert_eq!(nested.code, "rtdb/source-credential");
    }
}
