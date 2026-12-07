//! Generic domain-scoped named secrets stored as `rtdb-seal::Record` under a KMS-wrapped key
//! (Pass L §2, §3.4, I01-45).
//!
//! Secrets live in the storage domain's key home buckets at `secrets/<domain>/<name>`. Pass F
//! names external-source secrets; `rtdb-keys` holds no source-specific knowledge.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{BufMut, Bytes, BytesMut};
use keyhome::{Key32, KeyBucket, Kms};
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_effects::Entropy;
use rtdb_seal::{Binding, KeyMaterial, NonceMode, Record, Sealed};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::sources::SecretVaultKey;

/// One named secret retrieved from a [`SecretVault`]. Zeroed on drop and redacted in `Debug`.
pub struct Secret(zeroize::Zeroizing<Vec<u8>>);

impl Secret {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(zeroize::Zeroizing::new(bytes))
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Secret([redacted])")
    }
}

/// Passive port: dereferences a domain-scoped named secret.
#[async_trait]
pub trait SecretVault: Send + Sync {
    /// Returns the secret bound to `name`, or refuses `rtdb/source-credential` when absent.
    async fn dereference(&self, name: &str) -> Result<Secret>;
}

const MAGIC: &[u8; 8] = b"RTDBSV1\0";

struct SystemEntropy(SystemRandom);

impl Entropy for SystemEntropy {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        self.0
            .fill(dest)
            .map_err(|_| Anomaly::fault("rtdb.crypt/randomness", "System randomness unavailable"))
    }

    fn draw_u64(&self) -> Result<u64> {
        let mut bytes = [0u8; 8];
        self.fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
}

/// Passive: domain-scoped named secrets sealed as [`Record`] under KMS-wrapped [`SecretVaultKey`]
/// data keys and stored in the domain's primary and secondary key-home buckets.
pub struct KeyHomeSecretVault {
    domain: String,
    primary: Arc<dyn KeyBucket>,
    secondary: Arc<dyn KeyBucket>,
    kms: Arc<dyn Kms>,
}

impl KeyHomeSecretVault {
    pub fn new(
        domain: &str,
        primary: Arc<dyn KeyBucket>,
        secondary: Arc<dyn KeyBucket>,
        kms: Arc<dyn Kms>,
    ) -> Result<Self> {
        if domain.is_empty() || domain.contains('/') {
            return Err(Anomaly::incorrect(
                "rtdb/source-credential",
                format!("The key-home domain {domain:?} is not one path segment"),
            ));
        }
        Ok(Self {
            domain: domain.to_owned(),
            primary,
            secondary,
            kms,
        })
    }

    fn path(&self, name: &str) -> Result<String> {
        if name.is_empty() || name.contains('/') || name.chars().any(char::is_control) {
            return Err(Anomaly::incorrect(
                "rtdb/source-credential",
                format!("{name:?} is not a key-home secret name"),
            ));
        }
        Ok(format!("secrets/{}/{name}", self.domain))
    }

    fn kms_context(&self, name: &str) -> Vec<u8> {
        [
            b"rtdb/secret-vault/v1/",
            self.domain.as_bytes(),
            b"/",
            name.as_bytes(),
        ]
        .concat()
    }

    fn record_binding(&self, name: &str) -> Binding {
        Binding::new("rtdb/secret-vault/v1")
            .with_str(&self.domain)
            .with_str(name)
    }

    /// Stores `secret` under `name` in both key-home buckets, replacing any previous value.
    pub async fn put(&self, name: &str, secret: &Secret) -> Result<()> {
        let path = self.path(name)?;
        let context = self.kms_context(name);
        let entropy = SystemEntropy(SystemRandom::new());
        let data_key = KeyMaterial::<SecretVaultKey>::random(&entropy)?;
        let wrapped = self
            .kms
            .wrap(&context, &Key32::new(*data_key.expose()))
            .await
            .map_err(key_home)?;
        let binding = self.record_binding(name);
        let sealed = Record::seal(
            &data_key,
            &binding,
            NonceMode::Random(&entropy),
            secret.expose(),
        )?;
        let length = u32::try_from(wrapped.len())
            .map_err(|_| Anomaly::fault("rtdb/key-home", "A wrapped key exceeds its length field"))?;
        let mut bytes = BytesMut::with_capacity(MAGIC.len() + 4 + wrapped.len() + sealed.len());
        bytes.put_slice(MAGIC);
        bytes.put_u32(length);
        bytes.put_slice(&wrapped);
        bytes.put_slice(sealed.as_bytes());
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
impl SecretVault for KeyHomeSecretVault {
    async fn dereference(&self, name: &str) -> Result<Secret> {
        let path = self.path(name)?;
        let Some(bytes) = self.stored(&path).await? else {
            return Err(Anomaly::incorrect(
                "rtdb/source-credential",
                format!("The secret {name} names no key-home entry"),
            ));
        };
        let corrupt = || Anomaly::fault("rtdb/key-home", format!("The secret {name} is malformed"));
        let rest = bytes.strip_prefix(MAGIC.as_slice()).ok_or_else(corrupt)?;
        let (length, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
        let length = usize::try_from(u32::from_be_bytes(*length)).map_err(|_| corrupt())?;
        if rest.len() < length {
            return Err(corrupt());
        }
        let (wrapped, sealed) = rest.split_at(length);
        let context = self.kms_context(name);
        let key = self.kms.unwrap(&context, wrapped).await.map_err(key_home)?;
        let material = KeyMaterial::<SecretVaultKey>::new(*key.as_bytes());
        let binding = self.record_binding(name);
        let plaintext = Record::open(
            &material,
            &binding,
            &Sealed::<SecretVaultKey>::from_bytes(sealed.to_vec()),
        )
        .map_err(|_| corrupt())?;
        Ok(Secret::new(plaintext.to_vec()))
    }
}

fn key_home(error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Unavailable(_) | keyhome::Error::Busy(_) | keyhome::Error::Conflict => {
            Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb/key-home",
                format!("The key home gives no secret: {error}"),
            )
        }
        error => Anomaly::fault("rtdb/key-home", format!("The key home gives no secret: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use keyhome::{MemoryKeyBucket, MemoryKms};

    use super::*;

    fn vault(
        domain: &str,
        primary: &Arc<MemoryKeyBucket>,
        secondary: &Arc<MemoryKeyBucket>,
    ) -> KeyHomeSecretVault {
        let kms: Arc<dyn Kms> = Arc::new(MemoryKms::new(Key32::new([3; 32])));
        KeyHomeSecretVault::new(
            domain,
            Arc::clone(primary) as Arc<dyn KeyBucket>,
            Arc::clone(secondary) as Arc<dyn KeyBucket>,
            kms,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_put_secret_dereferences_and_buckets_hold_no_plaintext() {
        let (primary, secondary) = (
            Arc::new(MemoryKeyBucket::new("a")),
            Arc::new(MemoryKeyBucket::new("b")),
        );
        let home = vault("d", &primary, &secondary);
        home.put("orders-pg", &Secret::new(b"hunter2".to_vec()))
            .await
            .unwrap();
        assert_eq!(home.dereference("orders-pg").await.unwrap().expose(), b"hunter2");
        for bucket in [&primary, &secondary] {
            assert_eq!(bucket.paths(), ["secrets/d/orders-pg"]);
            let (stored, _) = bucket.get("secrets/d/orders-pg").await.unwrap().unwrap();
            assert!(!stored.windows(7).any(|window| window == b"hunter2"));
        }
        home.put("orders-pg", &Secret::new(b"rotated".to_vec()))
            .await
            .unwrap();
        assert_eq!(home.dereference("orders-pg").await.unwrap().expose(), b"rotated");
    }

    #[tokio::test]
    async fn a_secret_is_domain_scoped_and_refuses_invalid_names() {
        let (primary, secondary) = (
            Arc::new(MemoryKeyBucket::new("a")),
            Arc::new(MemoryKeyBucket::new("b")),
        );
        vault("d", &primary, &secondary)
            .put("orders-pg", &Secret::new(b"secret".to_vec()))
            .await
            .unwrap();
        let missing = vault("d", &primary, &secondary)
            .dereference("absent")
            .await
            .unwrap_err();
        assert_eq!(
            (missing.code.as_str(), missing.category),
            ("rtdb/source-credential", AnomalyCategory::Incorrect)
        );
        let other = vault("e", &primary, &secondary)
            .dereference("orders-pg")
            .await
            .unwrap_err();
        assert_eq!(other.code, "rtdb/source-credential");
        let nested = vault("d", &primary, &secondary)
            .dereference("a/b")
            .await
            .unwrap_err();
        assert_eq!(nested.code, "rtdb/source-credential");
    }
}
