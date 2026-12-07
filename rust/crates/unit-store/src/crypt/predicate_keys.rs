//! Key-home sealing for erase predicates (`PredicateEraseReachesDescendants`).
//!
//! Each erase predicate is sealed under a per-request key in the issuer's fork family so every
//! descendant can resolve the predicate until all members of its scope have resolved and covered it,
//! after which the key is destroyed.

use std::{future::Future, pin::Pin, sync::Arc};

use ring::{
    aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    rand::{SecureRandom, SystemRandom},
};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::delivery::erased_under_view;

type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

const HOME_HEADER: &[u8] = b"RTDBP\x01";

/// Passive: per-erase predicate keys held in the key home under the database's fork family.
pub trait ErasePredicateKeys: Send + Sync {
    /// Creates the key of `predicate` issued by `issuer`; a repeat keeps the stored key.
    fn create(&self, issuer: Uuid, predicate: [u8; 16]) -> Boxed<'_, ()>;
    /// The key of `predicate` issued by `issuer`: `None` once it was destroyed or never created.
    fn key(&self, issuer: Uuid, predicate: [u8; 16]) -> Boxed<'_, Option<Zeroizing<[u8; 32]>>>;
    /// Destroys the key of `predicate` issued by `issuer` for every fork of the family; repeatable.
    fn destroy(&self, issuer: Uuid, predicate: [u8; 16]) -> Boxed<'_, ()>;
}

/// Passive: seals and opens an issuer's erase predicates under its fork family's key-home keys.
#[derive(Clone)]
pub struct PredicateVault {
    issuer: Uuid,
    keys: Arc<dyn ErasePredicateKeys>,
}

impl PredicateVault {
    pub fn new(issuer: Uuid, keys: Arc<dyn ErasePredicateKeys>) -> Self {
        Self { issuer, keys }
    }

    pub async fn create(&self, predicate: [u8; 16]) -> Result<()> {
        self.keys.create(self.issuer, predicate).await
    }

    async fn home_key(&self, predicate: [u8; 16]) -> Result<Zeroizing<[u8; 32]>> {
        self.keys
            .key(self.issuer, predicate)
            .await?
            .ok_or_else(erased_under_view)
    }

    pub async fn seal(&self, predicate: [u8; 16], binding: [u8; 32], payload: &[u8]) -> Result<Vec<u8>> {
        seal_value(&*self.home_key(predicate).await?, predicate, binding, payload)
    }

    pub async fn open(&self, predicate: [u8; 16], binding: [u8; 32], envelope: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        open_value(&*self.home_key(predicate).await?, predicate, binding, envelope)
    }

    pub async fn destroyed(&self, predicate: [u8; 16]) -> Result<bool> {
        Ok(self.keys.key(self.issuer, predicate).await?.is_none())
    }

    pub async fn destroy(&self, predicate: [u8; 16]) -> Result<()> {
        self.keys.destroy(self.issuer, predicate).await
    }
}

fn value_aad(predicate: [u8; 16], binding: [u8; 32]) -> Vec<u8> {
    [&b"rtdb/erase-predicate/v1\0"[..], &predicate, &binding].concat()
}

fn aes(key: &[u8; 32]) -> Result<LessSafeKey> {
    Ok(LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).map_err(|_| {
        Anomaly::fault("rtdb.crypt/predicate-key", "An erase predicate key is not an AES key")
    })?))
}

fn seal_value(key: &[u8; 32], predicate: [u8; 16], binding: [u8; 32], payload: &[u8]) -> Result<Vec<u8>> {
    let mut nonce = [0; NONCE_LEN];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| Anomaly::fault("rtdb.crypt/randomness", "No system randomness"))?;
    let mut body = payload.to_vec();
    aes(key)?
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(value_aad(predicate, binding)),
            &mut body,
        )
        .map_err(|_| Anomaly::fault("rtdb.crypt/predicate-seal", "An erase predicate does not seal"))?;
    Ok([HOME_HEADER, &nonce, &body].concat())
}

fn open_value(key: &[u8; 32], predicate: [u8; 16], binding: [u8; 32], envelope: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    let envelope = envelope.strip_prefix(HOME_HEADER).ok_or_else(super::invalid_envelope)?;
    if envelope.len() < NONCE_LEN {
        return Err(super::invalid_envelope());
    }
    let nonce = Nonce::try_assume_unique_for_key(&envelope[..NONCE_LEN])
        .map_err(|_| super::invalid_envelope())?;
    let mut body = Zeroizing::new(envelope[NONCE_LEN..].to_vec());
    let len = aes(key)?
        .open_in_place(nonce, Aad::from(value_aad(predicate, binding)), &mut body)
        .map_err(|_| {
            Anomaly::fault(
                "rtdb.crypt/invalid-envelope",
                "An erase predicate does not open under its key",
            )
        })?
        .len();
    body.truncate(len);
    Ok(body)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    const ISSUER: [u8; 16] = [1; 16];

    struct MemoryHome(parking_lot::Mutex<BTreeMap<([u8; 16], [u8; 16]), Option<[u8; 32]>>>);

    impl ErasePredicateKeys for MemoryHome {
        fn create(&self, issuer: Uuid, predicate: [u8; 16]) -> Boxed<'_, ()> {
            Box::pin(async move {
                let key = [issuer.as_bytes()[0] ^ predicate[0]; 32];
                self.0.lock().entry((*issuer.as_bytes(), predicate)).or_insert(Some(key));
                Ok(())
            })
        }

        fn key(&self, issuer: Uuid, predicate: [u8; 16]) -> Boxed<'_, Option<Zeroizing<[u8; 32]>>> {
            Box::pin(async move {
                Ok(self
                    .0
                    .lock()
                    .get(&(*issuer.as_bytes(), predicate))
                    .copied()
                    .flatten()
                    .map(Zeroizing::new))
            })
        }

        fn destroy(&self, issuer: Uuid, predicate: [u8; 16]) -> Boxed<'_, ()> {
            Box::pin(async move {
                self.0.lock().insert((*issuer.as_bytes(), predicate), None);
                Ok(())
            })
        }
    }

    #[tokio::test]
    async fn predicate_vault_seals_binds_and_destroys_predicate_keys() {
        let home: Arc<dyn ErasePredicateKeys> = Arc::new(MemoryHome(parking_lot::Mutex::default()));
        let vault = PredicateVault::new(Uuid::from_bytes(ISSUER), Arc::clone(&home));
        vault.create([5; 16]).await.unwrap();
        let sealed = vault.seal([5; 16], [9; 32], b"predicate").await.unwrap();

        assert_eq!(&vault.open([5; 16], [9; 32], &sealed).await.unwrap()[..], b"predicate");
        assert!(vault.open([5; 16], [8; 32], &sealed).await.is_err(), "binding is authenticated");
        assert!(vault.open([5; 16], [9; 32], &sealed[HOME_HEADER.len()..]).await.is_err());

        vault.destroy([5; 16]).await.unwrap();
        assert!(vault.destroyed([5; 16]).await.unwrap());
        let refused = vault.open([5; 16], [9; 32], &sealed).await.unwrap_err();
        assert_eq!(refused.code, "rtdb/erased-under-view");
    }
}
