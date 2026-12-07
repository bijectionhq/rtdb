use std::{collections::BTreeMap, future::Future, pin::Pin, sync::Arc};

use rtdb_keys::plaintext_delivery::erased_under_view;
use ring::{aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey}, rand::{SecureRandom, SystemRandom}};
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::kernel::{DatabaseId, RetirementGrant}};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use {
    crate::crypt::{Context, Destroyed, KeyFailure, KeyRetirement, KeyService, Plaintext, SealedRecord, ServicePlaintext, open_in_generation, record_key_failure, seal_with_service},
    rtdb_budget::kernel::KeyName as ServiceGeneration,
};

type Boxed<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

const HOME_HEADER: &[u8] = b"RTDBH\x01";

/// Passive: custody group keys in the key home, scoped by the database's fork family, so every fork of the family
/// reads the groups it inherits through the one key (IDEAL §6.1).
pub trait CustodyKeys: Send + Sync {
    /// Creates the key of `group`, created by `origin`; a repeat keeps the stored key.
    fn create(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()>;
    /// The key of `group`, created by `origin`: `None` once it was revoked, or where it was never created.
    fn key(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, Option<Zeroizing<[u8; 32]>>>;
    /// Destroys the key of `group`, created by `origin`, for every fork of the family; repeatable.
    fn revoke(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()>;
}

#[derive(Clone)]
enum Keys {
    /// A classic database's: each group is a P5 generation of its own, destroyed under a reclamation grant.
    Service(Arc<dyn KeyService>),
    /// A Multi database's: each group's key is in the key home, and revocation destroys it.
    Home(Arc<dyn CustodyKeys>),
}

/// A custody group's key belongs to the database id that created the group, its origin, so a fork child reads the
/// groups it inherits under its ancestor's key and seals its own new groups under its own.
#[derive(Clone)]
pub struct CustodyVault {
    database_id: Uuid,
    keys: Keys,
    /// The groups an ancestor created, by origin; every other group is this database id's own.
    inherited: Arc<BTreeMap<[u8; 16], Uuid>>,
}

impl CustodyVault {
    /// A classic vault, whose group keys are generations of `keys`.
    pub fn new(database_id: Uuid, keys: Arc<dyn KeyService>) -> Self {
        Self { database_id, keys: Keys::Service(keys), inherited: Arc::default() }
    }

    /// A Multi vault, whose group keys are in the key home.
    pub fn in_home(database_id: Uuid, keys: Arc<dyn CustodyKeys>) -> Self {
        Self { database_id, keys: Keys::Home(keys), inherited: Arc::default() }
    }

    /// This vault as a fold with these `(group, origin)` custody groups resolves them; a vault that never learns a
    /// group's origin derives it from its own database id.
    pub fn with_origins(self, origins: impl IntoIterator<Item = ([u8; 16], [u8; 16])>) -> Self {
        let own = *self.database_id.as_bytes();
        let inherited = origins.into_iter().filter(|(_, origin)| *origin != own)
            .map(|(group, origin)| (group, Uuid::from_bytes(origin))).collect();
        Self { inherited: Arc::new(inherited), ..self }
    }

    /// Whether `group`'s key is this database id's, which only its own revocation may destroy.
    pub fn owns(&self, group: [u8; 16]) -> bool {
        !self.inherited.contains_key(&group)
    }

    fn origin(&self, group: [u8; 16]) -> Uuid {
        *self.inherited.get(&group).unwrap_or(&self.database_id)
    }

    pub async fn create(&self, group: [u8; 16]) -> Result<()> {
        match &self.keys {
            Keys::Service(keys) => keys.create(self.generation(group)).await,
            Keys::Home(keys) => keys.create(self.origin(group), group).await,
        }
    }

    async fn home_key(&self, keys: &dyn CustodyKeys, group: [u8; 16]) -> Result<Zeroizing<[u8; 32]>> {
        keys.key(self.origin(group), group).await?.ok_or_else(erased_under_view)
    }

    pub async fn seal(&self, group: [u8; 16], binding: [u8; 32], payload: &[u8]) -> Result<Vec<u8>> {
        match &self.keys {
            Keys::Service(keys) => seal_with_service(keys.as_ref(), self.generation(group), Context::CustodyValue { binding }, payload)
                .await.map(SealedRecord::into_bytes)
                .map_err(|error| if error.code == Anomaly::from(KeyFailure::Destroyed).code { erased_under_view() } else { error }),
            Keys::Home(keys) => seal_value(&*self.home_key(keys.as_ref(), group).await?, group, binding, payload),
        }
    }

    pub async fn open(&self, group: [u8; 16], binding: [u8; 32], envelope: &[u8]) -> Result<Plaintext> {
        match &self.keys {
            Keys::Service(keys) => open_in_generation(keys.as_ref(), self.generation(group), Context::CustodyValue { binding }, envelope)
                .await.map_err(record_key_failure),
            Keys::Home(keys) => Ok(ServicePlaintext {
                generation: self.generation(group),
                bytes: open_value(&*self.home_key(keys.as_ref(), group).await?, group, binding, envelope)?,
            }),
        }
    }

    /// Fails with `erased_under_view` once the group's key is destroyed.
    pub async fn check_readable(&self, group: [u8; 16]) -> Result<()> {
        if self.destroyed(group).await? { Err(erased_under_view()) } else { Ok(()) }
    }

    /// Whether the group's key is destroyed; an error where the key home or service cannot say.
    pub async fn destroyed(&self, group: [u8; 16]) -> Result<bool> {
        match &self.keys {
            Keys::Service(keys) => keys.destroyed(self.generation(group)).await,
            Keys::Home(keys) => Ok(keys.key(self.origin(group), group).await?.is_none()),
        }
    }

    /// Destroys a classic group's generation. The grant must condemn exactly that generation.
    pub async fn destroy<G: RetirementGrant>(&self, group: [u8; 16], retirement: &KeyRetirement<G>, grant: &G) -> Result<Destroyed> {
        let Keys::Service(keys) = &self.keys else {
            return Err(Anomaly::incorrect("rtdb.crypt/custody-grant", "A key-home custody group is revoked, not destroyed under a grant"));
        };
        if !retirement.belongs_to(keys.as_ref()) || grant.condemned_key() != self.generation(group) {
            return Err(Anomaly::incorrect(
                "rtdb.crypt/custody-grant",
                "The destruction grant does not condemn this custody group's generation",
            ));
        }
        retirement.destroy(grant).await
    }

    /// Destroys the key of `group`, one this database id owns, for every fork of its family; repeatable.
    pub async fn revoke(&self, group: [u8; 16]) -> Result<()> {
        let Keys::Home(keys) = &self.keys else {
            return Err(Anomaly::incorrect("rtdb.crypt/custody-revoke", "A classic custody group is destroyed under a reclamation grant"));
        };
        if !self.owns(group) {
            return Err(Anomaly::incorrect("rtdb.crypt/custody-revoke", "Only the database that created a custody group destroys its key"));
        }
        keys.revoke(self.database_id, group).await
    }

    /// The name of `group`'s key: a classic P5 generation, named by the group's origin.
    pub fn generation(&self, group: [u8; 16]) -> ServiceGeneration {
        let origin = self.origin(group);
        let mut digest = Sha256::new();
        digest.update(b"rtdb/v3/custody-group\0");
        digest.update(origin.as_bytes());
        digest.update(group);
        ServiceGeneration {
            domain: DatabaseId(digest.finalize().into()),
            generation: 0,
        }
    }
}

fn value_aad(group: [u8; 16], binding: [u8; 32]) -> Vec<u8> {
    [&b"rtdb/custody-value/v1\0"[..], &group, &binding].concat()
}

pub fn custody_payload_bytes(envelope: &[u8]) -> Result<usize> {
    use super::{aad::SERVICE_HEADER, aead, envelope::Envelope, invalid_envelope};

    let (length, overhead) = if let Some(home) = envelope.strip_prefix(HOME_HEADER) {
        (home.len(), NONCE_LEN + AES_256_GCM.tag_len())
    } else {
        let service = Envelope::parse(SERVICE_HEADER, envelope)?;
        (service.ciphertext.len(), aead::sealed_size(0).expect("GCM overhead fits in usize"))
    };
    length.checked_sub(overhead).ok_or_else(invalid_envelope)
}

fn aes(key: &[u8; 32]) -> Result<LessSafeKey> {
    Ok(LessSafeKey::new(UnboundKey::new(&AES_256_GCM, key).map_err(|_| Anomaly::fault("rtdb.crypt/custody-key", "A custody key is not an AES key"))?))
}

fn seal_value(key: &[u8; 32], group: [u8; 16], binding: [u8; 32], payload: &[u8]) -> Result<Vec<u8>> {
    let mut nonce = [0; NONCE_LEN];
    SystemRandom::new().fill(&mut nonce).map_err(|_| Anomaly::fault("rtdb.crypt/randomness", "No system randomness"))?;
    let mut body = payload.to_vec();
    aes(key)?.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce), Aad::from(value_aad(group, binding)), &mut body)
        .map_err(|_| Anomaly::fault("rtdb.crypt/custody-seal", "A custody value does not seal"))?;
    Ok([HOME_HEADER, &nonce, &body].concat())
}

fn open_value(key: &[u8; 32], group: [u8; 16], binding: [u8; 32], envelope: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    let envelope = envelope.strip_prefix(HOME_HEADER).ok_or_else(super::invalid_envelope)?;
    if envelope.len() < NONCE_LEN {
        return Err(Anomaly::fault("rtdb.crypt/invalid-envelope", "Invalid encrypted envelope"));
    }
    let nonce = Nonce::try_assume_unique_for_key(&envelope[..NONCE_LEN])
        .map_err(|_| Anomaly::fault("rtdb.crypt/invalid-envelope", "Invalid encrypted envelope"))?;
    let mut body = Zeroizing::new(envelope[NONCE_LEN..].to_vec());
    let len = aes(key)?.open_in_place(nonce, Aad::from(value_aad(group, binding)), &mut body)
        .map_err(|_| Anomaly::fault("rtdb.crypt/invalid-envelope", "A custody value does not open under its group's key"))?.len();
    body.truncate(len);
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypt::local_key_service::LocalKeyService;

    const PARENT: [u8; 16] = [1; 16];
    const CHILD: [u8; 16] = [2; 16];

    #[test]
    fn key_home_custody_measures_the_plaintext_and_refuses_an_unmarked_envelope() {
        let payload = b"census counts the clear payload";
        let envelope = seal_value(&[3; 32], [4; 16], [5; 32], payload).unwrap();
        assert_eq!(custody_payload_bytes(&envelope).unwrap(), payload.len());
        assert_eq!(open_value(&[3; 32], [4; 16], [5; 32], &envelope).unwrap().as_slice(), payload);
        assert!(open_value(&[3; 32], [4; 16], [5; 32], &envelope[HOME_HEADER.len()..]).is_err());
    }

    #[tokio::test]
    async fn a_fork_child_opens_an_inherited_group_under_its_ancestors_key_and_keys_its_own_groups_itself() {
        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
        let parent = CustodyVault::new(Uuid::from_bytes(PARENT), Arc::clone(&keys));
        parent.create([5; 16]).await.unwrap();
        let sealed = parent.seal([5; 16], [9; 32], b"inherited").await.unwrap();

        let child = CustodyVault::new(Uuid::from_bytes(CHILD), Arc::clone(&keys)).with_origins([([5; 16], PARENT), ([7; 16], CHILD)]);
        assert_eq!(&child.open([5; 16], [9; 32], &sealed).await.unwrap().bytes[..], b"inherited");
        assert!(!child.owns([5; 16]), "only the parent's revocation destroys an inherited group's key");
        assert!(child.owns([7; 16]));
        assert_ne!(child.generation([7; 16]), parent.generation([7; 16]), "a group id the two create apart is two keys");
    }

    struct MemoryHome(parking_lot::Mutex<BTreeMap<([u8; 16], [u8; 16]), Option<[u8; 32]>>>);

    impl CustodyKeys for MemoryHome {
        fn create(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()> {
            Box::pin(async move {
                let key = [origin.as_bytes()[0] ^ group[0]; 32];
                self.0.lock().entry((*origin.as_bytes(), group)).or_insert(Some(key));
                Ok(())
            })
        }
        fn key(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, Option<Zeroizing<[u8; 32]>>> {
            Box::pin(async move { Ok(self.0.lock().get(&(*origin.as_bytes(), group)).copied().flatten().map(Zeroizing::new)) })
        }
        fn revoke(&self, origin: Uuid, group: [u8; 16]) -> Boxed<'_, ()> {
            Box::pin(async move { self.0.lock().insert((*origin.as_bytes(), group), None); Ok(()) })
        }
    }

    #[tokio::test]
    async fn a_parents_revocation_of_its_group_leaves_no_fork_able_to_open_it_and_a_child_cannot_revoke_it() {
        let home: Arc<dyn CustodyKeys> = Arc::new(MemoryHome(parking_lot::Mutex::default()));
        let parent = CustodyVault::in_home(Uuid::from_bytes(PARENT), Arc::clone(&home));
        parent.create([5; 16]).await.unwrap();
        let sealed = parent.seal([5; 16], [9; 32], b"inherited").await.unwrap();

        let child = CustodyVault::in_home(Uuid::from_bytes(CHILD), Arc::clone(&home)).with_origins([([5; 16], PARENT)]);
        assert_eq!(&child.open([5; 16], [9; 32], &sealed).await.unwrap().bytes[..], b"inherited");
        assert!(child.open([5; 16], [8; 32], &sealed).await.is_err(), "a value is bound to its binding");
        assert!(child.revoke([5; 16]).await.is_err(), "only the group's creator destroys its key");

        parent.revoke([5; 16]).await.unwrap();
        let refused = child.open([5; 16], [9; 32], &sealed).await.err().expect("the child refuses the revoked key");
        assert_eq!(refused.code, "rtdb/erased-under-view");
        assert_eq!(child.check_readable([5; 16]).await.unwrap_err().code, "rtdb/erased-under-view");
    }
}
