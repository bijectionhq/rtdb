use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;
use zeroize::Zeroizing;

fn random_key() -> Zeroizing<[u8; 32]> { let mut key = [0; 32]; key[..16].copy_from_slice(Uuid::new_v4().as_bytes()); key[16..].copy_from_slice(Uuid::new_v4().as_bytes()); Zeroizing::new(key) }

/// Secrets shared by the client sessions of one running listener.
pub struct ClientSessionKeys {
    credential_key: Zeroizing<[u8; 32]>,
    ticket_key: Zeroizing<[u8; 32]>,
    store_drain_key: Zeroizing<[u8; 32]>,
}

impl Default for ClientSessionKeys {
    fn default() -> Self {
        Self { credential_key: random_key(), ticket_key: random_key(), store_drain_key: random_key() }
    }
}

impl ClientSessionKeys {
    pub fn credential_mac(&self, raw: &str) -> [u8; 32] { let mut mac = Hmac::<Sha256>::new_from_slice(self.credential_key.as_ref()).expect("HMAC key"); mac.update(raw.as_bytes()); mac.finalize().into_bytes().into() }
    pub fn ticket_mac(&self) -> Hmac<Sha256> { Hmac::<Sha256>::new_from_slice(self.ticket_key.as_ref()).expect("HMAC key") }
    fn store_drain_mac(&self, session: Uuid, database: &str) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.store_drain_key.as_ref()).expect("HMAC key");
        mac.update(b"rtdb.flight.store-drain.receiver.v1\0");
        mac.update(session.as_bytes());
        mac.update(database.as_bytes());
        mac
    }
    pub fn issue_store_drain(&self, session: Uuid, database: &str) -> String {
        URL_SAFE_NO_PAD.encode(self.store_drain_mac(session, database).finalize().into_bytes())
    }
    pub fn store_watch_public_key(&self, session: Uuid) -> rtdb_types::Result<[u8; 32]> {
        self.store_watch_signer(session).map(|signer| signer.public_key())
    }

    pub fn sign_store_watch_drained(&self, session: Uuid) -> rtdb_types::Result<Vec<u8>> {
        self.store_watch_signer(session).map(|signer| signer.drained())
    }

    fn store_watch_signer(&self, session: Uuid) -> rtdb_types::Result<rtdb_keys::storage::crypt::store_watch_drain::Signer> {
        let mut mac = Hmac::<Sha256>::new_from_slice(self.store_drain_key.as_ref()).expect("HMAC key");
        mac.update(b"rtdb.flight.store-watch-signing-key.v1\0");
        mac.update(session.as_bytes());
        let seed = Zeroizing::new(mac.finalize().into_bytes().into());
        rtdb_keys::storage::crypt::store_watch_drain::Signer::from_seed(&seed, *session.as_bytes())
    }
    pub fn verify_store_drain(&self, session: Uuid, database: &str, proof: &[u8]) -> bool {
        proof.len() == 43 && URL_SAFE_NO_PAD.decode(proof).ok().is_some_and(|proof| {
            self.store_drain_mac(session, database).verify_slice(&proof).is_ok()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_watch_drain_is_signed_by_the_admitted_receiver() {
        let keys = ClientSessionKeys::default();
        let receiver = Uuid::from_u128(7);
        let proof = keys.sign_store_watch_drained(receiver).unwrap();
        let proof = rtdb_types::store_watch_drain::Proof::decode(&proof).unwrap();
        assert_eq!(proof.receiver, *receiver.as_bytes());
        proof.verify(&keys.store_watch_public_key(receiver).unwrap()).unwrap();
        assert!(proof.verify(&keys.store_watch_public_key(Uuid::from_u128(8)).unwrap()).is_err());
    }

    #[test]
    fn the_store_drain_proof_is_bound_to_its_receiver_session_and_database() {
        let receiver = ClientSessionKeys::default();
        let replacement = ClientSessionKeys::default();
        let session = Uuid::from_u128(1);
        let proof = receiver.issue_store_drain(session, "original");
        assert!(receiver.verify_store_drain(session, "original", proof.as_bytes()));
        assert!(!receiver.verify_store_drain(session, "replacement", proof.as_bytes()));
        assert!(!receiver.verify_store_drain(Uuid::from_u128(2), "original", proof.as_bytes()));
        assert!(!replacement.verify_store_drain(session, "original", proof.as_bytes()));
        assert!(!receiver.verify_store_drain(session, "original", b"malformed"));
    }
}
