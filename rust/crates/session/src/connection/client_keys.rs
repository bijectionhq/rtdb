use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;
use zeroize::Zeroizing;

fn random_key() -> Zeroizing<[u8; 32]> { let mut key = [0; 32]; key[..16].copy_from_slice(Uuid::new_v4().as_bytes()); key[16..].copy_from_slice(Uuid::new_v4().as_bytes()); Zeroizing::new(key) }

/// Secrets shared by the client sessions of one running listener.
pub struct ClientSessionKeys {
    credential_key: Zeroizing<[u8; 32]>,
    ticket_key: Zeroizing<[u8; 32]>,
}

impl Default for ClientSessionKeys {
    fn default() -> Self {
        Self { credential_key: random_key(), ticket_key: random_key() }
    }
}

impl ClientSessionKeys {
    pub fn credential_mac(&self, raw: &str) -> [u8; 32] { let mut mac = Hmac::<Sha256>::new_from_slice(self.credential_key.as_ref()).expect("HMAC key"); mac.update(raw.as_bytes()); mac.finalize().into_bytes().into() }
    pub fn ticket_mac(&self) -> Hmac<Sha256> { Hmac::<Sha256>::new_from_slice(self.ticket_key.as_ref()).expect("HMAC key") }
}
