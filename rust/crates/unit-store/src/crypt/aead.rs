use ring::rand::{SecureRandom, SystemRandom};
use rtdb_crypto::symmetric::{Aes256Gcm, GCM_NONCE_BYTES, GCM_TAG_BYTES, hkdf_sha256};
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

use super::{DataKey, invalid_envelope};

const SALT_LEN: usize = 32;

pub(super) fn sealed_size(plaintext_bytes: usize) -> Option<usize> {
    plaintext_bytes.checked_add(SALT_LEN + GCM_TAG_BYTES)
}

pub fn random_key() -> Result<DataKey> {
    let mut key = DataKey::new([0; 32]);
    random(&mut *key)?;
    Ok(key)
}

fn random(bytes: &mut [u8]) -> Result<()> {
    SystemRandom::new()
        .fill(bytes)
        .map_err(|_| Anomaly::fault("rtdb.crypt/randomness", "System randomness unavailable"))
}

pub(super) fn seal(key: &DataKey, aad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
    let mut salt = [0; SALT_LEN];
    random(&mut salt)?;
    let key = one_time_key(key, &salt)?;
    let capacity = plaintext
        .len()
        .checked_add(GCM_TAG_BYTES)
        .ok_or_else(invalid_envelope)?;
    let mut ciphertext = Zeroizing::new(Vec::with_capacity(capacity));
    ciphertext.extend_from_slice(plaintext);
    key.seal_in_place_append_tag([0; GCM_NONCE_BYTES], aad, &mut ciphertext)
        .map_err(|_| invalid_envelope())?;
    let mut bytes = Vec::with_capacity(SALT_LEN + ciphertext.len());
    bytes.extend_from_slice(&salt);
    bytes.extend_from_slice(&ciphertext);
    Ok(bytes)
}

pub(super) fn open(key: &DataKey, aad: &[u8], envelope: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    let (salt, ciphertext) = envelope
        .split_first_chunk::<SALT_LEN>()
        .ok_or_else(invalid_envelope)?;
    let key = one_time_key(key, salt)?;
    let mut bytes = Zeroizing::new(ciphertext.to_vec());
    let length = key
        .open([0; GCM_NONCE_BYTES], aad, &mut bytes)
        .map_err(|_| invalid_envelope())?
        .len();
    bytes.truncate(length);
    Ok(bytes)
}

fn one_time_key(key: &DataKey, salt: &[u8; SALT_LEN]) -> Result<Aes256Gcm> {
    let derived = hkdf_sha256(salt, key.as_ref(), &[b"rtdb/v1/aes-256-gcm"]).map_err(|_| invalid_envelope())?;
    Ok(Aes256Gcm::new(&derived))
}
