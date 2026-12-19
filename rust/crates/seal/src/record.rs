use rtdb_crypto::symmetric::{Aes256Siv, SIV_TAG_BYTES, hkdf_sha256};
use logkeeper_contract::effects::Entropy;
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

use crate::{Binding, KeyMaterial, KeySource, Sealed};

const MAGIC: &[u8; 5] = b"RTDBR";
/// Record wire format version.
pub const RECORD_FORMAT: u8 = 1;
const MODE_DERIVED: u8 = 0;
const MODE_RANDOM: u8 = 1;
const NONCE_BYTES: usize = 16;
const FIXED_HEADER_BYTES: usize = MAGIC.len() + 1 + 1;

/// Whether a [`Record`] is sealed deterministically or with fresh randomness.
pub enum NonceMode<'a> {
    /// Deterministic SIV: identical `(key, binding, plaintext)` yields identical sealed bytes.
    Derived,
    /// Randomized SIV: mixes 16 random bytes from `entropy` into the header and AAD.
    Random(&'a dyn Entropy),
}

/// Single-value authenticated encryption construction (AES-256-SIV) typed by [`KeySource`].
///
/// Key wrapping and tokens are `Record`s under their own key sources and bindings.
pub struct Record;

impl Record {
    /// Exact sealed byte length for `plaintext_bytes` under `random` or derived mode.
    pub const fn sealed_size(random: bool, plaintext_bytes: usize) -> Option<usize> {
        let header = FIXED_HEADER_BYTES + if random { NONCE_BYTES } else { 0 };
        (header + SIV_TAG_BYTES).checked_add(plaintext_bytes)
    }

    pub fn seal<S: KeySource>(
        key: &KeyMaterial<S>,
        binding: &Binding,
        mode: NonceMode<'_>,
        plaintext: &[u8],
    ) -> Result<Sealed<S>> {
        let mut header = Vec::with_capacity(FIXED_HEADER_BYTES + NONCE_BYTES);
        header.extend_from_slice(MAGIC);
        header.push(RECORD_FORMAT);
        match mode {
            NonceMode::Derived => header.push(MODE_DERIVED),
            NonceMode::Random(entropy) => {
                let mut nonce = [0u8; NONCE_BYTES];
                entropy.fill_bytes(&mut nonce).map_err(rtdb_effects::entropy_failed)?;
                header.push(MODE_RANDOM);
                header.extend_from_slice(&nonce);
            }
        }
        let mut cipher = siv(key)?;
        let ciphertext = cipher
            .seal(&[header.as_slice(), S::DOMAIN.as_bytes(), binding.as_bytes()], plaintext)
            .map_err(|_| invalid_record())?;
        let mut out = Vec::with_capacity(header.len() + ciphertext.len());
        out.extend_from_slice(&header);
        out.extend_from_slice(&ciphertext);
        Ok(Sealed::from_bytes(out))
    }

    pub fn open<S: KeySource>(
        key: &KeyMaterial<S>,
        binding: &Binding,
        sealed: &Sealed<S>,
    ) -> Result<Zeroizing<Vec<u8>>> {
        Self::open_bytes(key, binding, sealed.as_bytes())
    }

    /// Authenticates a record embedded in a borrowed wire envelope.
    pub fn open_bytes<S: KeySource>(
        key: &KeyMaterial<S>,
        binding: &Binding,
        bytes: &[u8],
    ) -> Result<Zeroizing<Vec<u8>>> {
        let (_, header, ciphertext) = record_parts(bytes).ok_or_else(invalid_record)?;
        siv(key)?
            .open(&[header, S::DOMAIN.as_bytes(), binding.as_bytes()], ciphertext)
            .map_err(|_| invalid_record())
    }

    /// The unverified payload length of a structurally valid deterministic record.
    pub fn derived_payload_size(sealed: &[u8]) -> Option<usize> {
        let (mode, _, ciphertext) = record_parts(sealed)?;
        if mode != MODE_DERIVED {
            return None;
        }
        ciphertext.len().checked_sub(SIV_TAG_BYTES)
    }
}

fn record_parts(raw: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&format, rest) = raw.strip_prefix(MAGIC)?.split_first()?;
    if format != RECORD_FORMAT {
        return None;
    }
    let (&mode, _) = rest.split_first()?;
    let header_len = match mode {
        MODE_DERIVED => FIXED_HEADER_BYTES,
        MODE_RANDOM => FIXED_HEADER_BYTES + NONCE_BYTES,
        _ => return None,
    };
    let (header, ciphertext) = raw.split_at_checked(header_len)?;
    Some((mode, header, ciphertext))
}

fn siv<S: KeySource>(key: &KeyMaterial<S>) -> Result<Aes256Siv> {
    let derived = hkdf_sha256::<64>(b"rtdb/seal/record/v1", key.expose(), &[S::DOMAIN.as_bytes()])
        .map_err(|_| invalid_record())?;
    Ok(Aes256Siv::new(&derived))
}

fn invalid_record() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ENVELOPE, "Invalid encrypted envelope")
}

#[cfg(test)]
mod tests {
    use super::*;

    struct AlphaKey;
    impl KeySource for AlphaKey {
        const DOMAIN: &'static str = "rtdb/test/alpha";
    }

    struct BetaKey;
    impl KeySource for BetaKey {
        const DOMAIN: &'static str = "rtdb/test/beta";
    }

    struct FixedEntropy(std::sync::atomic::AtomicU8);

    impl FixedEntropy {
        fn new(start: u8) -> Self {
            Self(std::sync::atomic::AtomicU8::new(start))
        }
    }

    impl Entropy for FixedEntropy {
        fn fill_bytes(&self, dest: &mut [u8]) -> std::result::Result<(), logkeeper_contract::effects::EntropyFailed> {
            for byte in dest.iter_mut() {
                *byte = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(())
        }

        fn draw_u64(&self) -> std::result::Result<u64, logkeeper_contract::effects::EntropyFailed> {
            let mut bytes = [0u8; 8];
            self.fill_bytes(&mut bytes)?;
            Ok(u64::from_le_bytes(bytes))
        }
    }

    #[test]
    fn derived_record_is_deterministic_and_bound_to_key_source_and_binding() {
        let key = KeyMaterial::<AlphaKey>::new([0x11; 32]);
        let binding = Binding::new("test/record").with_u64(42);
        let first = Record::seal(&key, &binding, NonceMode::Derived, b"hello").unwrap();
        let second = Record::seal(&key, &binding, NonceMode::Derived, b"hello").unwrap();
        assert_eq!(first, second);
        assert_eq!(first.len(), Record::sealed_size(false, 5).unwrap());
        assert_eq!(Record::open(&key, &binding, &first).unwrap().as_slice(), b"hello");

        let wrong_binding = Binding::new("test/record").with_u64(43);
        assert!(Record::open(&key, &wrong_binding, &first).is_err());

        let other_source_key = KeyMaterial::<BetaKey>::new([0x11; 32]);
        let cast_sealed = Sealed::<BetaKey>::from_bytes(first.clone().into_bytes());
        assert!(Record::open(&other_source_key, &binding, &cast_sealed).is_err());
    }

    #[test]
    fn random_record_produces_distinct_ciphertexts_and_opens() {
        let key = KeyMaterial::<AlphaKey>::new([0x22; 32]);
        let binding = Binding::new("test/random").with_str("ctx");
        let entropy = FixedEntropy::new(1);
        let first = Record::seal(&key, &binding, NonceMode::Random(&entropy), b"secret").unwrap();
        let second = Record::seal(&key, &binding, NonceMode::Random(&entropy), b"secret").unwrap();
        assert_ne!(first, second);
        assert_eq!(first.len(), Record::sealed_size(true, 6).unwrap());
        assert_eq!(Record::open(&key, &binding, &first).unwrap().as_slice(), b"secret");
        assert_eq!(Record::open(&key, &binding, &second).unwrap().as_slice(), b"secret");
    }

}
