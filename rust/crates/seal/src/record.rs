use aes_siv::{KeyInit, siv::Aes256Siv};
use ring::hkdf;
use rtdb_effects::Entropy;
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

use crate::{Binding, KeyMaterial, KeySource, Sealed};

const MAGIC: &[u8; 5] = b"RTDBR";
/// Record wire format version.
pub const RECORD_FORMAT: u8 = 1;
const MODE_DERIVED: u8 = 0;
const MODE_RANDOM: u8 = 1;
const NONCE_BYTES: usize = 16;
const TAG_BYTES: usize = 16;
const FIXED_HEADER_BYTES: usize = MAGIC.len() + 1 + 1;

/// Whether a [`Record`] is sealed deterministically or with fresh randomness.
pub enum NonceMode<'a> {
    /// Deterministic SIV: identical `(key, binding, plaintext)` yields identical sealed bytes.
    Derived,
    /// Randomized SIV: mixes 16 random bytes from `entropy` into the header and AAD.
    Random(&'a dyn Entropy),
}

struct SivKeyLength;

impl hkdf::KeyType for SivKeyLength {
    fn len(&self) -> usize {
        64
    }
}

/// Single-value authenticated encryption construction (AES-256-SIV) typed by [`KeySource`].
///
/// Key wrapping and tokens are `Record`s under their own key sources and bindings.
pub struct Record;

impl Record {
    /// Exact sealed byte length for `plaintext_bytes` under `random` or derived mode.
    pub fn sealed_size(random: bool, plaintext_bytes: usize) -> Option<usize> {
        let header = FIXED_HEADER_BYTES + if random { NONCE_BYTES } else { 0 };
        header.checked_add(TAG_BYTES)?.checked_add(plaintext_bytes)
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
                entropy.fill_bytes(&mut nonce)?;
                header.push(MODE_RANDOM);
                header.extend_from_slice(&nonce);
            }
        }
        let mut cipher = siv(key)?;
        let ciphertext = cipher
            .encrypt([header.as_slice(), S::DOMAIN.as_bytes(), binding.as_bytes()], plaintext)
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
        let raw = sealed.as_bytes();
        let rest = raw.strip_prefix(MAGIC).ok_or_else(invalid_record)?;
        let (&format, rest) = rest.split_first().ok_or_else(invalid_record)?;
        if format != RECORD_FORMAT {
            return Err(invalid_record());
        }
        let (&mode, _) = rest.split_first().ok_or_else(invalid_record)?;
        let header_len = match mode {
            MODE_DERIVED => FIXED_HEADER_BYTES,
            MODE_RANDOM => FIXED_HEADER_BYTES + NONCE_BYTES,
            _ => return Err(invalid_record()),
        };
        let (header, ciphertext) = raw
            .split_at_checked(header_len)
            .ok_or_else(invalid_record)?;
        if ciphertext.len() < TAG_BYTES {
            return Err(invalid_record());
        }
        let mut cipher = siv(key)?;
        let plaintext = cipher
            .decrypt([header, S::DOMAIN.as_bytes(), binding.as_bytes()], ciphertext)
            .map_err(|_| invalid_record())?;
        Ok(Zeroizing::new(plaintext))
    }

    /// Wraps `inner` as a [`Record`] under `outer`.
    pub fn wrap_key<Outer: KeySource, Inner: KeySource>(
        outer: &KeyMaterial<Outer>,
        binding: &Binding,
        mode: NonceMode<'_>,
        inner: &KeyMaterial<Inner>,
    ) -> Result<Sealed<Outer>> {
        let wrapped_binding = wrap_binding::<Inner>(binding);
        Self::seal(outer, &wrapped_binding, mode, inner.expose())
    }

    /// Unwraps a key previously wrapped by [`Self::wrap_key`].
    pub fn unwrap_key<Outer: KeySource, Inner: KeySource>(
        outer: &KeyMaterial<Outer>,
        binding: &Binding,
        sealed: &Sealed<Outer>,
    ) -> Result<KeyMaterial<Inner>> {
        let wrapped_binding = wrap_binding::<Inner>(binding);
        let bytes = Self::open(outer, &wrapped_binding, sealed)?;
        let raw: [u8; 32] = bytes
            .as_slice()
            .try_into()
            .map_err(|_| invalid_record())?;
        Ok(KeyMaterial::new(raw))
    }
}

fn wrap_binding<Inner: KeySource>(binding: &Binding) -> Binding {
    Binding::new("rtdb/seal/wrap-key/v1")
        .with_str(Inner::DOMAIN)
        .with_part(binding.as_bytes())
}

fn siv<S: KeySource>(key: &KeyMaterial<S>) -> Result<Aes256Siv> {
    let mut derived = Zeroizing::new([0u8; 64]);
    let salt = hkdf::Salt::new(hkdf::HKDF_SHA256, b"rtdb/seal/record/v1");
    let prk = salt.extract(key.expose());
    prk.expand(&[S::DOMAIN.as_bytes()], SivKeyLength)
        .and_then(|okm| okm.fill(derived.as_mut()))
        .map_err(|_| invalid_record())?;
    Ok(Aes256Siv::new((&*derived).into()))
}

fn invalid_record() -> Anomaly {
    Anomaly::fault("rtdb.crypt/invalid-envelope", "Invalid encrypted envelope")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_subsalt;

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
        fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
            for byte in dest.iter_mut() {
                *byte = self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(())
        }

        fn draw_u64(&self) -> Result<u64> {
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

    #[test]
    fn wrap_and_unwrap_key_binds_inner_key_source() {
        let outer = KeyMaterial::<AlphaKey>::new([0x33; 32]);
        let inner = KeyMaterial::<BetaKey>::new([0x44; 32]);
        let binding = Binding::new("test/wrap").with_u64(7);
        let entropy = FixedEntropy::new(9);
        let wrapped = Record::wrap_key(&outer, &binding, NonceMode::Random(&entropy), &inner).unwrap();
        let unwrapped: KeyMaterial<BetaKey> = Record::unwrap_key(&outer, &binding, &wrapped).unwrap();
        assert_eq!(unwrapped, inner);
        assert!(Record::unwrap_key::<AlphaKey, AlphaKey>(&outer, &binding, &wrapped).is_err());
    }

    #[test]
    fn derive_subsalt_separates_domains_without_exposing_record_salt() {
        let record_salt = [0x5a; 32];
        let salt_r = derive_subsalt(b"rtdb/restore-salt/v1\0", &record_salt);
        let salt_f = derive_subsalt(b"rtdb/fork-filter-salt/v1\0", &record_salt);
        assert_ne!(salt_r, record_salt);
        assert_ne!(salt_f, record_salt);
        assert_ne!(salt_r, salt_f);
    }
}
