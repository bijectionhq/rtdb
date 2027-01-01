//! Per-run crypto for the deterministic current-thread executor.
//! Simulated records and, with dst-fast-crypto, frames are local to a sweep.
//! The opt-in accelerator is non-cryptographic, off by default and must never
//! be enabled in production. Only guarded deterministic tests can select it.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc, sync::Arc};

use aws_lc_rs::{
    aead::LessSafeKey,
    digest::{Context, SHA256},
    error::Unspecified,
};
use rtdb_buggify::determinism::is_deterministic_thread;
use zeroize::Zeroizing;

use crate::symmetric_primitives::SIV_TAG_BYTES;
#[cfg(any(test, not(feature = "dst-fast-crypto")))]
use crate::symmetric_primitives::GCM_NONCE_BYTES;
#[cfg(not(feature = "dst-fast-crypto"))]
use aws_lc_rs::aead::{AES_256_GCM_SIV, Aad, Nonce, UnboundKey};
#[cfg(not(feature = "dst-fast-crypto"))]
use crate::symmetric_primitives::HmacSha256;

#[cfg(feature = "dst-fast-crypto")]
pub(super) use fast::RecordCipher;

struct FrameKey {
    material: Zeroizing<[u8; 32]>,
    expanded: Arc<LessSafeKey>,
}

#[derive(Default)]
struct Run {
    frames: [Option<FrameKey>; 32],
    #[cfg(feature = "dst-fast-crypto")]
    derivations: [Option<Derivation>; 32],
    verified: BTreeSet<[u8; 32]>,
}

/// Bounded to short page, frame and record inputs for deterministic sweeps only.
/// The slot is a hint. Every input and the requested output length must match.
#[cfg(feature = "dst-fast-crypto")]
struct Derivation {
    key: Zeroizing<[u8; 32]>,
    salt: Zeroizing<Vec<u8>>,
    info: Vec<Zeroizing<Vec<u8>>>,
    output: Zeroizing<Vec<u8>>,
}

#[cfg(feature = "dst-fast-crypto")]
pub(super) fn derive<const N: usize>(
    salt: &[u8], key: &[u8], info: &[&[u8]],
    expand: impl Fn() -> Result<Zeroizing<[u8; N]>, Unspecified>,
) -> Result<Zeroizing<[u8; N]>, Unspecified> {
    let Ok(key) = <&[u8; 32]>::try_from(key) else { return expand() };
    if !matches!(N, 32 | 64) || salt.len() > 64 || info.len() > 2 || info.iter().any(|part| part.len() > 64) {
        return expand();
    }
    with_run(|run| {
        let index = usize::from(key[0] ^ salt.len() as u8) % run.derivations.len();
        let slot = &mut run.derivations[index];
        if let Some(entry) = slot
            && entry.output.len() == N
            && *entry.key == *key
            && entry.salt.as_slice() == salt
            && entry.info.iter().map(|part| part.as_slice()).eq(info.iter().copied())
        {
            let mut output = Zeroizing::new([0; N]);
            output.copy_from_slice(&entry.output);
            return Ok(output);
        }
        let output = expand()?;
        *slot = Some(Derivation {
            key: Zeroizing::new(*key),
            salt: Zeroizing::new(salt.to_vec()),
            info: info.iter().map(|part| Zeroizing::new(part.to_vec())).collect(),
            output: Zeroizing::new(output.to_vec()),
        });
        Ok(output)
    }).unwrap_or_else(expand)
}

struct Scope {
    id: Rc<()>,
    run: Option<Run>,
}

thread_local! {
    static SCOPES: RefCell<Vec<Scope>> = const { RefCell::new(Vec::new()) };
}

/// Thread-bound guard. Dropping it removes just its own scope, even during unwinding.
#[must_use]
pub struct SimFastCryptoGuard(Rc<()>);

/// Hold across the entire seed, including restarts.
/// Only an active deterministic executor can use the innermost scope.
pub fn sim_fast_crypto_guard(enabled: bool) -> SimFastCryptoGuard {
    let id = Rc::new(());
    let scope = Scope { id: Rc::clone(&id), run: enabled.then(Run::default) };
    SCOPES.with_borrow_mut(|stack| stack.push(scope));
    SimFastCryptoGuard(id)
}

impl SimFastCryptoGuard {
    /// Pinned replays and regression runs always exercise production crypto.
    pub fn for_sweep_seed(seed: u64, pinned: bool) -> Self {
        sim_fast_crypto_guard(!pinned && !seed.is_multiple_of(8))
    }
}

impl Drop for SimFastCryptoGuard {
    fn drop(&mut self) {
        SCOPES.with_borrow_mut(|stack| stack.retain(|scope| !Rc::ptr_eq(&scope.id, &self.0)));
    }
}

fn with_run<T>(f: impl FnOnce(&mut Run) -> T) -> Option<T> {
    if !is_deterministic_thread() {
        return None;
    }
    SCOPES.with_borrow_mut(|stack| stack.last_mut()?.run.as_mut().map(f))
}

pub(super) fn enabled() -> bool {
    with_run(|_| ()).is_some()
}

/// Reuse the expanded AWS-LC key across frame chunks. The slot is only a hint.
pub(super) fn frame_key(key: &[u8; 32], expand: impl Fn() -> LessSafeKey) -> Arc<LessSafeKey> {
    with_run(|run| {
        let index = usize::from(key[0]) % run.frames.len();
        let slot = &mut run.frames[index];
        if let Some(cached) = slot && *cached.material == *key {
            return Arc::clone(&cached.expanded);
        }
        let expanded = Arc::new(expand());
        *slot = Some(FrameKey { material: Zeroizing::new(*key), expanded: Arc::clone(&expanded) });
        expanded
    }).unwrap_or_else(|| Arc::new(expand()))
}

/// Only memoize successful verifications. Context signers can prepend private
/// bytes, so signing must go through the actual signer even during simulation.
pub(super) fn verify_ed25519(
    spki: &[u8], message: &[u8], signature: &[u8], verify: impl FnOnce() -> bool,
) -> bool {
    if signature.len() != 64 || !enabled() {
        return verify();
    }
    // Canonical Ed25519 SPKI and signature have fixed widths.
    let mut hash = Context::new(&SHA256);
    hash.update(spki);
    hash.update(signature);
    hash.update(message);
    let digest: [u8; 32] = hash.finish().as_ref().try_into().expect("SHA-256 digest");
    if with_run(|run| run.verified.contains(&digest)) == Some(true) {
        return true;
    }
    if !verify() {
        return false;
    }
    let _ = with_run(|run| {
        if run.verified.len() == 1024 {
            run.verified.clear();
        }
        run.verified.insert(digest);
    });
    true
}

/// AWS-LC's deterministic, nonce-misuse-resistant AEAD stands in for AES-SIV.
/// Keep the two halves of the record key and all AAD boundaries distinct.
#[cfg(not(feature = "dst-fast-crypto"))]
pub(super) struct RecordCipher {
    context: HmacSha256,
    cipher: LessSafeKey,
}

#[cfg(not(feature = "dst-fast-crypto"))]
impl RecordCipher {
    pub(super) fn new(key: &[u8; 64]) -> Self {
        Self {
            context: HmacSha256::new(&key[..32]),
            cipher: LessSafeKey::new(UnboundKey::new(&AES_256_GCM_SIV, &key[32..]).expect("32-byte key")),
        }
    }

    fn binding(&self, aad: &[&[u8]]) -> Result<(Nonce, Aad<[u8; 32]>), Unspecified> {
        if !enabled() || aad.len() > aes_siv::siv::MAX_HEADERS {
            return Err(Unspecified);
        }
        let mut context = self.context.context();
        context.update(b"rtdb/sim/record/v1\0");
        for part in aad {
            context.update(&(part.len() as u64).to_le_bytes());
            context.update(part);
        }
        let digest = context.sign();
        let nonce = digest[..GCM_NONCE_BYTES].try_into().expect("12-byte nonce");
        Ok((Nonce::assume_unique_for_key(nonce), Aad::from(digest)))
    }

    pub(super) fn seal_detached(&self, aad: &[&[u8]], body: &mut [u8]) -> Result<[u8; SIV_TAG_BYTES], Unspecified> {
        let (nonce, binding) = self.binding(aad)?;
        let tag = self.cipher.seal_in_place_separate_tag(nonce, binding, body)?;
        tag.as_ref().try_into().map_err(|_| Unspecified)
    }

    pub(super) fn open(&self, aad: &[&[u8]], sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, Unspecified> {
        let (tag, body) = sealed.split_first_chunk::<SIV_TAG_BYTES>().ok_or(Unspecified)?;
        let (nonce, binding) = self.binding(aad)?;
        let mut plaintext = Zeroizing::new(vec![0; body.len()]);
        self.cipher.open_separate_gather(nonce, binding, body, tag, &mut plaintext)?;
        Ok(plaintext)
    }
}

/// Non-cryptographic test double. No confidentiality or forgery resistance.
#[cfg(feature = "dst-fast-crypto")]
pub(super) mod fast {
    use super::{SIV_TAG_BYTES, Unspecified, Zeroizing, enabled};
    use crate::symmetric_primitives::{GCM_NONCE_BYTES, GCM_TAG_BYTES};

    const STEP: u64 = 0x9e37_79b9_7f4a_7c15;

    // SplitMix64 finalizer. Each operation is a permutation of a word.
    fn mix(mut x: u64) -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^ (x >> 31)
    }

    fn apply_stream(seed: u64, bytes: &mut [u8]) {
        let (words, tail) = bytes.as_chunks_mut::<8>();
        let mask = |i: usize| mix(seed.wrapping_add(STEP.wrapping_mul(i as u64)));
        for (i, word) in words.iter_mut().enumerate() {
            *word = (u64::from_le_bytes(*word) ^ mask(i)).to_le_bytes();
        }
        for (byte, pad) in tail.iter_mut().zip(mask(words.len()).to_le_bytes()) {
            *byte ^= pad;
        }
    }

    struct Binding(u64, u64);

    impl Binding {
        fn new(domain: [u8; 8], key: &[u8], nonce: &[u8]) -> Result<Self, Unspecified> {
            if !enabled() {
                return Err(Unspecified);
            }
            let mut state = Self(u64::from_le_bytes(domain), STEP);
            state.field(key);
            state.field(nonce);
            Ok(state)
        }

        // XOR, rotations and odd multipliers preserve a single input difference
        // through every subsequent equal block. Lengths delimit padded fields.
        fn block(&mut self, left: u64, right: u64) {
            self.0 = (self.0 ^ left).rotate_left(27).wrapping_mul(STEP);
            self.1 = (self.1 ^ right).rotate_left(31).wrapping_mul(0xc2b2_ae3d_27d4_eb4f);
        }

        fn field(&mut self, bytes: &[u8]) {
            self.block(bytes.len() as u64, !(bytes.len() as u64));
            let (blocks, tail) = bytes.as_chunks::<16>();
            let mut absorb = |block: &[u8; 16]| {
                let words = block.as_chunks::<8>().0;
                self.block(u64::from_le_bytes(words[0]), u64::from_le_bytes(words[1]));
            };
            for block in blocks {
                absorb(block);
            }
            if !tail.is_empty() {
                let mut padded = [0; 16];
                padded[..tail.len()].copy_from_slice(tail);
                absorb(&padded);
            }
        }

        fn seed(&self) -> u64 {
            mix(self.0 ^ mix(self.1))
        }

        fn tag(mut self, body: &[u8]) -> [u8; 16] {
            self.field(body);
            // Reversible cross-lane mixing keeps both words of the result.
            let left = self.seed();
            let right = mix(self.1 ^ left);
            let mut tag = [0; 16];
            tag[..8].copy_from_slice(&mix(left ^ right).to_le_bytes());
            tag[8..].copy_from_slice(&right.to_le_bytes());
            tag
        }
    }

    pub(crate) struct Frame(Zeroizing<[u8; 32]>);

    impl Frame {
        pub(crate) fn new(key: &[u8; 32]) -> Self {
            Self(Zeroizing::new(*key))
        }

        fn binding(&self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8]) -> Result<(u64, Binding), Unspecified> {
            let mut state = Binding::new(*b"frameGCM", self.0.as_slice(), &nonce)?;
            let seed = state.seed();
            state.field(aad);
            Ok((seed, state))
        }

        pub(crate) fn seal(
            &self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8], body: &mut [u8],
        ) -> Result<[u8; GCM_TAG_BYTES], Unspecified> {
            let (seed, state) = self.binding(nonce, aad)?;
            apply_stream(seed, body);
            Ok(state.tag(body))
        }

        pub(crate) fn open(
            &self, nonce: [u8; GCM_NONCE_BYTES], aad: &[u8], tag: &[u8; GCM_TAG_BYTES], body: &mut [u8],
        ) -> Result<(), Unspecified> {
            let (seed, state) = self.binding(nonce, aad)?;
            if state.tag(body) != *tag {
                return Err(Unspecified);
            }
            apply_stream(seed, body);
            Ok(())
        }
    }

    pub(crate) struct RecordCipher(Zeroizing<[u8; 64]>);

    impl RecordCipher {
        pub(crate) fn new(key: &[u8; 64]) -> Self {
            Self(Zeroizing::new(*key))
        }

        fn binding(&self, aad: &[&[u8]]) -> Result<Binding, Unspecified> {
            if aad.len() > aes_siv::siv::MAX_HEADERS {
                return Err(Unspecified);
            }
            let mut state = Binding::new(*b"recordSV", self.0.as_slice(), &[])?;
            state.block(aad.len() as u64, 0);
            for part in aad {
                state.field(part);
            }
            Ok(state)
        }

        pub(crate) fn seal_detached(&self, aad: &[&[u8]], body: &mut [u8]) -> Result<[u8; SIV_TAG_BYTES], Unspecified> {
            let state = self.binding(aad)?;
            apply_stream(state.seed(), body);
            Ok(state.tag(body))
        }

        pub(crate) fn open(&self, aad: &[&[u8]], sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, Unspecified> {
            let (tag, body) = sealed.split_first_chunk::<SIV_TAG_BYTES>().ok_or(Unspecified)?;
            let state = self.binding(aad)?;
            let seed = state.seed();
            if state.tag(body) != *tag {
                return Err(Unspecified);
            }
            let mut plaintext = Zeroizing::new(body.to_vec());
            apply_stream(seed, &mut plaintext);
            Ok(plaintext)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use crate::{PublicKey, SignatureAlgorithm, symmetric::{Aes256Gcm, Aes256Siv, GCM_TAG_BYTES}};

    fn run(check: impl FnOnce()) {
        let executor = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        executor.block_on(async { check() });
    }

    fn reject_damage(bytes: &[u8], mut rejected: impl FnMut(&[u8]) -> bool) {
        for end in 0..bytes.len() {
            assert!(rejected(&bytes[..end]), "accepted prefix of length {end}");
        }
        let mut damaged = bytes.to_vec();
        for bit in 0..bytes.len() * 8 {
            damaged[bit / 8] ^= 1 << (bit % 8);
            assert!(rejected(&damaged), "accepted flip at bit {bit}");
            damaged[bit / 8] = bytes[bit / 8];
        }
    }

    #[test]
    fn fast_mode_requires_a_guard_and_deterministic_thread_and_restores_nested_scopes() {
        run(|| assert!(!enabled()));
        let outer = SimFastCryptoGuard::for_sweep_seed(7, false);
        assert!(!enabled());
        run(|| {
            assert!(enabled());
            for seed in 1..=16 {
                let _scope = SimFastCryptoGuard::for_sweep_seed(seed, false);
                assert_eq!(enabled(), seed % 8 != 0);
                let _pinned = SimFastCryptoGuard::for_sweep_seed(seed, true);
                assert!(!enabled());
            }
            assert!(enabled());
            assert!(std::panic::catch_unwind(|| {
                let _scope = sim_fast_crypto_guard(false);
                panic!("leave the nested scope");
            }).is_err());
            assert!(enabled());
            std::thread::spawn(|| run(|| assert!(!enabled()))).join().unwrap();
        });
        drop(outer);
        run(|| assert!(!enabled()));
    }

    #[cfg(feature = "dst-fast-crypto")]
    #[test]
    fn derivations_reuse_only_exact_inputs_in_the_current_sweep() {
        use crate::symmetric::hkdf_sha256;

        let key = [7; 32];
        let mut other = key;
        other[31] ^= 1;
        let inputs: &[(&[u8], &[u8], &[&[u8]])] = &[
            (b"salt", &key, &[b"page", b"one"]),
            (b"salt", &other, &[b"page", b"one"]),
            (b"salt", &other, &[b"page", b"two"]),
            (b"sAlt", &other, &[b"page", b"two"]),
        ];
        let expected: Vec<_> = inputs.iter().map(|(salt, key, info)| {
            (hkdf_sha256::<32>(salt, key, info).unwrap(), hkdf_sha256::<64>(salt, key, info).unwrap())
        }).collect();
        run(|| {
            let _guard = sim_fast_crypto_guard(true);
            for (&(salt, key, info), (short, long)) in inputs.iter().zip(expected) {
                assert_eq!(hkdf_sha256::<32>(salt, key, info).unwrap(), short);
                assert_eq!(derive::<32>(salt, key, info, || panic!("cache miss")).unwrap(), short);
                assert_eq!(hkdf_sha256::<64>(salt, key, info).unwrap(), long);
                assert_eq!(derive::<64>(salt, key, info, || panic!("cache miss")).unwrap(), long);
                assert_eq!(hkdf_sha256::<32>(salt, key, info).unwrap(), short);
                let _nested = sim_fast_crypto_guard(true);
                assert!(derive::<32>(salt, key, info, || Err(Unspecified)).is_err());
            }
        });
    }

    #[test]
    fn record_authentication_binds_both_key_halves_and_delimited_aad() {
        let key = [5; 64];
        let aad: &[&[u8]] = &[b"ab", b"c"];
        let message = b"wrapped key";
        let real = Aes256Siv::new(&key).seal(aad, message).unwrap();
        run(|| {
            let guard = sim_fast_crypto_guard(true);
            let mut cipher = Aes256Siv::new(&key);
            let sealed = cipher.seal(aad, message).unwrap();
            let mut body = *message;
            let tag = cipher.seal_detached(aad, &mut body).unwrap();
            assert_eq!(tag, sealed[..SIV_TAG_BYTES]);
            assert_eq!(body, sealed[SIV_TAG_BYTES..]);
            assert_eq!(sealed.len(), SIV_TAG_BYTES + message.len());
            assert_eq!(sealed, Aes256Siv::new(&key).seal(aad, message).unwrap());
            assert_eq!(cipher.open(aad, &sealed).unwrap().as_slice(), message);
            assert!(cipher.open(&[b"a", b"bc"], &sealed).is_err());
            assert!(cipher.open(aad, &real).is_err());
            for index in [0, 63] {
                let mut other = key;
                other[index] ^= 1;
                assert!(Aes256Siv::new(&other).open(aad, &sealed).is_err());
            }
            reject_damage(&sealed, |bytes| cipher.open(aad, bytes).is_err());
            let empty = cipher.seal(&[], &[]).unwrap();
            assert_eq!(empty.len(), SIV_TAG_BYTES);
            assert!(cipher.open(&[], &empty).unwrap().is_empty());
            drop(guard);
            assert!(cipher.seal(aad, message).is_err());
            assert!(Aes256Siv::new(&key).open(aad, &sealed).is_err());
        });
    }

    #[test]
    fn frame_key_cache_checks_the_whole_key_and_preserves_detached_and_appended_tags() {
        let _guard = sim_fast_crypto_guard(true);
        run(|| {
            let key = [2; 32];
            let nonce = [3; GCM_NONCE_BYTES];
            let aad = b"frame";
            let mut wire = b"chunk".to_vec();
            Aes256Gcm::new(&key).seal_in_place_append_tag(nonce, aad, &mut wire).unwrap();
            let mut repeated = b"chunk".to_vec();
            Aes256Gcm::new(&key).seal_in_place_append_tag(nonce, aad, &mut repeated).unwrap();
            assert_eq!(wire, repeated);
            let cached = Aes256Gcm::new(&key);
            let mut other = key;
            other[31] ^= 1;
            assert!(Aes256Gcm::new(&other).open(nonce, aad, &mut wire.clone()).is_err());
            assert!(cached.open([4; GCM_NONCE_BYTES], aad, &mut wire.clone()).is_err());
            assert!(cached.open(nonce, b"wrong", &mut wire.clone()).is_err());
            reject_damage(&wire, |bytes| cached.open(nonce, aad, &mut bytes.to_vec()).is_err());
            let (body, tag) = wire.split_last_chunk::<GCM_TAG_BYTES>().unwrap();
            let mut plain = body.to_vec();
            cached.open_detached(nonce, aad, tag, &mut plain).unwrap();
            assert_eq!(plain, b"chunk");
            let _production = sim_fast_crypto_guard(false);
            #[cfg(feature = "dst-fast-crypto")]
            {
                assert!(cached.open(nonce, aad, &mut wire.clone()).is_err());
                assert!(Aes256Gcm::new(&key).open(nonce, aad, &mut wire).is_err());
            }
            #[cfg(not(feature = "dst-fast-crypto"))]
            assert_eq!(Aes256Gcm::new(&key).open(nonce, aad, &mut wire).unwrap(), b"chunk");
        });
    }

    #[cfg(feature = "dst-fast-crypto")]
    #[test]
    fn simulated_frames_and_records_bind_every_context_bit() {
        fn flips<const N: usize>(input: [u8; N], mut reject: impl FnMut([u8; N]) -> bool) {
            for bit in 0..N * 8 {
                let mut changed = input;
                changed[bit / 8] ^= 1 << (bit % 8);
                assert!(reject(changed), "accepted flip at bit {bit}");
            }
        }

        run(|| {
            let _guard = sim_fast_crypto_guard(true);
            let key = [7; 32];
            let nonce = [9; GCM_NONCE_BYTES];
            let aad = [11; 19];
            let frame = Aes256Gcm::new(&key);
            let mut wire = vec![3; 33];
            frame.seal_in_place_append_tag(nonce, &aad, &mut wire).unwrap();
            flips(key, |other| Aes256Gcm::new(&other).open(nonce, &aad, &mut wire.clone()).is_err());
            flips(nonce, |other| frame.open(other, &aad, &mut wire.clone()).is_err());
            flips(aad, |other| frame.open(nonce, &other, &mut wire.clone()).is_err());
            reject_damage(&wire, |bytes| frame.open(nonce, &aad, &mut bytes.to_vec()).is_err());

            let record_key = [7; 64];
            let mut record = Aes256Siv::new(&record_key);
            let sealed = record.seal(&[&aad], &[3; 33]).unwrap();
            flips(record_key, |other| Aes256Siv::new(&other).open(&[&aad], &sealed).is_err());
            flips(aad, |other| record.open(&[&other], &sealed).is_err());
            reject_damage(&sealed, |bytes| record.open(&[&aad], bytes).is_err());
            let (body, tag) = wire.split_last_chunk::<GCM_TAG_BYTES>().unwrap();
            assert!(record.open(&[&aad], &[tag.as_slice(), body].concat()).is_err());
            let (tag, body) = sealed.split_first_chunk::<SIV_TAG_BYTES>().unwrap();
            assert!(frame.open_detached(nonce, &aad, tag, &mut body.to_vec()).is_err());
        });
    }

    #[cfg(feature = "dst-fast-crypto")]
    #[test]
    fn simulated_tags_and_streams_cover_partial_words_and_empty_payloads() {
        run(|| {
            let _guard = sim_fast_crypto_guard(true);
            let frame = Aes256Gcm::new(&[1; 32]);
            let nonce = [2; GCM_NONCE_BYTES];
            let mut record = Aes256Siv::new(&[1; 64]);
            for len in 0..=33 {
                let message = vec![0; len];
                let mut wire = message.clone();
                frame.seal_in_place_append_tag(nonce, &[], &mut wire).unwrap();
                let mut body = message.clone();
                let tag = frame.seal_detached(nonce, &[], &mut body).unwrap();
                assert_eq!(wire.len(), len + GCM_TAG_BYTES);
                assert_eq!(wire[..len], body);
                assert_eq!(wire[len..], tag);
                assert_eq!(frame.open(nonce, &[], &mut wire).unwrap(), message);
                let sealed = record.seal(&[], &message).unwrap();
                assert_eq!(sealed.len(), len + SIV_TAG_BYTES);
                assert!(record.open(&[b""], &sealed).is_err());
                assert_eq!(record.open(&[], &sealed).unwrap().as_slice(), message);
            }
        });
    }

    #[test]
    fn a_local_signature_uses_the_same_guarded_cache_entry_as_the_canonical_key() {
        use crate::{local::LocalKey, signed::SigningDomain};

        let _guard = sim_fast_crypto_guard(true);
        run(|| {
            let key = LocalKey::derive(&[2; 32], &[1; 16]);
            let public = key.public();
            let canonical = PublicKey::from_raw(SignatureAlgorithm::Ed25519, &public).unwrap();
            let message = [SigningDomain::LocalFrame.as_bytes(), b"commit"].concat();
            let bytes = key.sign(&message);
            assert!(LocalKey::verify(&public, &message, &bytes));
            assert!(verify_ed25519(canonical.spki(), &message, &bytes, || panic!("cache miss")));
            assert!(!LocalKey::verify(&public, b"other", &bytes));
            assert_eq!(with_run(|run| run.verified.len()), Some(1));
        });
    }

    #[test]
    fn only_successful_ed25519_verifications_are_reused_for_the_exact_input() {
        let _guard = sim_fast_crypto_guard(true);
        run(|| {
            let pair = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
            let other = Ed25519KeyPair::from_seed_unchecked(&[8; 32]).unwrap();
            let public = |key: &Ed25519KeyPair| {
                PublicKey::from_raw(SignatureAlgorithm::Ed25519, key.public_key().as_ref()).unwrap()
            };
            let key = public(&pair);
            let message = b"tenure";
            let signature = pair.sign(message);
            let bytes: &[u8; 64] = signature.as_ref().try_into().unwrap();
            assert!(key.verify_cose_signature(message, bytes));
            assert!(verify_ed25519(key.spki(), message, bytes, || panic!("cache miss")));
            assert!(!key.verify_der_signature(b"other", bytes));
            assert!(!public(&other).verify_der_signature(message, bytes));
            reject_damage(bytes, |changed| !key.verify_der_signature(message, changed));
            assert_eq!(with_run(|run| run.verified.len()), Some(1));
        });
    }
}
