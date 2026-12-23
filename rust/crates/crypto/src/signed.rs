use std::marker::PhantomData;

use minicbor::{Decoder, Encoder, data::Tag};
use rtdb_value::error::{Anomaly, Result};

use crate::{PublicKey, SignatureAlgorithm, Signer, sign::p256_der_to_raw};
pub use crate::signing_domain::SigningDomain;

const SIGN1: Tag = Tag::new(18);
const COSE_ES256: i32 = -7;
const COSE_EDDSA: i32 = -8;
const MAX_ENVELOPE_OVERHEAD: usize = 256;

pub trait Signable: Sized {
    const DOMAIN: SigningDomain;
    const MAX_PAYLOAD_BYTES: usize;

    fn encode_cbor(&self) -> Vec<u8>;
    fn decode_cbor(bytes: &[u8]) -> Option<Self>;
}

#[derive(Debug)]
pub struct Signed<T: Signable> {
    bytes: Vec<u8>,
    payload: PhantomData<T>,
}

impl<T: Signable> Clone for Signed<T> {
    fn clone(&self) -> Self {
        Self { bytes: self.bytes.clone(), payload: PhantomData }
    }
}

/// A bounded payload and its COSE Sig_structure, ready for an external signer.
pub struct Prepared<T: Signable> {
    algorithm: SignatureAlgorithm,
    header: Vec<u8>,
    payload: Vec<u8>,
    signing_bytes: Vec<u8>,
    value_type: PhantomData<T>,
}

impl<T: Signable> Prepared<T> {
    pub fn signing_bytes(&self) -> &[u8] {
        &self.signing_bytes
    }

    /// Attaches a fixed-width COSE signature (Ed25519 or P-256 `r || s`).
    /// The resulting envelope is unverified until [`Signed::verify`] succeeds.
    pub fn attach(&self, signature: &[u8; 64]) -> Result<Signed<T>> {
        Signed::from_envelope(&self.header, &self.payload, signature)
    }

    /// Attaches a DER-encoded P-256 ECDSA signature as its fixed-width COSE equivalent.
    pub fn attach_der(&self, signature: &[u8]) -> Result<Signed<T>> {
        if self.algorithm != SignatureAlgorithm::EcdsaP256Sha256 {
            return Err(invalid());
        }
        let raw = p256_der_to_raw(signature).ok_or_else(invalid)?;
        self.attach(&raw)
    }
}

impl<T: Signable> Signed<T> {
    pub fn sign(value: &T, signer: &dyn Signer) -> Result<Self> {
        let prepared = Self::prepare(value, signer.algorithm())?;
        let signature = signer.sign_cose(prepared.signing_bytes())?;
        prepared.attach(&signature)
    }

    pub fn prepare(value: &T, algorithm: SignatureAlgorithm) -> Result<Prepared<T>> {
        let payload = value.encode_cbor();
        if payload.len() > T::MAX_PAYLOAD_BYTES {
            return Err(invalid());
        }
        let header = protected(algorithm, T::DOMAIN);
        let signing_bytes = signature_structure(&header, &payload);
        Ok(Prepared { algorithm, header, payload, signing_bytes, value_type: PhantomData })
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Self::check_size(bytes.len())?;
        Ok(Self { bytes: bytes.to_vec(), payload: PhantomData })
    }

    fn from_envelope(header: &[u8], payload: &[u8], signature: &[u8; 64]) -> Result<Self> {
        let bytes = envelope(header, payload, signature);
        Self::check_size(bytes.len())?;
        Ok(Self { bytes, payload: PhantomData })
    }

    fn check_size(len: usize) -> Result<()> {
        if len > T::MAX_PAYLOAD_BYTES.saturating_add(MAX_ENVELOPE_OVERHEAD) {
            return Err(invalid());
        }
        Ok(())
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Returns the canonical COSE_Sign1 envelope with a detached payload.
    pub fn into_detached(self) -> Result<Vec<u8>> {
        let (header, payload, signature) = self.parts().ok_or_else(invalid)?;
        if self.bytes != envelope(header, payload, signature) {
            return Err(invalid());
        }
        Ok(encode_envelope(header, None, signature))
    }

    /// Attaches the shared canonical payload so ordinary signature verification can check it.
    pub fn attach(value: &T, detached: &[u8]) -> Result<Self> {
        let mut decoder = Decoder::new(detached);
        let header = read_header(&mut decoder).ok_or_else(invalid)?;
        decoder.null().map_err(|_| invalid())?;
        let signature = read_signature(&mut decoder).ok_or_else(invalid)?;
        if decoder.position() != detached.len() || detached != encode_envelope(header, None, signature) {
            return Err(invalid());
        }
        let payload = value.encode_cbor();
        if payload.len() > T::MAX_PAYLOAD_BYTES {
            return Err(invalid());
        }
        Self::from_envelope(header, &payload, signature)
    }

    pub fn verify(&self, key: &PublicKey) -> Result<T> {
        let (header, payload, signature) = self.parts().ok_or_else(invalid)?;
        if header != protected(key.algorithm(), T::DOMAIN).as_slice()
            || self.bytes != envelope(header, payload, signature)
            || !key.verify_cose_signature(&signature_structure(header, payload), signature)
        {
            return Err(invalid());
        }
        Self::decode_payload(payload)
    }

    /// [`Self::verify`] for a key lent for one signing context only, whose signer signs `context ‖ Sig_structure`
    /// rather than the bare Sig_structure: a Logkeeper segment writer key signing a writer-tenure statement
    /// (`logkeeper/tenure/v1\0`). A signature over the bare Sig_structure, or under another context, does not verify.
    pub fn verify_in_context(&self, key: &PublicKey, context: &[u8]) -> Result<T> {
        let (header, payload, signature) = self.parts().ok_or_else(invalid)?;
        let structure = signature_structure(header, payload);
        let message = [context, structure.as_slice()].concat();
        if context.is_empty()
            || header != protected(key.algorithm(), T::DOMAIN).as_slice()
            || self.bytes != envelope(header, payload, signature)
            || !key.verify_cose_signature(&message, signature)
        {
            return Err(invalid());
        }
        Self::decode_payload(payload)
    }

    /// Reads the canonical payload with its expected signing domain, before a verification key is available.
    /// Use [`Self::verify`] before relying on any claims from the payload.
    pub fn unverified_payload(&self) -> Result<T> {
        let (header, payload, signature) = self.parts().ok_or_else(invalid)?;
        let algorithm = protected_algorithm(header).ok_or_else(invalid)?;
        if header != protected(algorithm, T::DOMAIN).as_slice()
            || self.bytes != envelope(header, payload, signature)
        {
            return Err(invalid());
        }
        Self::decode_payload(payload)
    }

    fn decode_payload(payload: &[u8]) -> Result<T> {
        let value = T::decode_cbor(payload).ok_or_else(invalid)?;
        if value.encode_cbor().as_slice() != payload {
            return Err(invalid());
        }
        Ok(value)
    }

    fn parts(&self) -> Option<(&[u8], &[u8], &[u8; 64])> {
        let mut decoder = Decoder::new(&self.bytes);
        let header = read_header(&mut decoder)?;
        let payload = decoder.bytes().ok()?;
        let signature = read_signature(&mut decoder)?;
        (decoder.position() == self.bytes.len() && payload.len() <= T::MAX_PAYLOAD_BYTES)
            .then_some((header, payload, signature))
    }
}

impl<T: Signable> PartialEq for Signed<T> {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl<T: Signable> Eq for Signed<T> {}

#[allow(clippy::expect_used, reason = "A `Vec` takes every write, and these fields have no encoder that can fail.")]
fn protected(algorithm: SignatureAlgorithm, domain: SigningDomain) -> Vec<u8> {
    let alg = match algorithm {
        SignatureAlgorithm::EcdsaP256Sha256 => COSE_ES256,
        SignatureAlgorithm::Ed25519 => COSE_EDDSA,
    };
    let mut buffer = Encoder::new(Vec::new());
    buffer.map(2).and_then(|b| b.u8(1)?.i32(alg)?.u8(3)?.str(domain.as_str())).expect("Vec write");
    buffer.into_writer()
}

fn protected_algorithm(header: &[u8]) -> Option<SignatureAlgorithm> {
    let mut decoder = Decoder::new(header);
    if decoder.map().ok()? != Some(2) || decoder.u8().ok()? != 1 {
        return None;
    }
    match decoder.i32().ok()? {
        COSE_ES256 => Some(SignatureAlgorithm::EcdsaP256Sha256),
        COSE_EDDSA => Some(SignatureAlgorithm::Ed25519),
        _ => None,
    }
}

fn read_header<'a>(decoder: &mut Decoder<'a>) -> Option<&'a [u8]> {
    if decoder.tag().ok()? != SIGN1 || decoder.array().ok()? != Some(4) {
        return None;
    }
    let header = decoder.bytes().ok()?;
    (decoder.map().ok()? == Some(0)).then_some(header)
}

fn read_signature<'a>(decoder: &mut Decoder<'a>) -> Option<&'a [u8; 64]> {
    decoder.bytes().ok()?.try_into().ok()
}

fn envelope(header: &[u8], payload: &[u8], signature: &[u8; 64]) -> Vec<u8> {
    encode_envelope(header, Some(payload), signature)
}

#[allow(clippy::expect_used, reason = "A `Vec` takes every write, and these fields have no encoder that can fail.")]
fn encode_envelope(header: &[u8], payload: Option<&[u8]>, signature: &[u8; 64]) -> Vec<u8> {
    let mut buffer = Encoder::new(Vec::new());
    buffer.tag(SIGN1).and_then(|b| {
        b.array(4)?.bytes(header)?.map(0)?;
        match payload {
            Some(payload) => b.bytes(payload)?,
            None => b.null()?,
        };
        b.bytes(signature)
    }).expect("Vec write");
    buffer.into_writer()
}

#[allow(clippy::expect_used, reason = "A `Vec` takes every write, and these fields have no encoder that can fail.")]
fn signature_structure(header: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut buffer = Encoder::new(Vec::new());
    buffer.array(4).and_then(|b| b.str("Signature1")?.bytes(header)?.bytes(&[])?.bytes(payload))
        .expect("Vec write");
    buffer.into_writer()
}

pub(crate) fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::SIGNATURE, "Invalid signed value")
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

    struct TestSigner {
        key: Ed25519KeyPair,
        public: PublicKey,
    }

    impl TestSigner {
        fn from_seed(seed: [u8; 32]) -> Self {
            let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
            let public = PublicKey::from_raw(SignatureAlgorithm::Ed25519, key.public_key().as_ref()).unwrap();
            Self { key, public }
        }
    }

    impl Signer for TestSigner {
        fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
            Ok(self.key.sign(message).as_ref().to_vec())
        }

        fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
            self.key.sign(message).as_ref().try_into().map_err(|_| invalid())
        }

        fn public_key(&self) -> &PublicKey { &self.public }
    }

    #[derive(Debug, PartialEq)]
    struct Statement(u8);

    impl Signable for Statement {
        const DOMAIN: SigningDomain = SigningDomain::TestStatement;
        const MAX_PAYLOAD_BYTES: usize = 2;

        fn encode_cbor(&self) -> Vec<u8> {
            let mut buffer = Encoder::new(Vec::new());
            buffer.u8(self.0).unwrap();
            buffer.into_writer()
        }

        fn decode_cbor(bytes: &[u8]) -> Option<Self> {
            Decoder::new(bytes).u8().ok().map(Self)
        }
    }

    struct OtherDomain;

    impl Signable for OtherDomain {
        const DOMAIN: SigningDomain = SigningDomain::OtherTestStatement;
        const MAX_PAYLOAD_BYTES: usize = 2;

        fn encode_cbor(&self) -> Vec<u8> { vec![1] }
        fn decode_cbor(_: &[u8]) -> Option<Self> { panic!("domain check precedes payload decoding") }
    }

    #[test]
    fn prepared_ed25519_signature_matches_synchronous_signing() {
        let signer = TestSigner::from_seed([7; 32]);
        let value = Statement(7);
        let prepared = Signed::prepare(&value, signer.algorithm()).unwrap();
        let raw = signer.sign_cose(prepared.signing_bytes()).unwrap();
        let external = prepared.attach(&raw).unwrap();

        assert_eq!(external, Signed::sign(&value, &signer).unwrap());
        assert_eq!(external.verify(signer.public_key()).unwrap(), value);
        assert_eq!(external.unverified_payload().unwrap(), value);
        assert!(Signed::<OtherDomain>::from_bytes(external.as_bytes()).unwrap().unverified_payload().is_err());
        assert!(prepared.attach_der(&[0x30, 6, 2, 1, 1, 2, 1, 2]).is_err());
    }

    /// A signer lent for one context signs `context ‖ Sig_structure`, as a Logkeeper segment writer key's tenure
    /// statements do.
    struct ContextSigner(TestSigner, &'static [u8]);

    impl Signer for ContextSigner {
        fn sign(&self, _: &[u8]) -> Result<Vec<u8>> { panic!("only COSE statements are signed in context") }

        fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
            self.0.sign_cose(&[self.1, message].concat())
        }

        fn public_key(&self) -> &PublicKey { self.0.public_key() }
    }

    #[test]
    fn a_signature_in_context_verifies_only_in_that_context() {
        const CONTEXT: &[u8] = b"logkeeper/tenure/v1\0";
        let lent = ContextSigner(TestSigner::from_seed([7; 32]), CONTEXT);
        let value = Statement(7);
        let signed = Signed::sign(&value, &lent).unwrap();
        assert_eq!(signed.verify_in_context(lent.public_key(), CONTEXT).unwrap(), value);
        assert!(signed.verify(lent.public_key()).is_err(), "a context signature is no bare COSE signature");
        assert!(signed.verify_in_context(lent.public_key(), b"logkeeper/batch/v3\0").is_err());
        assert!(signed.verify_in_context(lent.public_key(), b"").is_err());
        assert!(signed.verify_in_context(TestSigner::from_seed([8; 32]).public_key(), CONTEXT).is_err());

        let bare = Signed::sign(&value, &TestSigner::from_seed([7; 32])).unwrap();
        assert!(bare.verify_in_context(lent.public_key(), CONTEXT).is_err(), "a bare signature is no context signature");
    }

    #[test]
    fn prepared_p256_signature_accepts_canonical_der_and_verifies() {
        const PUBLIC: &[u8] = &[
            0x04, 0x50, 0xd0, 0x34, 0x6b, 0x61, 0x5c, 0x3a, 0xaf, 0x7b, 0x6d, 0x6b, 0xb2, 0x7a,
            0x57, 0x27, 0xd4, 0x2a, 0x08, 0xc8, 0x19, 0x0e, 0xfd, 0xf4, 0xc3, 0xfd, 0x49, 0x51,
            0x14, 0x17, 0xdd, 0xeb, 0x68, 0xcf, 0x0a, 0x3e, 0x29, 0xa6, 0x36, 0xe2, 0xc3, 0x41,
            0xef, 0x15, 0x54, 0xc2, 0x41, 0x13, 0x81, 0x68, 0xe1, 0xab, 0xdd, 0x5a, 0x82, 0xeb,
            0x02, 0x59, 0x93, 0xd0, 0x0c, 0x84, 0x99, 0x23, 0x1e,
        ];
        const DER: &[u8] = &[
            0x30, 0x44, 0x02, 0x20, 0x0a, 0x5b, 0x09, 0x73, 0xb5, 0x4f, 0x97, 0xa5, 0xb5, 0xee,
            0x9e, 0x69, 0x26, 0x81, 0x1c, 0x03, 0x57, 0x48, 0x8b, 0x94, 0x65, 0xae, 0xa3, 0xca,
            0xec, 0xe0, 0x94, 0x95, 0x8d, 0xa2, 0x51, 0xb7, 0x02, 0x20, 0x5c, 0xfc, 0x08, 0x69,
            0x09, 0xd3, 0x38, 0x2b, 0x3b, 0x8c, 0x84, 0xda, 0x9f, 0xe9, 0x75, 0xf5, 0x2d, 0xf5,
            0xe7, 0x8f, 0xbb, 0x02, 0x58, 0xc7, 0xc4, 0x47, 0xa1, 0x87, 0xa4, 0xaa, 0xbe, 0xa0,
        ];
        let algorithm = SignatureAlgorithm::EcdsaP256Sha256;
        let public = PublicKey::from_raw(algorithm, PUBLIC).unwrap();
        let value = Statement(7);
        let prepared = Signed::prepare(&value, algorithm).unwrap();
        let signed = prepared.attach_der(DER).unwrap();

        assert_eq!(signed.verify(&public).unwrap(), value);
        assert_eq!(signed.unverified_payload().unwrap(), value);
        let padded = [0x30, 7, 2, 2, 0, 0x80, 2, 1, 1];
        let mut raw = [0; 64];
        raw[31] = 0x80;
        raw[63] = 1;
        assert_eq!(prepared.attach_der(&padded).unwrap(), prepared.attach(&raw).unwrap());

        for invalid in [
            &[0x30, 6, 2, 1, 0x80, 2, 1, 1][..],
            &[0x30, 7, 2, 2, 0, 0x7f, 2, 1, 1],
            &[0x30, 6, 2, 1, 0, 2, 1, 1],
            &[0x30, 6, 2, 1, 1, 2, 1, 1, 0],
        ] {
            assert!(prepared.attach_der(invalid).is_err());
        }
    }

    #[test]
    fn signatures_bind_the_domain_and_refuse_noncanonical_cose() {
        for seed in [7, 9] {
            let signer = &TestSigner::from_seed([seed; 32]);
            let signed = Signed::sign(&Statement(7), signer).unwrap();
            assert_eq!(signed.verify(signer.public_key()).unwrap(), Statement(7));
            let bytes = signed.into_bytes();
            assert_eq!(bytes[0], 0xd2);
            assert!(Signed::<OtherDomain>::from_bytes(&bytes).unwrap().verify(signer.public_key()).is_err());
            let mut noncanonical = vec![0xd8, 18];
            noncanonical.extend_from_slice(&bytes[1..]);
            assert!(Signed::<Statement>::from_bytes(&noncanonical).unwrap().verify(signer.public_key()).is_err());

            let mut tampered = bytes;
            *tampered.last_mut().unwrap() ^= 1;
            assert!(Signed::<Statement>::from_bytes(&tampered).unwrap().verify(signer.public_key()).is_err());
        }
    }

    #[test]
    fn detached_signatures_bind_the_shared_payload_and_domain() {
        let signer = TestSigner::from_seed([7; 32]);
        let signed = Signed::sign(&Statement(7), &signer).unwrap();
        let detached = signed.clone().into_detached().unwrap();
        assert_eq!(Signed::attach(&Statement(7), &detached).unwrap().into_bytes(), signed.into_bytes());
        assert!(Signed::attach(&Statement(8), &detached).unwrap().verify(signer.public_key()).is_err());
        assert!(Signed::attach(&OtherDomain, &detached).unwrap().verify(signer.public_key()).is_err());
        let mut noncanonical = vec![0xd8, 18];
        noncanonical.extend_from_slice(&detached[1..]);
        assert!(Signed::attach(&Statement(7), &noncanonical).is_err());
    }

    #[test]
    fn even_a_valid_signature_cannot_admit_a_noncanonical_payload() {
        let signer = TestSigner::from_seed([7; 32]);
        let header = protected(signer.algorithm(), Statement::DOMAIN);
        let payload = [0x18, 0x07];
        let signature = signer.sign_cose(&signature_structure(&header, &payload)).unwrap();
        let bytes = envelope(&header, &payload, &signature);
        assert!(Signed::<Statement>::from_bytes(&bytes).unwrap().verify(signer.public_key()).is_err());
    }
}
