use std::marker::PhantomData;

use minicbor::{Decoder, Encoder, data::Tag};
use rtdb_value::error::{Anomaly, Result};

use crate::{PublicKey, SignatureAlgorithm, Signer};

const SIGN1: Tag = Tag::new(18);
const MAX_ENVELOPE_OVERHEAD: usize = 256;

pub trait Signable: Sized {
    const DOMAIN: &'static str;
    const MAX_PAYLOAD_BYTES: usize;

    fn encode_cbor(&self) -> Vec<u8>;
    fn decode_cbor(bytes: &[u8]) -> Option<Self>;
}

#[derive(Clone, Debug)]
pub struct Signed<T: Signable> {
    bytes: Vec<u8>,
    payload: PhantomData<T>,
}

impl<T: Signable> Signed<T> {
    pub fn sign(value: &T, signer: &dyn Signer) -> Result<Self> {
        let header = protected(signer.algorithm(), T::DOMAIN);
        let payload = value.encode_cbor();
        if payload.len() > T::MAX_PAYLOAD_BYTES {
            return Err(invalid());
        }
        let signature = signer.sign_cose(&signature_structure(&header, &payload))?;
        let bytes = envelope(&header, &payload, &signature);
        Self::from_bytes(&bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > T::MAX_PAYLOAD_BYTES.saturating_add(MAX_ENVELOPE_OVERHEAD) {
            return Err(invalid());
        }
        Ok(Self { bytes: bytes.to_vec(), payload: PhantomData })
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
        Self::from_bytes(&envelope(header, &payload, signature))
    }

    pub fn verify(&self, key: &PublicKey) -> Result<T> {
        let (header, payload, signature) = self.parts().ok_or_else(invalid)?;
        if header != protected(key.algorithm(), T::DOMAIN).as_slice()
            || self.bytes != envelope(header, payload, signature)
            || !key.verify_cose_signature(&signature_structure(header, payload), signature)
        {
            return Err(invalid());
        }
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

fn protected(algorithm: SignatureAlgorithm, domain: &str) -> Vec<u8> {
    let alg = match algorithm { SignatureAlgorithm::EcdsaP256Sha256 => -7, SignatureAlgorithm::Ed25519 => -8 };
    let mut buffer = Encoder::new(Vec::new());
    buffer.map(2).and_then(|b| b.u8(1)?.i32(alg)?.u8(3)?.str(domain)).expect("Vec write");
    buffer.into_writer()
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
        const DOMAIN: &'static str = "rtdb.identity/test-statement/v1";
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
        const DOMAIN: &'static str = "rtdb.identity/other-test-statement/v1";
        const MAX_PAYLOAD_BYTES: usize = 2;

        fn encode_cbor(&self) -> Vec<u8> { vec![1] }
        fn decode_cbor(_: &[u8]) -> Option<Self> { panic!("domain check precedes payload decoding") }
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
