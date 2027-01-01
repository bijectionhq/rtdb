use std::sync::{Arc, OnceLock};

use aws_lc_rs::signature::{self, ParsedPublicKey, UnparsedPublicKey, VerificationAlgorithm};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::{ConnectionProof, KeyDigest, SignatureAlgorithm, der_step::{self, SignatureEncoding}, envelope_step};

impl ConnectionProof {
    pub fn from_x509_der(cert_der: &[u8]) -> Result<Self> {
        Ok(Self::Keyed(PublicKey::from_x509_der(cert_der)?.digest()))
    }
}

impl SignatureAlgorithm {
    pub(crate) const ALL: [Self; 2] = [Self::EcdsaP256Sha256, Self::Ed25519];

    fn der_signature(self) -> &'static dyn VerificationAlgorithm {
        match self {
            Self::EcdsaP256Sha256 => &signature::ECDSA_P256_SHA256_ASN1,
            Self::Ed25519 => &signature::ED25519,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicKey {
    spki: SharedSpki,
    algorithm: SignatureAlgorithm,
}

/// Clones of the same validated key share its canonical bytes and public, read-only provider state.
#[derive(Clone)]
struct SharedSpki(Arc<KeyVerifiers>);

struct KeyVerifiers {
    bytes: Box<[u8]>,
    digest: OnceLock<KeyDigest>,
    der: OnceLock<ParsedPublicKey>,
    p256_fixed: OnceLock<ParsedPublicKey>,
}

impl From<&[u8]> for SharedSpki {
    fn from(bytes: &[u8]) -> Self {
        Self(Arc::new(KeyVerifiers {
            bytes: bytes.into(), digest: OnceLock::new(),
            der: OnceLock::new(), p256_fixed: OnceLock::new(),
        }))
    }
}

impl std::fmt::Debug for SharedSpki {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0.bytes, out)
    }
}

impl PartialEq for SharedSpki {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || envelope_step::same_encoding(&self.0.bytes, &other.0.bytes)
    }
}

impl Eq for SharedSpki {}

impl PublicKey {
    pub fn from_spki(spki: &[u8]) -> Result<Self> {
        let algorithm = der_step::key_algorithm(spki)
            .ok_or_else(|| refused("Expected canonical P-256 or Ed25519 SubjectPublicKeyInfo"))?;
        UnparsedPublicKey::new(algorithm.der_signature(), spki)
            .parse()
            .map_err(|_| refused("The SubjectPublicKeyInfo key is invalid"))?;
        Ok(Self { spki: spki.into(), algorithm })
    }

    pub fn from_raw(algorithm: SignatureAlgorithm, raw: &[u8]) -> Result<Self> {
        if !crate::sign_step::raw_key_fits(raw.len()) {
            return Err(refused("The public key is too long"));
        }
        Self::from_spki(&der_step::encode_spki(algorithm, raw))
    }

    pub fn from_x509_der(cert_der: &[u8]) -> Result<Self> {
        let spki = der_step::certified_key(cert_der)
            .ok_or_else(|| refused("Expected a DER X.509 certificate with canonical SubjectPublicKeyInfo"))?;
        Self::from_spki(spki)
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        self.algorithm
    }

    pub fn spki(&self) -> &[u8] {
        &self.spki.0.bytes
    }

    pub fn raw(&self) -> &[u8] {
        der_step::raw_key(self.algorithm, self.spki())
    }

    pub fn digest(&self) -> KeyDigest {
        *self.spki.0.digest.get_or_init(|| Sha256::digest(self.spki()).into())
    }

    pub(crate) fn verify_cose_signature(&self, message: &[u8], signature: &[u8; 64]) -> bool {
        self.verify(SignatureEncoding::Cose, message, signature)
    }

    pub fn verify_der_signature(&self, message: &[u8], signature: &[u8]) -> bool {
        self.verify(SignatureEncoding::Der, message, signature)
    }

    fn verifier(&self, encoding: SignatureEncoding) -> Option<&ParsedPublicKey> {
        let keys = &self.spki.0;
        let (slot, algorithm): (_, &'static dyn VerificationAlgorithm) =
            if der_step::needs_fixed_p256(self.algorithm, encoding) {
                (&keys.p256_fixed, &signature::ECDSA_P256_SHA256_FIXED)
            } else {
                (&keys.der, self.algorithm.der_signature())
            };
        if let Some(key) = slot.get() { return Some(key); }
        // A provider failure must not poison future attempts. A concurrent first use may have filled the slot.
        let parsed = ParsedPublicKey::new(algorithm, self.spki()).ok()?;
        let _ = slot.set(parsed);
        slot.get()
    }

    fn verify(&self, encoding: SignatureEncoding, message: &[u8], signature: &[u8]) -> bool {
        let verify = || self.verifier(encoding).is_some_and(|key| key.verify_sig(message, signature).is_ok());
        #[cfg(any(test, feature = "test-support"))]
        if self.algorithm == SignatureAlgorithm::Ed25519 {
            return crate::simulation::verify_ed25519(self.spki(), message, signature, verify);
        }
        verify()
    }
}

pub trait Signer: Send + Sync {
    fn sign(&self, message: &[u8]) -> Result<Vec<u8>>;
    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]>;
    fn public_key(&self) -> &PublicKey;

    fn key_digest(&self) -> KeyDigest {
        self.public_key().digest()
    }

    fn algorithm(&self) -> SignatureAlgorithm {
        self.public_key().algorithm()
    }

    fn spki(&self) -> Vec<u8> {
        self.public_key().spki().to_vec()
    }
}

#[derive(Serialize)]
struct KeyFields<'a> {
    algorithm: SignatureAlgorithm,
    public_key: &'a [u8],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DecodedKeyFields {
    algorithm: SignatureAlgorithm,
    public_key: Vec<u8>,
}

impl Serialize for PublicKey {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        KeyFields { algorithm: self.algorithm(), public_key: self.raw() }.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PublicKey {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let wire = DecodedKeyFields::deserialize(deserializer)?;
        Self::from_raw(wire.algorithm, &wire.public_key).map_err(serde::de::Error::custom)
    }
}

fn refused(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::SIGNATURE, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

    #[test]
    fn clones_share_parsed_keys_and_digest_but_verify_each_message() {
        fn shared<T: Send + Sync>() {}
        shared::<PublicKey>();
        let signer = crate::SigningKey::from_ed25519_seed(&[12; 32]);
        let key = signer.public_key();
        let copy = key.clone();
        let separate = PublicKey::from_spki(key.spki()).unwrap();
        let signature = signer.sign_cose(b"statement").unwrap();
        assert_eq!(key.spki().as_ptr(), copy.spki().as_ptr());
        assert_eq!(copy.digest(), KeyDigest::from(Sha256::digest(key.spki())));
        assert_eq!(key.spki.0.digest.get(), Some(&copy.digest()));
        assert!(copy.verify_cose_signature(b"statement", &signature));
        assert!(key.verify_der_signature(b"statement", &signature));
        assert!(!copy.verify_der_signature(b"different", &signature));
        assert!(std::ptr::eq(
            key.verifier(SignatureEncoding::Der).unwrap(),
            copy.verifier(SignatureEncoding::Cose).unwrap(),
        ));
        assert!(key.spki.0.p256_fixed.get().is_none());
        assert!(separate.spki.0.der.get().is_none());
        assert_eq!(key, &copy);
        assert_eq!(copy, separate);
        assert_ne!(key, crate::SigningKey::from_ed25519_seed(&[13; 32]).public_key());
        assert_eq!(format!("{copy:?}"), format!("{separate:?}"));
    }

    #[test]
    fn p256_retains_distinct_verifiers_for_fixed_and_der_signatures() {
        let pair = signature::EcdsaKeyPair::generate(&signature::ECDSA_P256_SHA256_FIXED_SIGNING).unwrap();
        let signer = crate::SigningKey::from_pkcs8(pair.to_pkcs8v1().unwrap().as_ref()).unwrap();
        let key = signer.public_key();
        let copy = key.clone();
        let der = signer.sign(b"grant").unwrap();
        let fixed = signer.sign_cose(b"grant").unwrap();
        assert!(copy.verify_der_signature(b"grant", &der));
        assert!(key.spki.0.p256_fixed.get().is_none());
        assert!(key.verify_cose_signature(b"grant", &fixed));
        assert!(!copy.verify_der_signature(b"other", &der));
        assert!(!key.verify_cose_signature(b"other", &fixed));
        let parsed = key.verifier(SignatureEncoding::Cose).unwrap();
        assert!(std::ptr::eq(parsed, copy.verifier(SignatureEncoding::Cose).unwrap()));
        assert!(!std::ptr::eq(parsed, copy.verifier(SignatureEncoding::Der).unwrap()));
    }

    #[test]
    fn key_forms_require_their_own_prefix_width_and_point_marker() {
        let p256 = SignatureAlgorithm::EcdsaP256Sha256.key_form();
        let ed = SignatureAlgorithm::Ed25519.key_form();
        let mut point = der_step::P256_SPKI.to_vec();
        point.push(4);
        point.extend_from_slice(&[0; 64]);
        assert_eq!(der_step::key_algorithm(&point), Some(SignatureAlgorithm::EcdsaP256Sha256));
        assert!(der_step::is_key(&point, p256));
        assert!(!der_step::is_key(&point, ed));
        point[der_step::P256_SPKI.len()] = 2;
        assert_eq!(der_step::key_algorithm(&point), None);
        assert!(!der_step::is_key(&point, p256));

        let mut key = der_step::ED25519_SPKI.to_vec();
        key.extend_from_slice(&[0; 32]);
        assert_eq!(der_step::key_algorithm(&key), Some(SignatureAlgorithm::Ed25519));
        assert!(der_step::is_key(&key, ed));
        assert!(!der_step::is_key(&key, p256));
        key.push(0);
        assert_eq!(der_step::key_algorithm(&key), None);
        assert!(!der_step::is_key(&key, ed));
    }

    #[test]
    fn ed25519_spki_has_one_encoding_for_a_key() {
        let pair = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, pair.public_key().as_ref()).unwrap();
        assert_eq!(key.raw(), pair.public_key().as_ref());
        assert_eq!(PublicKey::from_spki(key.spki()).unwrap(), key);

        let mut nonminimal = vec![0x30, 0x81];
        nonminimal.extend_from_slice(&key.spki()[1..]);
        assert!(PublicKey::from_spki(&nonminimal).is_err());
        let mut trailing = key.spki().to_vec();
        trailing.push(0);
        assert!(PublicKey::from_spki(&trailing).is_err());
    }

    #[test]
    fn public_key_deserialization_reports_the_deserializers_error() {
        use serde::de::value::{Error, UnitDeserializer};

        let result: std::result::Result<PublicKey, Error> =
            PublicKey::deserialize(UnitDeserializer::new());
        assert!(result.is_err());
    }

    #[test]
    fn p256_spki_refuses_an_invalid_point() {
        let mut invalid_point = der_step::P256_SPKI.to_vec();
        invalid_point.push(4);
        invalid_point.extend_from_slice(&[0; 64]);
        assert!(PublicKey::from_spki(&invalid_point).is_err());
    }

    fn der_tlv(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        if body.len() < 0x80 {
            out.push(body.len() as u8);
        } else {
            let len_bytes = (body.len() as u32).to_be_bytes();
            let first = len_bytes.iter().position(|&b| b != 0).unwrap();
            let slice = &len_bytes[first..];
            out.push(0x80 | slice.len() as u8);
            out.extend_from_slice(slice);
        }
        out.extend_from_slice(body);
        out
    }

    fn synthetic_cert(serial: u8, spki: &[u8]) -> Vec<u8> {
        let mut tbs = Vec::new();
        tbs.extend_from_slice(&der_tlv(0xa0, &der_tlv(0x02, &[2])));
        tbs.extend_from_slice(&der_tlv(0x02, &[serial]));
        tbs.extend_from_slice(&der_tlv(0x30, &[]));
        tbs.extend_from_slice(&der_tlv(0x30, &[]));
        tbs.extend_from_slice(&der_tlv(0x30, &[]));
        tbs.extend_from_slice(&der_tlv(0x30, &[]));
        tbs.extend_from_slice(spki);
        let mut cert = der_tlv(0x30, &tbs);
        cert.extend_from_slice(&der_tlv(0x30, &[]));
        cert.extend_from_slice(&der_tlv(0x03, &[0]));
        der_tlv(0x30, &cert)
    }

    #[test]
    fn x509_der_extracts_spki_digest_invariant_across_certificate_renewal() {
        let pair = Ed25519KeyPair::from_seed_unchecked(&[9; 32]).unwrap();
        let key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, pair.public_key().as_ref()).unwrap();
        let first = synthetic_cert(1, key.spki());
        let renewed = synthetic_cert(2, key.spki());
        assert_ne!(first, renewed);
        assert_eq!(ConnectionProof::from_x509_der(&first).unwrap(), ConnectionProof::Keyed(key.digest()));
        assert_eq!(ConnectionProof::from_x509_der(&renewed).unwrap(), ConnectionProof::Keyed(key.digest()));

        let mut trailing = first;
        trailing.push(0);
        assert!(ConnectionProof::from_x509_der(&trailing).is_err());
        assert!(ConnectionProof::from_x509_der(&synthetic_cert(3, &der_tlv(0x30, &[1, 2, 3]))).is_err());
    }
}
