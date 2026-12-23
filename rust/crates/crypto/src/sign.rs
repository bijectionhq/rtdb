use aws_lc_rs::signature::{self, UnparsedPublicKey, VerificationAlgorithm};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

pub type KeyDigest = [u8; 32];

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum ConnectionProof {
    #[default]
    Anonymous,
    Keyed(KeyDigest),
}

impl ConnectionProof {
    pub fn key(self) -> Option<KeyDigest> {
        match self {
            Self::Anonymous => None,
            Self::Keyed(digest) => Some(digest),
        }
    }

    pub fn is_keyed(self) -> bool {
        matches!(self, Self::Keyed(_))
    }

    pub fn from_x509_der(cert_der: &[u8]) -> Result<Self> {
        Ok(Self::Keyed(PublicKey::from_x509_der(cert_der)?.digest()))
    }
}

const P256_SPKI: &[u8] = &[
    0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01,
    0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
];
const ED25519_SPKI: &[u8] = &[
    0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SignatureAlgorithm {
    EcdsaP256Sha256,
    Ed25519,
}

impl SignatureAlgorithm {
    fn der_prefix(self) -> &'static [u8] {
        match self {
            Self::EcdsaP256Sha256 => P256_SPKI,
            Self::Ed25519 => ED25519_SPKI,
        }
    }

    fn der_signature(self) -> &'static dyn VerificationAlgorithm {
        match self {
            Self::EcdsaP256Sha256 => &signature::ECDSA_P256_SHA256_ASN1,
            Self::Ed25519 => &signature::ED25519,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicKey {
    spki: Box<[u8]>,
    algorithm: SignatureAlgorithm,
}

impl PublicKey {
    pub fn from_spki(spki: &[u8]) -> Result<Self> {
        let algorithm = match spki {
            spki if spki.strip_prefix(P256_SPKI).is_some_and(|point| matches!(point, [4, coordinates @ ..] if coordinates.len() == 64)) =>
                SignatureAlgorithm::EcdsaP256Sha256,
            spki if spki.strip_prefix(ED25519_SPKI).is_some_and(|point| point.len() == 32) =>
                SignatureAlgorithm::Ed25519,
            _ => return Err(refused("Expected canonical P-256 or Ed25519 SubjectPublicKeyInfo")),
        };
        UnparsedPublicKey::new(algorithm.der_signature(), spki)
            .parse()
            .map_err(|_| refused("The SubjectPublicKeyInfo key is invalid"))?;
        Ok(Self { spki: spki.into(), algorithm })
    }

    pub fn from_raw(algorithm: SignatureAlgorithm, raw: &[u8]) -> Result<Self> {
        if raw.len() > 65 {
            return Err(refused("The public key is too long"));
        }
        let mut spki = Vec::with_capacity(algorithm.der_prefix().len() + raw.len());
        spki.extend_from_slice(algorithm.der_prefix());
        spki.extend_from_slice(raw);
        Self::from_spki(&spki)
    }

    pub fn from_x509_der(cert_der: &[u8]) -> Result<Self> {
        let spki = extract_x509_spki(cert_der)
            .ok_or_else(|| refused("Expected a DER X.509 certificate with canonical SubjectPublicKeyInfo"))?;
        Self::from_spki(spki)
    }

    pub fn algorithm(&self) -> SignatureAlgorithm {
        self.algorithm
    }

    pub fn spki(&self) -> &[u8] {
        &self.spki
    }

    #[allow(clippy::indexing_slicing, reason = "`from_spki` keeps only an SPKI that begins with the prefix of its algorithm.")]
    pub fn raw(&self) -> &[u8] {
        &self.spki[self.algorithm.der_prefix().len()..]
    }

    pub fn digest(&self) -> KeyDigest {
        Sha256::digest(self.spki()).into()
    }

    pub(crate) fn verify_cose_signature(&self, message: &[u8], signature: &[u8; 64]) -> bool {
        let algorithm: &dyn VerificationAlgorithm = match self.algorithm {
            SignatureAlgorithm::EcdsaP256Sha256 => &signature::ECDSA_P256_SHA256_FIXED,
            SignatureAlgorithm::Ed25519 => &signature::ED25519,
        };
        self.verify(algorithm, message, signature)
    }

    pub fn verify_der_signature(&self, message: &[u8], signature: &[u8]) -> bool {
        self.verify(self.algorithm.der_signature(), message, signature)
    }

    fn verify(&self, algorithm: &'static dyn VerificationAlgorithm, message: &[u8], signature: &[u8]) -> bool {
        let verify = || UnparsedPublicKey::new(algorithm, self.spki()).verify(message, signature).is_ok();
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

fn read_der_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8], &[u8])> {
    let &tag = input.first()?;
    let &first_len = input.get(1)?;
    let (header, len) = if first_len < 0x80 {
        (2usize, usize::from(first_len))
    } else {
        if first_len == 0x80 || first_len > 0x84 {
            return None;
        }
        let count = usize::from(first_len & 0x7f);
        let len_bytes = input.get(2..2 + count)?;
        if len_bytes.first() == Some(&0) {
            return None;
        }
        let mut len = 0usize;
        for &byte in len_bytes {
            len = (len << 8) | usize::from(byte);
        }
        if len < 0x80 {
            return None;
        }
        (2 + count, len)
    };
    let end = header.checked_add(len)?;
    let whole = input.get(..end)?;
    let content = input.get(header..end)?;
    let rest = input.get(end..)?;
    Some((tag, whole, content, rest))
}

pub(crate) fn p256_der_to_raw(signature: &[u8]) -> Option<[u8; 64]> {
    fn scalar<'a>(input: &'a [u8], output: &mut [u8]) -> Option<&'a [u8]> {
        let (tag, _, bytes, rest) = read_der_tlv(input)?;
        if tag != 0x02 {
            return None;
        }
        let magnitude = match bytes {
            [0, magnitude @ ..] if magnitude.first().is_some_and(|byte| *byte >= 0x80) => magnitude,
            [1..=0x7f, ..] => bytes,
            _ => return None,
        };
        let start = output.len().checked_sub(magnitude.len())?;
        output.get_mut(start..)?.copy_from_slice(magnitude);
        Some(rest)
    }

    let (tag, _, scalars, rest) = read_der_tlv(signature)?;
    if tag != 0x30 || !rest.is_empty() {
        return None;
    }
    let mut raw = [0; 64];
    let (r, s) = raw.split_at_mut(32);
    let rest = scalar(scalars, r)?;
    scalar(rest, s)?.is_empty().then_some(raw)
}

fn extract_x509_spki(cert_der: &[u8]) -> Option<&[u8]> {
    let (cert_tag, _, cert_body, cert_rest) = read_der_tlv(cert_der)?;
    if cert_tag != 0x30 || !cert_rest.is_empty() {
        return None;
    }
    let (tbs_tag, _, mut tbs, rest) = read_der_tlv(cert_body)?;
    if tbs_tag != 0x30 {
        return None;
    }
    let (sig_alg_tag, _, _, rest) = read_der_tlv(rest)?;
    let (sig_val_tag, _, _, rest) = read_der_tlv(rest)?;
    if sig_alg_tag != 0x30 || sig_val_tag != 0x03 || !rest.is_empty() {
        return None;
    }
    if tbs.first() == Some(&0xa0) {
        let (_, _, _, after_version) = read_der_tlv(tbs)?;
        tbs = after_version;
    }
    for expected in [0x02u8, 0x30, 0x30, 0x30, 0x30] {
        let (tag, _, _, next) = read_der_tlv(tbs)?;
        if tag != expected {
            return None;
        }
        tbs = next;
    }
    let (spki_tag, spki_tlv, _, _) = read_der_tlv(tbs)?;
    (spki_tag == 0x30).then_some(spki_tlv)
}

fn refused(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::SIGNATURE, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

    #[test]
    fn ed25519_spki_has_one_encoding_for_a_key() {
        let pair = Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap();
        let key = PublicKey::from_raw(SignatureAlgorithm::Ed25519, pair.public_key().as_ref()).unwrap();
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
        let mut invalid_point = P256_SPKI.to_vec();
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
