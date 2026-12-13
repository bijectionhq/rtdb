//! The neutral opaque carrier of extension evidence (seam revision R, N1 shape).
//!
//! A base carrier (a read result, a lifecycle record, a sealed birth, a successor's sources) HOLDS and FORWARDS a
//! [`PlacedEvidence`] and never opens it: it is the encoded critical extension arm `{tag, digest, bytes}`, where `tag`
//! names what the bytes encode, `digest` is the one identity two carriers compare, and `bytes` is the extension's own
//! encoding, unchanged from what the field held before the carrier existed (so wire and persisted bytes stay exact).
//!
//! Only the extension's codec constructs a carrier from a typed value and opens one back; base code reaches it through
//! [`PlacedEvidence::framed`] alone, which rehydrates a length-framed slot without reading its content (SHARD decision 1:
//! the content's refusal happens at the extension's admission, before any decision that depends on it).

use std::sync::Arc;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

/// What an extension arm's bytes encode. The carrier compares it and never interprets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EvidenceTag(u16);

impl EvidenceTag {
    /// The certificate of a cut on a placed database.
    pub const CUT_CERTIFICATE: Self = Self(1);
    /// The roster an evidenced, zero-query head refresh ships.
    pub const ACK_ROSTER: Self = Self(2);
    /// The time witness of a placed owner page.
    pub const TIME_WITNESS: Self = Self(3);
    /// The first placed Mark a database retains beside its head (the log stores and compares its bytes only).
    pub const PLACEMENT_MARK: Self = Self(4);
    /// A placed custody dependency at the accompanying cut.
    pub const CUSTODY_EDEP: Self = Self(5);
    /// An admitted Exact Applied frame awaiting comparison with the roster.
    pub const APPLIED_FRAME: Self = Self(6);

    pub const fn get(self) -> u16 { self.0 }
}

/// The encoded critical extension arm `{tag, digest, bytes}`. Equality is the tag and the bytes (the digest follows them).
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct PlacedEvidence {
    tag: EvidenceTag,
    digest: [u8; 32],
    bytes: Arc<[u8]>,
}

impl PlacedEvidence {
    /// Rehydrates the carrier from an extension slot's bytes. Reads only the framing the caller already checked; the content
    /// is opened, and refused when malformed, by the extension that admits it.
    pub fn framed(tag: EvidenceTag, bytes: impl Into<Arc<[u8]>>) -> Self {
        let bytes = bytes.into();
        Self { tag, digest: digest(tag, &bytes), bytes }
    }

    pub fn tag(&self) -> EvidenceTag { self.tag }

    /// The carrier's identity: SHA-256 over a domain separator, the tag and the bytes.
    pub fn digest(&self) -> &[u8; 32] { &self.digest }

    /// The extension's own encoding, byte for byte what the slot persists or the wire carries.
    pub fn bytes(&self) -> &[u8] { &self.bytes }
}

impl std::fmt::Debug for PlacedEvidence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlacedEvidence").field("tag", &self.tag).field("digest", &self.digest).field("len", &self.bytes.len()).finish()
    }
}

fn digest(tag: EvidenceTag, bytes: &[u8]) -> [u8; 32] {
    Sha256::new().chain_update(b"rtdb.evidence.v1").chain_update(tag.0.to_be_bytes()).chain_update(bytes).finalize().into()
}

/// A full-coverage certified version cut as base carriers hold it (a fork order, a fork image): the logical cut and the
/// opaque certificate the installed verifier admitted (`rtdb_shard_proof::CertifiedVersionCut::carried`). Base reads the
/// basis only; the certificate's incarnation and content are read by the placed verifier. The encoding is the admitted
/// cut's, byte for byte: `{"basis": …, "certificate": {…}}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarriedVersionCut {
    basis: rtdb_value::coord::Cut,
    #[serde(with = "cut_certificate")]
    certificate: PlacedEvidence,
}

impl CarriedVersionCut {
    /// Carries an admitted cut. Constructed only where the placed verifier admitted it.
    pub fn carried(basis: rtdb_value::coord::Cut, certificate: PlacedEvidence) -> Self {
        Self { basis, certificate }
    }

    pub fn basis(&self) -> rtdb_value::coord::Cut { self.basis }

    pub fn certificate(&self) -> &PlacedEvidence { &self.certificate }
}

/// Serde for a cut-certificate carrier nested in a JSON record: the bytes ARE the record's nested JSON object, so the record's
/// encoding is unchanged. The object is carried as JSON and never decoded as a certificate here.
pub mod cut_certificate {
    use super::*;

    pub fn serialize<S: Serializer>(evidence: &PlacedEvidence, serializer: S) -> Result<S::Ok, S::Error> {
        nested(evidence).map_err(<S::Error as serde::ser::Error>::custom)?.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<PlacedEvidence, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        if !value.is_object() { return Err(serde::de::Error::custom("a cut certificate is a JSON object")); }
        let bytes = serde_json::to_vec(&value).map_err(<D::Error as serde::de::Error>::custom)?;
        Ok(PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, bytes))
    }

    fn nested(evidence: &PlacedEvidence) -> Result<serde_json::Value, &'static str> {
        if evidence.tag != EvidenceTag::CUT_CERTIFICATE { return Err("the evidence is not a cut certificate"); }
        serde_json::from_slice(evidence.bytes()).map_err(|_| "the cut certificate is not JSON")
    }

    /// The same, for an optional field (`#[serde(default, skip_serializing_if = "Option::is_none", with = "…::optional")]`).
    pub mod optional {
        use super::*;

        pub fn serialize<S: Serializer>(evidence: &Option<PlacedEvidence>, serializer: S) -> Result<S::Ok, S::Error> {
            evidence.as_ref().map(nested).transpose().map_err(<S::Error as serde::ser::Error>::custom)?.serialize(serializer)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<PlacedEvidence>, D::Error> {
            #[derive(Deserialize)]
            struct Nested(#[serde(with = "crate::evidence::cut_certificate")] PlacedEvidence);
            Ok(Option::<Nested>::deserialize(deserializer)?.map(|Nested(evidence)| evidence))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_digest_binds_tag_and_bytes() {
        let a = PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, b"{}".to_vec());
        assert_eq!(a, PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, b"{}".to_vec()));
        assert_ne!(a.digest(), PlacedEvidence::framed(EvidenceTag::ACK_ROSTER, b"{}".to_vec()).digest());
        assert_ne!(a.digest(), PlacedEvidence::framed(EvidenceTag::CUT_CERTIFICATE, b"{ }".to_vec()).digest());
    }

    #[test]
    fn a_nested_certificate_keeps_its_record_bytes() {
        #[derive(Serialize, Deserialize)]
        struct Record {
            #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::evidence::cut_certificate::optional")]
            certificate: Option<PlacedEvidence>,
        }
        let bytes = br#"{"certificate":{"version":7,"judge":{"b":[1,2],"a":null}}}"#;
        let record: Record = serde_json::from_slice(bytes).unwrap();
        assert_eq!(record.certificate.as_ref().unwrap().bytes(), br#"{"version":7,"judge":{"b":[1,2],"a":null}}"#);
        assert_eq!(serde_json::to_vec(&record).unwrap(), bytes.to_vec());
        assert_eq!(serde_json::to_vec(&Record { certificate: None }).unwrap(), b"{}".to_vec());
        assert!(serde_json::from_slice::<Record>(br#"{"certificate":7}"#).is_err());
    }
}
