use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_domain::names::{CellName, RootId};
use serde::{Deserialize, Serialize};

use crate::capability::{RootCeiling, RootRule, RootSigned, decode_ceiling, decode_rule, encode_ceiling, encode_rule, link_step, MAX_KEYS};

/// An in-band rotation of one root of the cell's grant root set, signed under the root's current rule: every pool of
/// the cell adopts it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rotation {
    pub root_id: RootId,
    pub from_version: u64,
    #[serde(with = "wire_ceiling")]
    pub ceiling: RootCeiling,
    pub rule: RootRule,
    /// The detached COSE_Sign1 bytes of the rotation statement under the root's current rule: one signature under a `Single`
    /// rule, or `k` to `n` by distinct keys under a `Threshold` rule.
    pub signatures: Vec<Vec<u8>>,
}

impl Rotation {
    pub const MAX_SIGNATURE_BYTES: usize = 256;
    /// The largest request that carries a rotation: its rule and ceiling as JSON, which is less than eight times as long as
    /// their part of the signed statement, a signature by each key, and the root id and version.
    pub const MAX_REQUEST_BYTES: usize =
        8 * RotationStatement::MAX_PAYLOAD_BYTES + MAX_KEYS * (Self::MAX_SIGNATURE_BYTES + 8) + 1024;

    pub fn statement(&self, cell: &CellName) -> Option<RotationStatement> {
        if !link_step::rotation_statement_valid(true, self.from_version, self.ceiling.valid()) {
            return None;
        }
        let statement = RotationStatement {
            cell: cell.clone(),
            root_id: self.root_id.clone(),
            from_version: self.from_version,
            ceiling: self.ceiling.clone(),
            rule: self.rule.clone(),
        };
        (statement.encode_cbor().len() <= RotationStatement::MAX_PAYLOAD_BYTES).then_some(statement)
    }

    pub fn has_bounded_signatures(&self) -> bool {
        let within_cap = self.signatures.iter().all(|signature| signature.len() <= Self::MAX_SIGNATURE_BYTES);
        link_step::root_signed_new_valid(self.signatures.len(), MAX_KEYS, within_cap)
    }

    pub(crate) fn authorized_by(&self, rule: &RootRule, cell: &CellName) -> bool {
        if !self.has_bounded_signatures() {
            return false;
        }
        let Some(expected) = self.statement(cell) else {
            return false;
        };
        let Ok(signatures) = self
            .signatures
            .iter()
            .map(|bytes| Signed::attach(&expected, bytes))
            .collect::<rtdb_value::error::Result<Vec<_>>>()
        else {
            return false;
        };
        let Ok(signed) = RootSigned::new(signatures) else {
            return false;
        };
        rule.verify(&signed).is_some_and(|statement| statement == expected)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RotationStatement {
    cell: CellName,
    root_id: RootId,
    from_version: u64,
    ceiling: RootCeiling,
    rule: RootRule,
}

impl Signable for RotationStatement {
    const DOMAIN: SigningDomain = SigningDomain::RootRotation;
    const MAX_PAYLOAD_BYTES: usize = 16 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut bytes = Writer::new();
        bytes.array(5).str(self.cell.as_str()).str(self.root_id.as_str()).u64(self.from_version);
        encode_ceiling(&mut bytes, &self.ceiling);
        encode_rule(&mut bytes, &self.rule);
        bytes.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if decoder.array()? != 5 {
            return None;
        }
        let cell = decode_cell_name(&mut decoder)?;
        let root_id = decode_root_id(&mut decoder)?;
        let from_version = decoder.u64()?;
        let ceiling = decode_ceiling(&mut decoder)?;
        let rule = decode_rule(&mut decoder)?;
        if !link_step::rotation_statement_valid(decoder.finished(), from_version, ceiling.valid()) {
            return None;
        }
        Some(Self { cell, root_id, from_version, ceiling, rule })
    }
}

fn decode_cell_name(decoder: &mut Reader<'_>) -> Option<CellName> {
    CellName::try_from(decoder.str()?.to_owned()).ok()
}

fn decode_root_id(decoder: &mut Reader<'_>) -> Option<RootId> {
    RootId::try_from(decoder.str()?.to_owned()).ok()
}

// The peer frame carries the ceiling once in its compact signed representation.
mod wire_ceiling {
    use serde::{Deserializer, Serializer, de::Error as _};

    use super::*;

    pub(super) fn serialize<S: Serializer>(ceiling: &RootCeiling, serializer: S) -> Result<S::Ok, S::Error> {
        let mut bytes = Writer::new();
        encode_ceiling(&mut bytes, ceiling);
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(bytes.finish()))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<RootCeiling, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(D::Error::custom)?;
        let mut decoder = Reader::new(&bytes);
        let ceiling = decode_ceiling(&mut decoder).ok_or_else(|| D::Error::custom("Invalid rotation ceiling"))?;
        if !decoder.finished() {
            return Err(D::Error::custom("Trailing rotation ceiling bytes"));
        }
        Ok(ceiling)
    }
}
