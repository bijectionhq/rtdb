use minicbor::{Decoder, Encoder};
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_value::names::{CellName, RootId};
use serde::{Deserialize, Serialize};

use crate::capability::{RootCeiling, RootRule, RootSigned, decode_ceiling, decode_rule, encode_ceiling, encode_rule};

/// An in-band rotation of one root of the cell's grant root set, signed under the root's current rule: every pool of
/// the cell adopts it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rotation {
    pub root_id: RootId,
    pub version: u64,
    pub ceiling: RootCeiling,
    pub rule: RootRule,
    /// The COSE_Sign1 bytes of the rotation statement under the root's current rule: one signature under a `Single`
    /// rule, or `k` to `n` by distinct keys under a `Threshold` rule.
    pub signatures: Vec<Vec<u8>>,
}

impl Rotation {
    pub fn statement(&self, cell: &CellName) -> Option<RotationStatement> {
        if self.version == 0 || !self.ceiling.valid() {
            return None;
        }
        Some(RotationStatement {
            cell: cell.clone(),
            root_id: self.root_id.clone(),
            version: self.version,
            ceiling: self.ceiling.clone(),
            rule: self.rule.clone(),
        })
    }

    pub(crate) fn authorized_by(&self, rule: &RootRule, cell: &CellName) -> bool {
        let Some(expected) = self.statement(cell) else {
            return false;
        };
        let Ok(signatures) = self
            .signatures
            .iter()
            .map(|bytes| Signed::<RotationStatement>::from_bytes(bytes))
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
    version: u64,
    ceiling: RootCeiling,
    rule: RootRule,
}

impl Signable for RotationStatement {
    const DOMAIN: &'static str = "rtdb.trust/root-rotation/v2";
    const MAX_PAYLOAD_BYTES: usize = 16 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut bytes = Encoder::new(Vec::new());
        bytes
            .array(5)
            .and_then(|e| {
                e.str(self.cell.as_str())?
                    .str(self.root_id.as_str())?
                    .u64(self.version)
            })
            .expect("encode root identity");
        encode_ceiling(&mut bytes, &self.ceiling).expect("encode root ceiling");
        encode_rule(&mut bytes, &self.rule).expect("encode root rule");
        bytes.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(5) {
            return None;
        }
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root_id = RootId::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let version = decoder.u64().ok()?;
        let ceiling = decode_ceiling(&mut decoder)?;
        let rule = decode_rule(&mut decoder)?;
        if decoder.position() != bytes.len() || version == 0 || !ceiling.valid() {
            return None;
        }
        Some(Self { cell, root_id, version, ceiling, rule })
    }
}
