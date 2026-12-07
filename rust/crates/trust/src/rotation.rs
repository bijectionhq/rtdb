use std::convert::Infallible;

use minicbor::{Decoder, Encoder, encode};
use rtdb_crypto::{PublicKey, signed::{Signable, Signed}};
use serde::{Deserialize, Serialize};

use crate::capability::{MAX_KEYS, NamedKey, RootDefinition, RootRule, Scope, Signature};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Rotation {
    pub root_id: String,
    pub version: u64,
    pub definition: RootDefinition,
    pub signatures: Vec<Signature>,
}

impl Rotation {
    pub fn statement(&self, cell: &str, pool: &str) -> Option<RotationStatement> {
        if self.version == 0 || !self.definition.maximum_scope.valid() || !self.definition.rule.valid() {
            return None;
        }
        Some(RotationStatement {
            cell: cell.into(), pool: pool.into(), root_id: self.root_id.clone(),
            version: self.version, definition: self.definition.clone(),
        })
    }

    pub(crate) fn authorized_by(&self, rule: &RootRule, cell: &str, pool: &str) -> bool {
        let Some(expected) = self.statement(cell, pool) else { return false; };
        rule.check_signers(&self.signatures, |key, signature| {
            Signed::<RotationStatement>::from_bytes(signature)
                .and_then(|signed| signed.verify(key))
                .is_ok_and(|statement| statement == expected)
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RotationStatement {
    cell: String,
    pool: String,
    root_id: String,
    version: u64,
    definition: RootDefinition,
}

impl Signable for RotationStatement {
    const DOMAIN: &'static str = "rtdb.trust/root-rotation/v1";
    const MAX_PAYLOAD_BYTES: usize = 16 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut bytes = Encoder::new(Vec::new());
        bytes.array(6).and_then(|e| e.str(&self.cell)?.str(&self.pool)?.str(&self.root_id)?.u64(self.version))
            .expect("encode root identity");
        encode_scope(&mut bytes, &self.definition.maximum_scope).expect("encode root coverage");
        encode_rule(&mut bytes, &self.definition.rule).expect("encode root rule");
        bytes.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(6) { return None; }
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let root_id = decoder.str().ok()?.to_owned();
        let version = decoder.u64().ok()?;
        let maximum_scope = decode_scope(&mut decoder, true)?;
        let rule = decode_rule(&mut decoder)?;
        if decoder.position() != bytes.len() || version == 0 || !maximum_scope.valid() || !rule.valid() {
            return None;
        }
        Some(Self { cell, pool, root_id, version, definition: RootDefinition { maximum_scope, rule } })
    }
}

fn encode_scope(encoder: &mut Encoder<Vec<u8>>, scope: &Scope) -> Result<(), encode::Error<Infallible>> {
    match scope {
        Scope::Pool => { encoder.array(1)?.u8(0)?; }
        Scope::FeedKey { start, end } => { encoder.array(3)?.u8(1)?.bytes(start)?.bytes(end)?; }
        Scope::DatabaseId { database_id } => { encoder.array(2)?.u8(2)?.bytes(database_id)?; }
        Scope::Footprint { scope } => {
            encoder.array(2)?.u8(3)?;
            encode_scope(encoder, scope)?;
        }
    }
    Ok(())
}

fn decode_scope(decoder: &mut Decoder<'_>, allows_footprint: bool) -> Option<Scope> {
    let count = decoder.array().ok()??;
    match (decoder.u8().ok()?, count) {
        (0, 1) => Some(Scope::Pool),
        (1, 3) => Some(Scope::FeedKey {
            start: decoder.bytes().ok()?.to_vec(), end: decoder.bytes().ok()?.to_vec(),
        }),
        (2, 2) => Some(Scope::DatabaseId { database_id: decoder.bytes().ok()?.try_into().ok()? }),
        (3, 2) if allows_footprint => Some(Scope::Footprint { scope: Box::new(decode_scope(decoder, false)?) }),
        _ => None,
    }
}

fn encode_rule(encoder: &mut Encoder<Vec<u8>>, rule: &RootRule) -> Result<(), encode::Error<Infallible>> {
    match rule {
        RootRule::Single { key } => { encoder.array(2)?.u8(0)?.bytes(key.spki())?; }
        RootRule::KOfN { k, keys } => {
            encoder.array(3)?.u8(1)?.u64(*k as u64)?.array(keys.len() as u64)?;
            for key in keys {
                encoder.array(2)?.str(&key.key_id)?.bytes(key.key.spki())?;
            }
        }
    }
    Ok(())
}

fn decode_rule(decoder: &mut Decoder<'_>) -> Option<RootRule> {
    let count = decoder.array().ok()??;
    match (decoder.u8().ok()?, count) {
        (0, 2) => Some(RootRule::Single { key: PublicKey::from_spki(decoder.bytes().ok()?).ok()? }),
        (1, 3) => {
            let k = usize::try_from(decoder.u64().ok()?).ok()?;
            let key_count = usize::try_from(decoder.array().ok()??).ok()?;
            if key_count > MAX_KEYS { return None; }
            let mut keys = Vec::with_capacity(key_count);
            for _ in 0..key_count {
                if decoder.array().ok()? != Some(2) { return None; }
                keys.push(NamedKey {
                    key_id: decoder.str().ok()?.to_owned(),
                    key: PublicKey::from_spki(decoder.bytes().ok()?).ok()?,
                });
            }
            Some(RootRule::KOfN { k, keys })
        }
        _ => None,
    }
}
