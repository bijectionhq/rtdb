//! A cell trust root's authority for one external escrow account generation.

use minicbor::{Decoder, Encoder};
use rtdb_crypto::signed::{Signable, Signed};
use rtdb_value::{
    error::{Anomaly, Result},
    names::{CellName, RootId},
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};

use crate::{capability::{MAX_KEYS, RootSigned}, rights::Right, trust_roots::AdmittedCapability};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Access {
    Issue,
    Hold,
    Recover,
}

/// Signed by a current operator root. The actor is the authenticated connection key.
/// The holder is the workload key whose tenure is allowed to hold and spend this account.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Tenure {
    pub cell: CellName,
    pub root: RootId,
    pub root_version: u64,
    pub database: [u8; 32],
    pub incarnation: [u8; 24],
    pub bound: [u8; 32],
    pub account: [u8; 32],
    pub generation: u64,
    pub actor: [u8; 32],
    pub holder: [u8; 32],
    pub access: Access,
    pub expires: Timestamp,
}

impl Tenure {
    pub fn verify(
        capability: &AdmittedCapability, root_id: &RootId, signatures: &[impl AsRef<[u8]>], now: rtdb_effects::WallTime,
    ) -> Result<Self> {
        if signatures.is_empty() || signatures.len() > MAX_KEYS {
            return Err(invalid());
        }
        let roots = capability.observed_roots(now)?;
        let root = roots.roots().root(root_id).ok_or_else(invalid)?;
        if !root.ceiling().rights.contains(Right::Write) || !capability.rights().contains(Right::Write)
            || !root.ceiling().coverage.contains(capability.coverage())
        {
            return Err(invalid());
        }
        let signed = RootSigned::new(signatures.iter().map(|bytes| Signed::from_bytes(bytes.as_ref())).collect::<Result<_>>()?)?;
        let claim: Self = root.rule().verify(&signed).ok_or_else(invalid)?;
        if &claim.root != root_id || claim.root_version != root.version() || &claim.cell != capability.cell()
            || claim.actor != capability.subject_key() || now.as_micros() >= claim.expires.0
            || claim.access == Access::Hold && claim.holder != claim.actor
        {
            return Err(invalid());
        }
        Ok(claim)
    }

    /// Stable across holder replacement and operator signing-key rotation.
    pub fn issuer(&self) -> [u8; 32] {
        self.namespace(b"rtdb.escrow/issuer/v1\0").finalize().into()
    }

    /// The receipt principal and lease holder for exactly this account generation and workload key.
    pub fn holder(&self) -> [u8; 32] {
        self.namespace(b"rtdb.escrow/holder/v1\0")
            .chain_update(self.bound)
            .chain_update(self.account)
            .chain_update(self.generation.to_be_bytes())
            .chain_update(self.holder)
            .finalize().into()
    }

    fn namespace(&self, domain: &[u8]) -> Sha256 {
        let mut digest = Sha256::new_with_prefix(domain);
        for field in [self.cell.as_str(), self.root.as_str()] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field.as_bytes());
        }
        digest.update(self.database);
        digest
    }
}

impl Signable for Tenure {
    const DOMAIN: &'static str = "rtdb.trust/external-tenure/v2";
    const MAX_PAYLOAD_BYTES: usize = 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let access = match self.access {
            Access::Issue => 1,
            Access::Hold => 2,
            Access::Recover => 3,
        };
        let mut encoder = Encoder::new(Vec::new());
        encoder.array(12).and_then(|e| e.str(self.cell.as_str())).and_then(|e| e.str(self.root.as_str()))
            .and_then(|e| e.u64(self.root_version)).and_then(|e| e.bytes(&self.database))
            .and_then(|e| e.bytes(&self.incarnation)).and_then(|e| e.bytes(&self.bound)).and_then(|e| e.bytes(&self.account))
            .and_then(|e| e.u64(self.generation)).and_then(|e| e.bytes(&self.actor))
            .and_then(|e| e.bytes(&self.holder)).and_then(|e| e.u8(access))
            .and_then(|e| e.i64(self.expires.0)).expect("Vec write");
        encoder.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(12) { return None; }
        let cell = CellName::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root = RootId::try_from(decoder.str().ok()?.to_owned()).ok()?;
        let root_version = decoder.u64().ok()?;
        let database = decoder.bytes().ok()?.try_into().ok()?;
        let incarnation = decoder.bytes().ok()?.try_into().ok()?;
        let bound = decoder.bytes().ok()?.try_into().ok()?;
        let account = decoder.bytes().ok()?.try_into().ok()?;
        let generation = decoder.u64().ok()?;
        let actor = decoder.bytes().ok()?.try_into().ok()?;
        let holder = decoder.bytes().ok()?.try_into().ok()?;
        let access = match decoder.u8().ok()? {
            1 => Access::Issue,
            2 => Access::Hold,
            3 => Access::Recover,
            _ => return None,
        };
        let expires = Timestamp(decoder.i64().ok()?);
        if decoder.position() != bytes.len() || root_version == 0 || generation == 0 || expires.0 <= 0 {
            return None;
        }
        Some(Self { cell, root, root_version, database, incarnation, bound, account, generation, actor, holder, access, expires })
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(crate::errors::WORKLOAD_GRANT, "The external tenure cannot be admitted under the observed roots")
}
