//! The hash chain of one issuer's closures, from a signed mark to a committed one.

use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{fault, recovery_step};

const CHAIN: &[u8] = b"rtdb.recovery-issuer-chain/v1\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IssuerMark {
    pub issuer: Uuid,
    pub position: u64,
    pub chain: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClosureLink {
    pub before: IssuerMark,
    pub position: u64,
    pub effect: [u8; 32],
}

impl ClosureLink {
    pub fn after(self) -> Result<IssuerMark> {
        if !recovery_step::closure_advances_position(self.before.position, self.position) {
            return Err(fault("A recovery closure link does not advance its issuer"));
        }
        let mut digest = Sha256::new();
        digest.update(CHAIN);
        digest.update(self.before.issuer.as_bytes());
        digest.update(self.before.position.to_be_bytes());
        digest.update(self.before.chain);
        digest.update(self.position.to_be_bytes());
        digest.update(self.effect);
        Ok(IssuerMark { issuer: self.before.issuer, position: self.position, chain: digest.finalize().into() })
    }
}

/// Proves the complete interval by starting at the signed base mark and ending at
/// the mark opened from committed family material.
pub fn verify_issuer_interval(base: IssuerMark, target: IssuerMark, interval: &[ClosureLink]) -> Result<()> {
    let mut previous = base;
    for link in interval {
        if link.before != previous {
            return Err(fault("Recovery issuer chain omits or replaces a closure"));
        }
        previous = link.after()?;
    }
    if previous != target {
        return Err(fault("Recovery issuer chain does not reach the committed mark"));
    }
    Ok(())
}
