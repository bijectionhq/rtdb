//! One value for the log a retained cut descends from.
//!
//! Each position takes its value from the one before it, its number, its time and what took it. The value is taken under the
//! token key, so a record or a checkpoint that outlives an erase gives nobody without that key a guess to test.
//! It costs one derivation for a position and reads no state. A setting or a reclaim that takes no position is not in it.

use super::*;
use rtdb_domain::retry_identity::RetryIdentity;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ancestry_step;

use ancestry_step::Taken;

const DOMAIN: &[u8] = b"rtdb.memory/ancestry/v1\0";

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Ancestry(pub(super) Digest);

/// What took a position.
pub(super) enum Step<'a> {
    /// A decision, by its receipt key, its fingerprint and which arm applied, if one did.
    Decided { receipt: &'a RetryIdentity, fingerprint: &'a Digest, branch: Option<rtdb_typed::submit::Branch> },
    /// The erases another member issued, resolved here.
    Resolved(&'a BTreeSet<KeyId>),
    /// A restore to this cut.
    Restored(u64),
    /// A pin or another register edit.
    Control,
}

impl Step<'_> {
    fn taken(&self) -> Taken {
        match self {
            Self::Decided { branch, .. } => Taken::Decided {
                alternative: branch.map(|arm| matches!(arm, rtdb_typed::submit::Branch::Alternative)),
            },
            Self::Resolved(_) => Taken::Resolved,
            Self::Restored(_) => Taken::Restored,
            Self::Control => Taken::Control,
        }
    }

    /// The byte of what took the position, then what that names.
    fn bytes(&self) -> Vec<u8> {
        let mut took = vec![ancestry_step::tag(self.taken())];
        match self {
            Self::Decided { receipt, fingerprint, .. } => {
                took.extend_from_slice(*fingerprint);
                took.extend_from_slice(receipt.as_bytes());
            }
            Self::Resolved(units) => for unit in *units { took.extend_from_slice(&unit.0); },
            Self::Restored(cap) => took.extend_from_slice(&cap.to_be_bytes()),
            Self::Control => {}
        }
        took
    }
}

/// The time of a position behind the byte that says whether it has one.
fn time_bytes(time: Option<Timestamp>) -> [u8; 9] {
    let mut bytes = [0; 9];
    bytes[0] = ancestry_step::time_tag(time.is_some());
    if let Some(time) = time { bytes[1..].copy_from_slice(&time.0.to_be_bytes()); }
    bytes
}

impl Ancestry {
    pub(super) fn after(self, key: &[u8; 32], database: &[u8; 16], position: u64, time: Option<Timestamp>, step: &Step<'_>) -> Self {
        let next = rtdb_crypto::symmetric::hkdf_sha256::<32>(&[], key, &[
            DOMAIN, &self.0, database, &position.to_be_bytes(), &time_bytes(time), &step.bytes(),
        ]).expect("a digest has a length that the derivation admits");
        Self(*next)
    }
}
