//! One value for the log a retained cut descends from.
//!
//! Each position takes its value from the one before it, its number, its time and what took it. The value is taken under the
//! token key, so a record or a checkpoint that outlives an erase gives nobody without that key a guess to test.
//! It costs one derivation for a position and reads no state. A setting or a reclaim that takes no position is not in it.

use super::*;
use rtdb_value::retry_identity::RetryIdentity;

const DOMAIN: &[u8] = b"rtdb.memory/ancestry/v1\0";

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct Ancestry(pub(super) Digest);

/// What took a position.
pub(super) enum Step<'a> {
    /// A decision, by its receipt key, its fingerprint and which arm applied, if one did.
    Decided { receipt: &'a RetryIdentity, fingerprint: &'a Digest, branch: Option<rtdb_typed::submit::Branch> },
    /// The erases another member issued, resolved here.
    Resolved(&'a BTreeSet<UnitDigest>),
    /// A restore to this cut.
    Restored(u64),
    /// A pin or another register edit.
    Control,
}

impl Ancestry {
    pub(super) fn after(self, key: &[u8; 32], database: &[u8; 16], position: u64, time: Option<Timestamp>, step: &Step<'_>) -> Self {
        let mut took = Vec::new();
        match step {
            Step::Decided { receipt, fingerprint, branch } => {
                took.push(match branch {
                    None => 0,
                    Some(rtdb_typed::submit::Branch::Primary) => 1,
                    Some(rtdb_typed::submit::Branch::Alternative) => 2,
                });
                took.extend_from_slice(*fingerprint);
                took.extend_from_slice(receipt.as_bytes());
            }
            Step::Resolved(units) => {
                took.push(3);
                for unit in *units { took.extend_from_slice(&unit.0); }
            }
            Step::Restored(cap) => {
                took.push(4);
                took.extend_from_slice(&cap.to_be_bytes());
            }
            Step::Control => took.push(5),
        }
        let time = time.map_or([0; 9], |time| {
            let mut bytes = [1; 9];
            bytes[1..].copy_from_slice(&time.0.to_be_bytes());
            bytes
        });
        let next = rtdb_crypto::symmetric::hkdf_sha256::<32>(&[], key, &[
            DOMAIN, &self.0, database, &position.to_be_bytes(), &time, &took,
        ]).expect("a digest has a length that the derivation admits");
        Self(*next)
    }
}
