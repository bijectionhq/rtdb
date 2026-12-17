//! Byte encoding of the namespace used to address write receipts.
//!
//! A namespace names who owns a retry-key space, never what that owner may do: it is a function of the principal's
//! stable actor alone, so a narrowed or widened grant, a changed label set, a reissued chain, a rotated leaf key or a
//! new credential for the same actor keeps every earlier key resolvable instead of deciding it again. A local account
//! is its name and the incarnation its configuration assigns, so a name given to another person is another owner while
//! a password change is not. Disclosure of a receipt found there is checked separately, under the current credential's
//! authorization and reader scope.

use rtdb_crypto::KeyDigest;
use rtdb_domain::names::CellName;
use sha2::{Digest, Sha256};

use crate::capability::RootRef;

mod f2;

pub use f2::{Account, ConfiguredSource, ExactBirth, candidate_for_capability, candidate_for_configured};

const DOMAIN_ACTOR: &[u8] = b"rtdb.auth/receipt-namespace/actor/v2\0";
const DOMAIN_CREDENTIAL: &[u8] = b"rtdb.auth/receipt-namespace/credential/v2\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ReceiptNamespace([u8; 32]);

impl ReceiptNamespace {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn into_bytes(self) -> [u8; 32] {
        self.0
    }
}

/// The owner of a retry-key space.
pub enum Owner<'a> {
    /// A local account of its cell's configuration: its name and the incarnation the configuration assigns it, none
    /// only for a name trusted without proof that the configuration does not list. A configured account named without
    /// proof is the same local account.
    LocalAccount { name: &'a str, incarnation: Option<&'a [u8; 16]> },
    /// An issuer-qualified OIDC subject.
    Oidc { issuer: &'a str, subject: &'a str },
    /// A capability's stable member key in its cell.
    CapabilityKey { cell: &'a CellName, key_digest: [u8; 32] },
    /// A capability that names no stable member (a pool-signed ticket): its issuing root and subject key.
    Credential { root: &'a RootRef, subject_key: KeyDigest },
}

/// The namespace `owner`'s keyed writes are decided under. Rights, label coverage, reader projection, grant
/// identity, expiry and the database never enter it.
pub fn of(owner: Owner<'_>) -> ReceiptNamespace {
    let mut hash = Sha256::new();
    match owner {
        // Tag 0 (a local name without its incarnation) is retired: no owner encodes it.
        Owner::LocalAccount { name, incarnation } => {
            hash.update(DOMAIN_ACTOR);
            hash.update([3u8]);
            text(&mut hash, name);
            match incarnation {
                Some(incarnation) => {
                    hash.update([1u8]);
                    hash.update(incarnation);
                }
                None => hash.update([0u8]),
            }
        }
        Owner::Oidc { issuer, subject } => {
            hash.update(DOMAIN_ACTOR);
            hash.update([1u8]);
            text(&mut hash, issuer);
            text(&mut hash, subject);
        }
        Owner::CapabilityKey { cell, key_digest } => {
            hash.update(DOMAIN_ACTOR);
            hash.update([2u8]);
            text(&mut hash, cell.as_str());
            hash.update(key_digest);
        }
        Owner::Credential { root, subject_key } => {
            hash.update(DOMAIN_CREDENTIAL);
            match root {
                RootRef::PoolSigner { pool } => {
                    hash.update([0u8]);
                    text(&mut hash, pool.as_str());
                }
                RootRef::Operator(id) => {
                    hash.update([1u8]);
                    text(&mut hash, id.as_str());
                }
            }
            hash.update(subject_key);
        }
    }
    ReceiptNamespace(hash.finalize().into())
}

fn text(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use rtdb_domain::names::{CellName, PoolName, RootId};

    use super::*;

    #[test]
    fn owners_of_distinct_actors_never_share_a_namespace() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        let west = CellName::try_from("west".to_owned()).unwrap();
        let billing = RootRef::Operator(RootId::try_from("billing".to_owned()).unwrap());
        let other = RootRef::Operator(RootId::try_from("other".to_owned()).unwrap());
        let signer = RootRef::PoolSigner { pool: PoolName::try_from("pool".to_owned()).unwrap() };
        let owners = [
            of(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }),
            of(Owner::LocalAccount { name: "alice", incarnation: Some(&[2; 16]) }),
            of(Owner::LocalAccount { name: "alice", incarnation: None }),
            of(Owner::LocalAccount { name: "bob", incarnation: Some(&[1; 16]) }),
            of(Owner::Oidc { issuer: "https://a.example/", subject: "alice" }),
            of(Owner::Oidc { issuer: "https://b.example/", subject: "alice" }),
            of(Owner::Oidc { issuer: "https://a.example/", subject: "bob" }),
            of(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }),
            of(Owner::CapabilityKey { cell: &west, key_digest: [7; 32] }),
            of(Owner::CapabilityKey { cell: &east, key_digest: [8; 32] }),
            of(Owner::Credential { root: &signer, subject_key: [7; 32] }),
            of(Owner::Credential { root: &billing, subject_key: [7; 32] }),
            of(Owner::Credential { root: &other, subject_key: [7; 32] }),
        ];
        let distinct: std::collections::BTreeSet<_> = owners.iter().map(ReceiptNamespace::as_bytes).collect();
        assert_eq!(distinct.len(), owners.len(), "an incarnation, issuer, realm, cell, key or root change is another owner");
    }

    #[test]
    fn one_actor_has_one_namespace() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        assert_eq!(of(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }), of(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }));
        assert_eq!(of(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }),
            of(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }));
    }
}
