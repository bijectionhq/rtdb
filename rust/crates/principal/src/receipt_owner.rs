//! Which retry-key space a principal owns, as the one opaque id that Trust and the ledger see.
//!
//! An owner is a function of the principal's stable actor alone, so a narrowed or widened grant, a changed label set, a
//! reissued chain, a rotated leaf key or a new credential for the same actor keeps every earlier key resolvable instead
//! of deciding it again. A local account is its name and the incarnation its configuration assigns, so a name given to
//! another person is another owner while a password change is not.

use rtdb_crypto::KeyDigest;
use rtdb_domain::names::CellName;
use rtdb_trust::{capability::RootRef, receipt_namespace::{OwnerId, ReceiptNamespace}};

mod layout;

use layout::Parts;

const DOMAIN_ACTOR: &[u8] = b"rtdb.auth/receipt-namespace/actor/v2\0";
const DOMAIN_CREDENTIAL: &[u8] = b"rtdb.auth/receipt-namespace/credential/v2\0";
const _: () = assert!(rtdb_value::framing::apart(DOMAIN_ACTOR, DOMAIN_CREDENTIAL));

/// The namespace an operator client expects for an independently commissioned
/// account. This is a receipt address and confers no account authority.
pub fn configured_account(name: &str, incarnation: &[u8; 16]) -> ReceiptNamespace {
    ReceiptNamespace::of(owner_id(Owner::LocalAccount { name, incarnation: Some(incarnation) }))
}

/// The namespace a member client expects across leaf rotations. Supply the
/// stable member digest from commissioning, never a transient signing leaf.
pub fn capability_member(cell: &CellName, key_digest: [u8; 32]) -> ReceiptNamespace {
    ReceiptNamespace::of(owner_id(Owner::CapabilityKey { cell, key_digest }))
}

/// The owner of a retry-key space.
pub(crate) enum Owner<'a> {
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

/// The id `owner`'s keyed writes are decided under. Rights, label coverage, reader projection, grant identity, expiry
/// and the database never enter it.
pub(crate) fn owner_id(owner: Owner<'_>) -> OwnerId {
    let parts = match &owner {
        Owner::LocalAccount { name, incarnation } => Parts::Account { name: name.as_bytes(), incarnation: *incarnation },
        Owner::Oidc { issuer, subject } => Parts::Oidc { issuer: issuer.as_bytes(), subject: subject.as_bytes() },
        Owner::CapabilityKey { cell, key_digest } => Parts::Member { cell: cell.as_str().as_bytes(), key: key_digest },
        Owner::Credential { root: RootRef::PoolSigner { pool }, subject_key } =>
            Parts::Pool { pool: pool.as_str().as_bytes(), key: subject_key },
        Owner::Credential { root: RootRef::Operator(id), subject_key } =>
            Parts::Operator { root: id.as_str().as_bytes(), key: subject_key },
    };
    OwnerId::from_digest(layout::digest(DOMAIN_ACTOR, DOMAIN_CREDENTIAL, parts))
}

#[cfg(test)]
mod tests {
    use rtdb_domain::names::{CellName, PoolName, RootId};

    use super::*;

    #[test]
    fn distinct_actors_never_share_an_owner_id() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        let west = CellName::try_from("west".to_owned()).unwrap();
        let billing = RootRef::Operator(RootId::try_from("billing".to_owned()).unwrap());
        let other = RootRef::Operator(RootId::try_from("other".to_owned()).unwrap());
        let signer = RootRef::PoolSigner { pool: PoolName::try_from("pool".to_owned()).unwrap() };
        assert_eq!(configured_account("alice", &[1; 16]).into_bytes(),
            owner_id(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }).into_bytes());
        assert_eq!(capability_member(&east, [7; 32]).into_bytes(),
            owner_id(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }).into_bytes());
        let owners = [
            owner_id(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }),
            owner_id(Owner::LocalAccount { name: "alice", incarnation: Some(&[2; 16]) }),
            owner_id(Owner::LocalAccount { name: "alice", incarnation: None }),
            owner_id(Owner::LocalAccount { name: "bob", incarnation: Some(&[1; 16]) }),
            owner_id(Owner::Oidc { issuer: "https://a.example/", subject: "alice" }),
            owner_id(Owner::Oidc { issuer: "https://b.example/", subject: "alice" }),
            owner_id(Owner::Oidc { issuer: "https://a.example/", subject: "bob" }),
            owner_id(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }),
            owner_id(Owner::CapabilityKey { cell: &west, key_digest: [7; 32] }),
            owner_id(Owner::CapabilityKey { cell: &east, key_digest: [8; 32] }),
            owner_id(Owner::Credential { root: &signer, subject_key: [7; 32] }),
            owner_id(Owner::Credential { root: &billing, subject_key: [7; 32] }),
            owner_id(Owner::Credential { root: &other, subject_key: [7; 32] }),
        ];
        let count = owners.len();
        let distinct: std::collections::BTreeSet<_> = owners.into_iter().map(OwnerId::into_bytes).collect();
        assert_eq!(distinct.len(), count, "an incarnation, issuer, realm, cell, key or root change is another owner");
    }

    #[test]
    fn one_actor_has_one_owner_id() {
        let east = CellName::try_from("east".to_owned()).unwrap();
        assert_eq!(owner_id(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }), owner_id(Owner::CapabilityKey { cell: &east, key_digest: [7; 32] }));
        assert_eq!(owner_id(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }),
            owner_id(Owner::LocalAccount { name: "alice", incarnation: Some(&[1; 16]) }));
    }
}
