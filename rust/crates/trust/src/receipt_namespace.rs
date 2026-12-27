//! The opaque namespace that addresses write receipts.
//!
//! A namespace says whose retry-key space a key belongs to, never what the owner may do. The caller names the owner by an
//! [`OwnerId`]. Trust and the ledger compare its bytes and learn nothing of the account, subject or key behind it, so the
//! caller alone decides which credentials are one owner. Disclosure of a receipt found there is checked separately, under
//! the current credential's authorization and reader scope.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_namespace_w46_step;
use receipt_namespace_w46_step::{Domain, Owner, domain, fields};

/// The owner of a retry-key space, as the caller that authenticated it names it. Two owners must never have one id, and
/// one owner keeps its id for as long as any receipt of it is retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct OwnerId([u8; 32]);

impl OwnerId {
    fn identity(owner: Owner<&[u8]>) -> Self {
        use sha2::{Digest, Sha256};
        let tag: &[u8] = match domain(&owner) {
            Domain::Local => b"local",
            Domain::Db => b"db",
            Domain::Oidc => b"oidc",
            Domain::Named => b"named",
        };
        let (first, second) = fields(owner);
        let mut hash = Sha256::new_with_prefix(b"rtdb.db/receipt-owner/v1\0");
        for field in [tag, first].into_iter().chain(second) {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        Self(hash.finalize().into())
    }

    pub fn account(name: &str, incarnation: &[u8; 16]) -> Self {
        Self::identity(Owner::Account { name: name.as_bytes(), incarnation })
    }

    pub fn member(cell: &rtdb_domain::names::CellName, subject: &[u8; 32]) -> Self {
        Self::identity(Owner::Member { cell: cell.as_str().as_bytes(), subject })
    }

    pub(crate) fn oidc(issuer: &str, subject: &str) -> Self {
        Self::identity(Owner::Oidc { issuer: issuer.as_bytes(), subject: subject.as_bytes() })
    }

    pub(crate) fn named(name: &str) -> Self { Self::identity(Owner::Named { name: name.as_bytes() }) }

    /// `digest` is collision resistant over everything that tells two owners apart.
    pub const fn from_digest(digest: [u8; 32]) -> Self { Self(digest) }

    pub const fn into_bytes(self) -> [u8; 32] { self.0 }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct ReceiptNamespace([u8; 32]);

impl ReceiptNamespace {
    /// The namespace that `owner`'s keyed writes are decided under. It is the owner's id itself.
    pub const fn of(owner: OwnerId) -> Self { Self(owner.into_bytes()) }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn into_bytes(self) -> [u8; 32] {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::OwnerId;
    use rtdb_domain::names::CellName;
    use sha2::{Digest, Sha256};

    fn framed(fields: &[&[u8]]) -> OwnerId {
        let mut hash = Sha256::new_with_prefix(b"rtdb.db/receipt-owner/v1\0");
        for field in fields {
            hash.update((field.len() as u64).to_be_bytes());
            hash.update(field);
        }
        OwnerId::from_digest(hash.finalize().into())
    }

    #[test]
    fn owner_domains_preserve_field_order_and_empty_fields() {
        let cell = CellName::try_from("west".to_owned()).unwrap();
        assert_eq!(OwnerId::account("alice", &[7; 16]), framed(&[b"local", b"alice", &[7; 16]]));
        assert_eq!(OwnerId::member(&cell, &[8; 32]), framed(&[b"db", b"west", &[8; 32]]));
        assert_eq!(OwnerId::oidc("issuer", ""), framed(&[b"oidc", b"issuer", b""]));
        assert_eq!(OwnerId::named("issuer"), framed(&[b"named", b"issuer"]));
    }
}
