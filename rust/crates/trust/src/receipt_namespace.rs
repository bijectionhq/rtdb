//! The opaque namespace that addresses write receipts.
//!
//! A namespace says whose retry-key space a key belongs to, never what the owner may do. The caller names the owner by an
//! [`OwnerId`]. Trust and the ledger compare its bytes and learn nothing of the account, subject or key behind it, so the
//! caller alone decides which credentials are one owner. Disclosure of a receipt found there is checked separately, under
//! the current credential's authorization and reader scope.

mod f2;

pub use f2::{Account, ConfiguredSource, ExactBirth, candidate_for_capability, candidate_for_configured};

/// The owner of a retry-key space, as the caller that authenticated it names it. Two owners must never have one id, and
/// one owner keeps its id for as long as any receipt of it is retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct OwnerId([u8; 32]);

impl OwnerId {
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
