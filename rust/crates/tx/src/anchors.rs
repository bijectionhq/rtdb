//! The anchor table's own changes (SHARD-v2 §5.1 K4, R56): the kernel request a shard writer orders to freeze an erase's
//! units under its plan, to clear a stale freeze at the anchor's owner, and to compact a purged unit's anchor to its
//! tombstone. A registration is no request of its own: the write that lands the unit carries it ([`crate::transact::Effect::Anchor`]).
//!
//! A change lies at the owner of each unit's anchor cell ([`rtdb_fold_persisted::history::anchor_cell`]): one whose anchors
//! one shard owns is that shard's own write, one whose anchors several shards own is one `Xact` over them. It is decided over
//! the anchors read at the decision's predecessor ([`rtdb_fold_persisted::persisted::ReadKey::Anchor`]) and writes nothing a
//! client reads. Nothing here runs at N = 1, where no unit registers.

use sha2::{Digest, Sha256};

use rtdb_value::timestamp::Timestamp;

use crate::transact::TxKey;

/// One change of the anchor table, never a client's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnchorCommit {
    /// Freezes each of `units` under `plan` (K4): an erase's first step, before its scoped grant. A unit closed already is left
    /// as it is; one frozen under another plan refuses the freeze, retryably.
    Freeze { plan: [u8; 32], units: Vec<[u8; 32]> },
    /// Clears the freeze of `plan` on each of `units` that stands since before `before` (K4, X8): only the anchor's current
    /// owner orders it, once `slot_window_max` passed since the freeze, so an erase whose coordinator failed before its grant
    /// frees its units. A late grant of that erase then finds no freeze at `v − 1` and refuses (K5).
    Clear { plan: [u8; 32], units: Vec<[u8; 32]>, before: Timestamp },
    /// Compacts each of `units`' anchors to its tombstone once its purge receipt landed (§2).
    Compact { units: Vec<[u8; 32]> },
}

impl AnchorCommit {
    /// The units whose anchors it changes.
    pub fn units(&self) -> &[[u8; 32]] {
        match self {
            Self::Freeze { units, .. } | Self::Clear { units, .. } | Self::Compact { units } => units,
        }
    }

    /// Its receipt key, under [`anchor_namespace`]: the digest of what it changes, so a retry of the same change names it again.
    pub fn retry(&self) -> TxKey {
        let mut digest = Sha256::new();
        digest.update(b"rtdb/anchor-commit/v1\0");
        match self {
            Self::Freeze { plan, .. } => {
                digest.update(b"freeze\0");
                digest.update(plan);
            }
            Self::Clear { plan, before, .. } => {
                digest.update(b"clear\0");
                digest.update(plan);
                digest.update(before.0.to_be_bytes());
            }
            Self::Compact { .. } => digest.update(b"compact\0"),
        }
        for unit in self.units() {
            digest.update(unit);
        }
        TxKey { namespace: Some(anchor_namespace()), key: digest.finalize().to_vec() }
    }

    /// The bytes it is admitted with: each unit's anchor change.
    pub fn admission_bytes(&self) -> u64 { (self.units().len() as u64).saturating_mul(96) }
}

/// The receipt namespace of the anchor table's changes.
pub fn anchor_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/anchor-namespace/v1").into() }

/// The plan an erase by unit freezes its units under (SHARD-v2 §5.1 K4): the digest of its request's key, so the erase's
/// freeze, its decision's check that the freeze stands at `v − 1` (K5) and a retry of the same request all name one plan.
pub fn scoped_plan(request_key: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/scoped-erase/plan/v1\0");
    digest.update(request_key);
    digest.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_names_one_receipt_key_and_a_plan_is_its_request_s() {
        let freeze = AnchorCommit::Freeze { plan: scoped_plan(b"key"), units: vec![[1; 32]] };
        assert_eq!(freeze.retry(), freeze.clone().retry());
        assert_ne!(freeze.retry(), AnchorCommit::Freeze { plan: scoped_plan(b"other"), units: vec![[1; 32]] }.retry());
        assert_ne!(freeze.retry(), AnchorCommit::Clear { plan: scoped_plan(b"key"), units: vec![[1; 32]], before: Timestamp(5) }.retry());
        assert_eq!(freeze.retry().namespace, Some(anchor_namespace()));
        assert_eq!(scoped_plan(b"key"), scoped_plan(b"key"));
    }
}
