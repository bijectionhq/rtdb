//! The key of a pool's signer, as the cell tells it.
//!
//! No authority certifies this key. It is worth as much as the connection that `Operator/GrantRoots` was asked over, so whoever
//! judges evidence that was kept keeps the key apart from it.

use rtdb_frame_evidence::certificate::Invalid;
use rtdb_trust::capability::{PoolSignerSlot, RootRule};
use rtdb_value::error::Result;

use crate::operator::v1 as operator;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_signer_w42_step;
use pool_signer_w42_step::Selection;

/// The root id under which Control names that pool's own signer, as `rtdb.operator.v1.Operator/GrantRoots` does.
pub const POOL_SIGNER_ROOT: &str = "pool-signer";

/// The signer that `roots` name for the pool that was asked. A pool without one seals nothing.
pub fn of_roots(roots: &operator::GrantRootSet) -> Result<PoolSignerSlot> {
    let mut named = roots.roots.iter().filter(|root| root.root_id == POOL_SIGNER_ROOT);
    let root = match pool_signer_w42_step::select(named.next(), named.next().is_some()) {
        Selection::Missing => return Err(Invalid::Downgrade.anomaly()),
        Selection::Duplicate => return Err(Invalid::Malformed.anomaly()),
        Selection::Unique(root) => root,
    };
    match serde_json::from_slice(&root.rule).map_err(|_| Invalid::Malformed.anomaly())? {
        RootRule::Single { key } => PoolSignerSlot::new(root.version, key),
        RootRule::Threshold(_) => Err(Invalid::Malformed.anomaly()),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_trust::capability::PoolSigner;

    use super::*;

    #[test]
    fn the_signer_of_a_pool_is_the_one_root_of_its_name() {
        let slot = PoolSigner::new(3, &[7; 32]).slot();
        let root = |id: &str, version| operator::GrantRoot {
            root_id: id.into(), version, rule: serde_json::to_vec(&slot.rule()).unwrap(), maximum_scope: Default::default(),
        };
        let told = |roots| of_roots(&operator::GrantRootSet { version: 9, roots });
        assert_eq!(told(vec![root("operator", 1), root(POOL_SIGNER_ROOT, 3)]).unwrap(), slot);
        assert!(told(vec![root("operator", 1)]).is_err());
        assert!(told(vec![root(POOL_SIGNER_ROOT, 3), root(POOL_SIGNER_ROOT, 4)]).is_err());
        assert!(told(vec![root(POOL_SIGNER_ROOT, 0)]).is_err(), "no activation has the version zero");
    }
}
