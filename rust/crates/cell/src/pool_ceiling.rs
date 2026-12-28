//! What the pool ceiling of a capability covers.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_ceiling_step;

use pool_ceiling_step as step;
use rtdb_domain::names::PoolName;
use rtdb_store::register::Pool;
use rtdb_trust::acl::PoolCeiling;

/// Whether `ceiling` covers `pool`. A pool whose name no ceiling can list is covered by a cell-wide one alone.
pub(crate) fn covers_pool(ceiling: &PoolCeiling, pool: &Pool) -> bool {
    let listed = PoolName::try_from(pool.as_str().to_owned()).map(|pool| ceiling.admits(&pool)).ok();
    step::covers(listed, matches!(ceiling, PoolCeiling::CellWide))
}

/// Whether `pool` is the only one that `ceiling` covers.
pub(crate) fn covers_only(ceiling: &PoolCeiling, pool: &Pool) -> bool {
    let only = PoolName::try_from(pool.as_str().to_owned()).map(|pool| *ceiling == PoolCeiling::only(pool)).ok();
    step::covers_only(only)
}
