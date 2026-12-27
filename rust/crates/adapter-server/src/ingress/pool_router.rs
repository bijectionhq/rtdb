//! All that the cell ingress learns of the pools behind it.

use rtdb_cell_membership::routing::{Candidate, CellRouter};
use rtdb_domain::names::PoolName;

/// Where a call to a pool can go. Members, their order and their changes stay behind this port, so no client of the
/// ingress has to follow them.
pub trait PoolRouter: Send + Sync {
    /// At most `limit` members of `pool` that can serve a call now, best first for `hint`.
    fn candidates(&self, pool: &PoolName, hint: &str, limit: usize) -> Vec<Candidate>;
}

impl PoolRouter for CellRouter {
    fn candidates(&self, pool: &PoolName, hint: &str, limit: usize) -> Vec<Candidate> {
        self.ranked_members(pool.as_str(), hint).take(limit).collect()
    }
}
