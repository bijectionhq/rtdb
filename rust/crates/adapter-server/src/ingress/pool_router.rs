//! All that the cell ingress learns of the pools behind it.

use futures::future::BoxFuture;
use rtdb_cell_membership::routing::{Candidate, CellRouter};
use rtdb_domain::names::PoolName;
use rtdb_value::error::Result;
use rtdb_wire::grpc::pool::DatabaseTarget;

/// Where a call can go. Routes, members, their order and their changes stay behind this port, so no client of the
/// ingress has to follow them.
pub trait PoolRouter: Send + Sync {
    /// The pool that serves a database, or `None` if the cell has no such database. The answer may be older than the
    /// last move, but not older than the move that the caller was told of.
    fn home(&self, target: DatabaseTarget) -> BoxFuture<'_, Result<Option<PoolName>>>;

    /// At most `limit` members of `pool` that can serve a call now, best first for `hint`.
    fn candidates(&self, pool: &PoolName, hint: &str, limit: usize) -> Vec<Candidate>;
}

impl PoolRouter for CellRouter {
    fn home(&self, DatabaseTarget { database, told }: DatabaseTarget) -> BoxFuture<'_, Result<Option<PoolName>>> {
        Box::pin(async move {
            CellRouter::home(self, database, told).await?.map(|pool| PoolName::try_from(pool.as_str().to_owned())).transpose()
        })
    }

    fn candidates(&self, pool: &PoolName, hint: &str, limit: usize) -> Vec<Candidate> {
        self.ranked_members(pool.as_str(), hint).take(limit).collect()
    }
}
