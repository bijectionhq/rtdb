//! Cell placement and lifecycle authority for a node's scoped log clients.
use std::sync::Arc;

use bijection_effects::Monotonic;
use bytes::Bytes;
use rtdb_cell_registers::{
    feed_standing::read_feed_change, pool_logs::{LifecycleLogs, PoolLogs, ScopedLog}, probe::NodeProbe,
    records::ControlRecords,
};
use rtdb_domain::placement::Scope;
use rtdb_fold_persisted::durable_roots::ParentRoots;
use rtdb_log::{Admin, CommitPage, RtdbLog, SourceId, StorageRefusal};
use rtdb_pool_feed::{CommitSource, DatabasePage, FeedChange, KeeperRoster, PoolFeed};
use rtdb_served::served::{Revocations, journal_id};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_register_schema::register::{Cell, Db, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

mod ended_nodes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod give_up;
mod leaving;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pools_step;
mod served_watch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settle_node;

pub use ended_nodes::EndedNodes;
pub use leaving::Leaving;
pub use served_watch::ServedLogWatch;

/// The process root supplies authenticated clients and discovery, including
/// partial rosters while it is refreshing its view of the pool.
#[async_trait::async_trait]
pub trait Directory: Send + Sync {
    async fn connect(&self, scope: &Scope) -> Result<Arc<dyn RtdbLog>>;
    async fn sources(&self, scope: &Scope) -> Result<KeeperRoster>;
}

pub struct PoolCustody {
    own: ScopedLog,
    directory: Arc<dyn Directory>,
    records: ControlRecords,
    clock: Arc<dyn Monotonic>,
    parent_roots: Arc<ParentRoots>,
}

impl PoolCustody {
    pub async fn connect(
        scope: Scope, directory: Arc<dyn Directory>, records: ControlRecords, clock: Arc<dyn Monotonic>,
        parent_roots: Arc<ParentRoots>,
    ) -> Result<Self> {
        let own = ScopedLog { log: directory.connect(&scope).await?, scope };
        Ok(Self { own, directory, records, clock, parent_roots })
    }

    pub fn admin(&self) -> Admin { self.own.log.admin() }
    pub fn pool_feed(self: &Arc<Self>) -> Arc<PoolFeed> { Arc::new(PoolFeed::new(self.clock.clone(), self.clone())) }

    pub fn lifecycle_logs(self: &Arc<Self>) -> LifecycleLogs<ParentRoots> {
        LifecycleLogs { pools: self.clone(), parent_roots: Some(self.parent_roots.clone()) }
    }

    fn pool(&self) -> Pool { Pool::new(self.own.scope.pool.name.as_str()) }
    fn cell(&self) -> Cell { Cell::new(self.own.scope.cell.as_str()) }

    fn journal(&self, node: &NodeId) -> Result<Revocations> {
        let node = Uuid::try_parse(node.as_str()).map_err(|_| {
            Anomaly::from_code(rtdb_cell_registers::errors::POOL, "Invalid node identity in the served log directory")
        })?;
        Ok(Revocations::new(journal_id(&self.own.scope.cell, node), self.own.log.clone()))
    }

    pub async fn open_served(&self, node: &NodeId) -> Result<NodeClaims> {
        let claims = Arc::new(self.journal(node)?);
        self.records.record_served_log(&self.pool(), node).await?;
        claims.open().await?;
        Ok(NodeClaims {
            probe: Arc::new(NodeProbe::new(self.own.log.clone(), claims.clone(), self.clock.clone())),
            watch: Arc::new(ServedLogWatch::new(node.as_str().to_owned(), claims.clone(), self.clock.clone())),
            claims,
        })
    }
}

pub struct NodeClaims {
    pub probe: Arc<NodeProbe>,
    pub watch: Arc<ServedLogWatch>,
    pub claims: Arc<Revocations>,
}

#[async_trait::async_trait]
impl PoolLogs for PoolCustody {
    async fn of(&self, pool: &Pool) -> Result<ScopedLog> {
        if pools_step::names_same(pool.as_str(), self.own.scope.pool.name.as_str()) { return Ok(self.own.clone()); }
        let other = self.records.log_pool(pool).await?;
        if !pools_step::names_same(other.domain.as_str(), self.own.scope.pool.domain.as_str()) {
            return Err(StorageRefusal::Unauthorized.anomaly());
        }
        let scope = Scope { cell: self.own.scope.cell.clone(), pool: other };
        Ok(ScopedLog { log: self.directory.connect(&scope).await?, scope })
    }
}

#[async_trait::async_trait]
impl CommitSource for PoolCustody {
    async fn keepers(&self) -> Result<KeeperRoster> { self.directory.sources(&self.own.scope).await }

    async fn read_commits(&self, source: SourceId, since: u64, max: u32) -> std::result::Result<CommitPage, StorageRefusal> {
        self.own.log.commits(source).read_commits(since, max).await
    }

    async fn feed_key(&self, db: Uuid) -> Result<Option<Bytes>> {
        let named = self.records.named(&self.cell(), Db(db)).await?;
        Ok(named.filter(|row| pools_step::names_feed(row.value.is_of_fence()))
            .map(|row| rtdb_domain::feed_key::at_birth(&row.value.feed_key, db).into()))
    }

    async fn databases(&self, after: Option<Uuid>, limit: usize) -> Result<DatabasePage> {
        let (databases, more) = self.records.pool_databases_after(&self.cell(), &self.pool(), after.map(Db), limit).await?;
        Ok(DatabasePage { databases: databases.into_iter().map(|db| db.0).collect(), more })
    }

    async fn observe(&self, db: Uuid, feed_key: Bytes, hint: Option<Lsn>) -> Result<Option<FeedChange>> {
        read_feed_change(&self.records, self.own.log.as_ref(), self.own.scope.db(db), feed_key, hint).await
    }
}

#[cfg(test)]
mod tests;
