use std::sync::Arc;

use async_trait::async_trait;
use rtdb_plan::{CatalogRuntime, CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use {rtdb_value::error::Result, rtdb_log::selection::At};
use tokio_util::sync::CancellationToken;

use crate::{MembershipRead, role_memberships};

use rtdb_cell::LocalCatalog;
use super::{Database, database::DatabaseFactory};

/// What a query's catalog runtime reads from its node, shared by every query on the node.
pub(crate) struct RuntimeProviders {
    pub system_database: String,
    pub users: Arc<dyn CatalogUsers>,
    pub metrics: Arc<dyn CatalogMetrics>,
    pub catalog: Arc<LocalCatalog<Database>>,
    pub factory: Arc<DatabaseFactory>,
    /// The node's own cancellation.
    pub owner: CancellationToken,
}
pub(crate) struct NodeCatalogRuntime { node: Arc<RuntimeProviders>, cancellation: CancellationToken }
impl NodeCatalogRuntime {
    pub fn new(node: Arc<RuntimeProviders>, cancellation: CancellationToken) -> Self { Self { node, cancellation } }
}
impl CatalogUsers for NodeCatalogRuntime {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { self.node.users.users() }
    fn is_superuser(&self, user: &str) -> bool { self.node.users.is_superuser(user) }
}
#[async_trait]
impl CatalogMetrics for NodeCatalogRuntime {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { self.node.metrics.metrics() }
    async fn sample(&self) -> Result<CatalogRows<CatalogMetric>> { self.node.metrics.sample().await }
}
#[async_trait]
impl CatalogRuntime for NodeCatalogRuntime {
    async fn memberships(&self) -> Result<CatalogRows<(String, String)>> {
        let system_db = self.node.system_database.as_str();
        let database = self.node.catalog.database(system_db).ok();
        let head = match &database {
            Some(database) => Some(database.serving().query().head(At::Latest, self.node.factory.clock.now(), &self.cancellation).await?),
            None => None,
        };
        let read = database.as_ref().zip(head.as_ref()).map(|(database, head)| MembershipRead {
            head: &head.head, cut: head.cut, storage: &database.storage,
        });
        role_memberships(system_db, read, &self.node.factory.memory, || self.node.factory.clock.now(), &self.cancellation, &self.node.owner).await
    }
}
