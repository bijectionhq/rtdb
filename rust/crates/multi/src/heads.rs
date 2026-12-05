//! The adapter's batched head read (`rtdb.adapter.v1.heads`) on a node, for databases of any pool of its cell.
//!
//! Each authorized database is answered from one head register observation. Parked evidence
//! matches the cut of that observation.

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::{StreamExt, stream};
use logkeeper_contract::{Head, Refusal};
use rtdb_adapter_server::protocol::proto::{self, Empty, head_evidence::Head as Kind, refusal::{GoneCause, Reason}};
use rtdb_adapter_server::protocol::{HeadsBackend, Outcome as Reply, gone, seal_evidence::{fence_backed, seal_evidence}};
use rtdb_adapter_server::heads::basis_bytes;
use rtdb_session::auth::{CurrentWorkloadScope, DatabaseAccess, Principal, SessionIdentity, WorkloadScopeLookup};
use rtdb_cell::{Logs, head_evidence::{self, Binding, BindingRefusal}};
use rtdb_store::directory::{Cell, Db, Pool, Registers};
use rtdb_log::log_error;
use rtdb_types::{Anomaly, Result};

use rtdb_adapter_server::lifecycle::refusal;

mod pool_watch;
mod seal_history;
mod grant_roots;

/// How many databases of one read are answered at once.
const IN_FLIGHT: usize = 32;

/// The node's route for the heads read.
pub struct NodeHeads {
    registers: Registers,
    logs: Arc<dyn Logs>,
    cell: Cell,
    pool_watch: OnceLock<pool_watch::PoolWatch>,
    seal_history: OnceLock<rtdb_cell::seal_history::SealHistory>,
}

impl NodeHeads {
    pub fn new(registers: Registers, logs: Arc<dyn Logs>, cell: Cell) -> Arc<Self> {
        Arc::new(Self { registers, logs, cell, pool_watch: OnceLock::new(), seal_history: OnceLock::new() })
    }

    async fn answer(&self, principal: &Principal, queries: Vec<proto::HeadQuery>, writer_epoch: Option<u64>) -> Vec<proto::HeadEvidence> {
        stream::iter(queries)
            .map(|query| async move {
                match self.answer_one(principal, &query, writer_epoch).await {
                    Ok(evidence) => evidence,
                    Err(reason) => proto::HeadEvidence { database_id: query.database_id, head: Some(refused(reason)), ..Default::default() },
                }
            })
            .buffered(IN_FLIGHT)
            .collect()
            .await
    }

    async fn answer_one(&self, principal: &Principal, query: &proto::HeadQuery, writer_epoch: Option<u64>) -> std::result::Result<proto::HeadEvidence, Reason> {
        let Binding { db, pool, .. } = self.resolve(principal, &query.database_id, None).await.map_err(|error| refusal(&error))??;
        let confirmed = head_evidence::read(self.logs.as_ref(), &self.registers, &self.cell, &pool, db, writer_epoch)
            .await.map_err(|error| refusal(&error))?;
        rtdb_adapter_server::heads::confirmed(query.database_id.clone(), pool.as_str(), self.cell.as_str(), confirmed)
    }

    async fn resolve(&self, principal: &Principal, database_id: &[u8], expected_name: Option<&str>) -> Result<Reply<Binding>> {
        let db = Db(uuid::Uuid::from_slice(database_id)
            .map_err(|_| Anomaly::incorrect("rtdb.multi/database-id", "A database id is 16 bytes"))?);
        Ok(head_evidence::binding(&self.registers, &self.cell, db, principal.user_id(), |name| match expected_name {
            Some(expected) => expected == name,
            None => principal.authorize_database(name, DatabaseAccess::Read).is_ok(),
        }).await?.map_err(|failure| match failure {
            BindingRefusal::Gone(gone) => rtdb_adapter_server::heads::name_gone(gone),
            BindingRefusal::Unauthorized => Reason::Unauthorized(Empty {}),
        }))
    }
}

fn refused(reason: Reason) -> Kind {
    Kind::Refusal(proto::Refusal { reason: Some(reason), recorded_cut: None })
}

/// [`NodeHeads`] for one authenticated principal.
struct BoundHeads {
    heads: Arc<NodeHeads>,
    principal: Arc<Principal>,
    writer_epoch: Option<u64>,
}

#[async_trait::async_trait]
impl HeadsBackend for BoundHeads {
    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Reply<Vec<proto::HeadEvidence>> {
        Ok(self.heads.answer(&self.principal, queries, self.writer_epoch).await)
    }

    async fn seals_after(&self, request: proto::SealsAfterRequest) -> Reply<proto::SealsAfterPage> {
        self.seal_history(request).await
    }

    async fn feed_position(&self, request: proto::FeedPositionRequest) -> Reply<proto::PoolWatchPosition> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.position(&self.heads, &self.principal, request).await
    }

    async fn pool_watch(&self, request: proto::PoolWatchRequest) -> Reply<proto::PoolWatchPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.poll(&self.heads, &self.principal, request).await
    }

    async fn subscribe(&self, request: proto::SubscribeRequest) -> Result<rtdb_adapter_server::protocol::Subscription> {
        if self.writer_epoch.is_some() {
            return Err(Anomaly::incorrect("rtdb.adapter/subscription-epoch", "Subscriptions bind a feed grant"));
        }
        let watch = self.heads.pool_watch.get().ok_or_else(|| Anomaly::new(
            rtdb_types::AnomalyCategory::Unavailable, "rtdb.adapter/subscription-feed", "The pool change feed is unavailable",
        ))?;
        watch.subscribe(Arc::clone(&self.heads), Arc::clone(&self.principal), request).await
    }

    async fn serving_scope(&self, database_id: Bytes) -> Reply<proto::ServingScope> {
        let grant = self.principal.workload_grant();
        let (db, pool) = if grant.is_some_and(|grant| grant.is_feed_grant()) {
            let db = Db(uuid::Uuid::from_slice(&database_id).map_err(|_| Reason::Unauthorized(Empty {}))?);
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_interval(&self.heads, &self.principal, db).await.map_err(|error| refusal(&error))?;
            (db, watch.serving_pool().clone())
        } else {
            let name = grant.map(|grant| grant.database());
            let Binding { db, pool, feed_key } = self.heads.resolve(&self.principal, &database_id, name).await.map_err(|error| refusal(&error))??;
            if let Some(grant) = grant {
                if !grant.admits_scope_confirmation(&database_id, pool.as_str()) { return Err(Reason::Unauthorized(Empty {})); }
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                grant.admit_capability(self.heads.as_ref(), pool.as_str(),
                    rtdb_types::capability::Target::Database(*db.0.as_bytes(), &feed_key), &watch.clock)
                    .await.map_err(|error| refusal(&error))?;
            }
            (db, pool)
        };
        let log = self.heads.logs.of(&pool).map_err(|error| refusal(&error))?.database(db.0);
        let (head, epoch) = match log.head_with_epoch().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Err(gone(GoneCause::Unspecified)),
            Err(error) => return Err(refusal(&log_error(error))),
        };
        if matches!(head.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(gone(GoneCause::Ended));
        }
        if matches!(head.value, Head::End { .. }) { return Err(gone(GoneCause::Unspecified)); }
        Ok(proto::ServingScope::placed(
            proto::ScopeRef { database_id, writer_epoch: epoch }, pool.as_str(), self.heads.cell.as_str(),
        ))
    }
}

#[async_trait::async_trait]
impl WorkloadScopeLookup for NodeHeads {
    async fn current_named(&self, principal: &Principal, database: &str) -> Result<CurrentWorkloadScope> {
        let route = self.registers.routes().route(&self.cell, database).await?.ok_or_else(no_binding)?;
        let db = self.registers.names().name(&route.value.pool, database).await?
            .and_then(|held| held.value.serving()).ok_or_else(no_binding)?;
        self.current(principal, database, *db.0.as_bytes()).await
    }

    async fn current(&self, principal: &Principal, database: &str, database_id: [u8; 16]) -> Result<CurrentWorkloadScope> {
        let Binding { db, pool, feed_key } = self.resolve(principal, &database_id, Some(database)).await?
            .map_err(|_| no_binding())?;
        let log = self.logs.of(&pool)?.database(db.0);
        let (head, writer_epoch) = log.head_with_epoch().await.map_err(log_error)?;
        if matches!(head.value, Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. }) {
            return Err(Anomaly::ended());
        }
        if matches!(head.value, Head::End { .. }) { return Err(log_error(Refusal::NotFound)); }
        Ok(CurrentWorkloadScope { pool: pool.to_string(), database_id: *db.0.as_bytes(), writer_epoch, feed_key })
    }
    async fn capability_roots(&self, cell: &str, pool: &str, version: u64) -> Result<Arc<rtdb_session::auth::CapabilityRoots>> {
        let watch = self.pool_watch.get().filter(|watch| cell == self.cell.as_str() && pool == watch.pool.as_str())
            .ok_or_else(rtdb_session::auth::grant_follower::unavailable)?;
        watch.roots.for_version(version).await
    }

}

fn no_binding() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
        "The workload grant has no current database binding")
}

impl std::fmt::Debug for NodeHeads {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NodeHeads").field("cell", &self.cell).finish_non_exhaustive()
    }
}

/// `NodeHeads` behind an `Arc`, as the Flight listener holds its route.
#[derive(Debug)]
pub struct HeadsRoute(pub Arc<NodeHeads>);

impl rtdb_adapter_server::AdapterHeadsRoute for HeadsRoute {
    fn bind(&self, principal: Arc<Principal>, writer_epoch: Option<u64>) -> Box<dyn HeadsBackend> {
        Box::new(BoundHeads { heads: Arc::clone(&self.0), principal, writer_epoch })
    }
}

#[cfg(test)]
mod tests;
