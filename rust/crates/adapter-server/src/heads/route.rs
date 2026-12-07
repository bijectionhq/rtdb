//! The adapter's batched head read (`rtdb.cell.v1.heads`) on a node, for databases of any pool of its cell.
//!
//! Each authorized database is answered from one head register observation. Parked evidence
//! matches the cut of that observation.

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::{StreamExt, stream};
use logkeeper_contract::Refusal;
use crate::protocol::proto::{self, Empty, head_evidence::Head as Kind, refusal::{GoneCause, Reason}};
use crate::protocol::{HeadsBackend, Outcome as Reply, gone, seal_evidence::seal_evidence};
use rtdb_auth::{CurrentWorkloadScope, DatabaseAccess, GrantKind, Principal, ServingGrantRoute, SessionIdentity, VerifiedWorkloadGrant, WorkloadScopeLookup};
use rtdb_cell::head_access::{Binding, ForkFilterReader, HeadAccess, SealedChangesReader, ServingEpoch, keeper_refusal};
use rtdb_cell::head_evidence::{BindingRefusal, NameGone};
use rtdb_value::error::{Anomaly, Result};

use crate::lifecycle::refusal;

use super::basis_bytes;

mod pool_watch;
mod footprint;
mod row_deadlines;
mod seal_history;
mod sealed_changes;

/// How many databases of one read are answered at once.
const IN_FLIGHT: usize = 32;

/// The node's route for the heads read.
pub struct NodeHeads {
    access: HeadAccess,
    pool_watch: OnceLock<pool_watch::PoolWatch>,
    seal_history: OnceLock<rtdb_cell::seal_history::SealHistory>,
    fork_filter_reader: OnceLock<ForkFilterReader>,
    sealed_changes_reader: OnceLock<SealedChangesReader>,
    footprint_inventory: OnceLock<rtdb_cell::head_access::FootprintInventory>,
    remote_footprint_roots: OnceLock<rtdb_cell::grant_roots::RemoteFootprintRoots>,
}

impl NodeHeads {
    pub fn new(access: HeadAccess) -> Arc<Self> {
        Arc::new(Self {
            access,
            pool_watch: OnceLock::new(),
            seal_history: OnceLock::new(),
            fork_filter_reader: OnceLock::new(),
            sealed_changes_reader: OnceLock::new(),
            footprint_inventory: OnceLock::new(),
            remote_footprint_roots: OnceLock::new(),
        })
    }

    pub fn attach_fork_filter_reader(&self, reader: ForkFilterReader) {
        let _ = self.fork_filter_reader.set(reader);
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
        let Binding { database: db, pool, .. } = self.resolve(principal, &query.database_id, None).await.map_err(|error| refusal(&error))??;
        let confirmed = self.access.read(&pool, db, writer_epoch, self.seal_history.get())
            .await.map_err(|error| refusal(&error))?;
        super::confirmed(query.database_id.clone(), &pool, self.access.cell(), confirmed)
    }

    async fn resolve(&self, principal: &Principal, database_id: &[u8], expected_name: Option<&str>) -> Result<Reply<Binding>> {
        let db = uuid::Uuid::from_slice(database_id)
            .map_err(|_| Anomaly::incorrect("rtdb.multi/database-id", "A database id is 16 bytes"))?;
        Ok(self.access.binding(db, principal.user_id(), |name| match expected_name {
            Some(expected) => expected == name,
            None => principal.authorize_database(name, DatabaseAccess::Read).is_ok(),
        }).await?.map_err(|failure| match failure {
            BindingRefusal::Gone(gone) => super::name_gone(gone),
            BindingRefusal::Unauthorized => Reason::Unauthorized(Empty {}),
        }))
    }
}

fn refused(reason: Reason) -> Kind {
    Kind::Refusal(proto::Refusal::new(reason, crate::protocol::RefusalEffect::NotApplied))
}

/// [`NodeHeads`] for one authenticated principal.
struct BoundHeads {
    heads: Arc<NodeHeads>,
    principal: Arc<Principal>,
    writer_epoch: Option<u64>,
}

impl BoundHeads {
    async fn fork_filter_pool(&self, child: &[u8], id: uuid::Uuid) -> Reply<String> {
        match self.principal.workload_grant() {
            Some(grant) if matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct) && self.writer_epoch.is_none() => {
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                watch.confirm_interval(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
                Ok(watch.serving_pool().to_owned())
            }
            Some(grant) if matches!(grant.kind(), GrantKind::Serving | GrantKind::Direct) => {
                let Binding { pool, .. } = self.heads.resolve(&self.principal, child, Some(grant.database()))
                    .await.map_err(|error| refusal(&error))??;
                if !grant.admits_scope_confirmation(child, &pool) {
                    return Err(Reason::Forbidden(Empty {}));
                }
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                let epoch = self.writer_epoch.ok_or(Reason::Forbidden(Empty {}))?;
                VerifiedWorkloadGrant::admit_serving(
                    &self.principal, Some(self.heads.as_ref()), grant.database(), epoch, ServingGrantRoute::AdapterRead, watch.wall.as_ref(),
                ).await.map_err(|error| refusal(&error))?;
                Ok(pool)
            }
            Some(_) => Err(Reason::Forbidden(Empty {})),
            None => self.heads.resolve(&self.principal, child, None).await.map_err(|error| refusal(&error))?
                .map(|binding| binding.pool),
        }
    }
}

#[async_trait::async_trait]
impl HeadsBackend for BoundHeads {
    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Reply<Vec<proto::HeadEvidence>> {
        Ok(self.heads.answer(&self.principal, queries, self.writer_epoch).await)
    }

    async fn retained_footprint(&self, queries: Vec<proto::HeadQuery>) -> Reply<Vec<proto::RetainedFootprintEntry>> {
        Ok(self.footprints(queries).await)
    }

    async fn logical_census(&self, queries: Vec<proto::LogicalCensusQuery>) -> Reply<Vec<proto::LogicalCensusEntry>> {
        Ok(self.censuses(queries).await)
    }

    async fn seals_after(&self, request: proto::SealsAfterRequest) -> Reply<proto::SealsAfterPage> {
        self.seal_history(request).await
    }

    async fn restore_chain(&self, request: proto::RestoreChainRequest) -> Reply<proto::RestoreChainPage> {
        self.restore_chain_page(request).await
    }

    async fn pending_row_dues(&self, request: proto::PendingRowDuesRequest) -> Reply<crate::protocol::PendingRowDuesResponse> {
        self.read_pending_row_dues(request).await
    }

    async fn sealed_changes(&self, request: proto::SealedChangesRequest) -> Reply<crate::protocol::ChangeResponse> {
        self.sealed_changes_read(request).await
    }

    async fn fork_filter_opening(&self, request: proto::ForkFilterOpeningRequest) -> Reply<proto::ForkFilterOpening> {
        let id = uuid::Uuid::from_slice(&request.child_database_id)
            .map_err(|_| Reason::InvalidRequest(Empty {}))?;
        let pool = self.fork_filter_pool(&request.child_database_id, id).await?;
        let reader = self.heads.fork_filter_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let opening = self.heads.access.open_fork_filter(reader, &pool, id, self.writer_epoch).await;
        if self.fork_filter_pool(&request.child_database_id, id).await? != pool {
            return Err(Reason::Unavailable(Empty {}));
        }
        let opening = opening.map_err(|error| refusal(&error))?;
        let opening = opening.ok_or(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: None }))?;
        Ok(proto::ForkFilterOpening {
            canonical_filter: opening.filter.split_bytes().map_err(|error| refusal(&error))?.into(),
            salt: Bytes::copy_from_slice(&opening.salt),
        })
    }

    async fn grant_roots(&self, request: proto::GrantRootsRequest) -> Reply<proto::GrantRootSet> {
        if self.writer_epoch.is_some() { return Err(Reason::Forbidden(Empty {})); }
        let grant = self.principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        if request.pool != watch.pool { return Err(Reason::Forbidden(Empty {})); }
        let held = grant.read_grant_roots(&watch.roots, self.heads.access.cell(), &request.pool, watch.wall.now())
            .map_err(|error| refusal(&error))?;
        let mut roots = Vec::with_capacity(held.roots().len() + usize::from(held.pool_signer().is_some()));
        if let Some(slot) = held.pool_signer() {
            roots.push(proto::GrantRoot {
                root_id: "pool-signer".into(),
                version: slot.version(),
                rule: serde_json::to_vec(&slot.rule()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
                maximum_scope: serde_json::to_vec(&slot.ceiling()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
            });
        }
        for (root_id, root) in held.roots() {
            roots.push(proto::GrantRoot {
                root_id: root_id.as_str().to_owned(),
                version: root.version(),
                rule: serde_json::to_vec(root.rule()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
                maximum_scope: serde_json::to_vec(root.ceiling()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
            });
        }
        Ok(proto::GrantRootSet { version: held.version(), roots })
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

    async fn pool_head_replay(&self, request: proto::PoolHeadReplayRequest) -> Reply<proto::PoolHeadReplayPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.replay_heads(&self.heads, &self.principal, request).await
    }

    async fn subscribe_feed(
        &self, selection: proto::PoolWatchRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Reply<crate::protocol::PoolFeedSubscription> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.subscribe_feed(Arc::clone(&self.heads), Arc::clone(&self.principal), selection, memory).await
    }

    async fn subscribe(&self, request: proto::SubscribeRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>) -> Result<crate::protocol::Subscription> {
        if self.writer_epoch.is_some() {
            return Err(Anomaly::incorrect("rtdb.adapter/subscription-epoch", "Subscriptions bind a feed grant"));
        }
        let watch = self.heads.pool_watch.get().ok_or_else(|| Anomaly::new(
            rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.adapter/subscription-feed", "The pool change feed is unavailable",
        ))?;
        watch.subscribe(Arc::clone(&self.heads), Arc::clone(&self.principal), request, memory).await
    }

    async fn serving_scope(&self, database_id: Bytes) -> Reply<proto::ServingScope> {
        let grant = self.principal.workload_grant();
        let (db, pool) = if grant.is_some_and(|grant| matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct)) {
            let db = uuid::Uuid::from_slice(&database_id).map_err(|_| Reason::Unauthorized(Empty {}))?;
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_interval(&self.heads, &self.principal, db).await.map_err(|error| refusal(&error))?;
            (db, watch.serving_pool().to_owned())
        } else {
            let name = grant.map(|grant| grant.database());
            let Binding { database: db, pool, feed_key } = self.heads.resolve(&self.principal, &database_id, name).await.map_err(|error| refusal(&error))??;
            if let Some(grant) = grant {
                if !grant.admits_scope_confirmation(&database_id, pool.as_str()) {
                    if let Some(source_pool) = grant.serving_pool()
                        && grant.admits_scope_confirmation(&database_id, source_pool)
                        && let Some((birth_key, _)) = self.heads.access.moved_from(source_pool, db).await.map_err(|error| refusal(&error))?
                    {
                        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                        let target = rtdb_trust::capability::AccessTarget::Database {
                            id: *db.as_bytes(),
                            birth_key: &birth_key,
                            labels: &rtdb_trust::capability::LabelCoverage::All,
                        };
                        if grant.admit_capability(self.heads.as_ref(), source_pool, target, rtdb_trust::rights::Right::Read, watch.wall.as_ref()).await.is_ok()
                        {
                            return Err(super::name_gone(NameGone::Moved(pool)));
                        }
                    }
                    return Err(Reason::Unauthorized(Empty {}));
                }
                let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
                let target = rtdb_trust::capability::AccessTarget::Database {
                    id: *db.as_bytes(),
                    birth_key: &feed_key,
                    labels: &rtdb_trust::capability::LabelCoverage::All,
                };
                grant.admit_capability(self.heads.as_ref(), pool.as_str(), target, rtdb_trust::rights::Right::Read, watch.wall.as_ref())
                    .await.map_err(|error| refusal(&error))?;
            }
            (db, pool)
        };
        let epoch = match self.heads.access.serving_epoch(&pool, db).await.map_err(|error| refusal(&error))? {
            ServingEpoch::Current(epoch) => epoch,
            ServingEpoch::Moved(pool) => return Err(super::name_gone(NameGone::Moved(pool))),
            ServingEpoch::Ended => return Err(gone(GoneCause::Ended)),
            ServingEpoch::Absent | ServingEpoch::Retired => return Err(gone(GoneCause::Unspecified)),
        };
        Ok(proto::ServingScope::placed(
            proto::ScopeRef { database_id, writer_epoch: epoch }, pool.as_str(), self.heads.access.cell(),
        ))
    }
}

#[async_trait::async_trait]
impl WorkloadScopeLookup for NodeHeads {
    async fn current_named(&self, principal: &Principal, database: &str) -> Result<CurrentWorkloadScope> {
        let db = self.access.bound_database(database).await?.ok_or_else(no_binding)?;
        self.current(principal, database, *db.as_bytes()).await
    }

    async fn current(&self, principal: &Principal, database: &str, database_id: [u8; 16]) -> Result<CurrentWorkloadScope> {
        let Binding { database: db, pool, feed_key } = self.resolve(principal, &database_id, Some(database)).await?
            .map_err(|_| no_binding())?;
        let writer_epoch = match self.access.serving_epoch(&pool, db).await? {
            ServingEpoch::Current(epoch) => epoch,
            ServingEpoch::Moved(dest) => return Err(
                Anomaly::gone("The database moved to another pool")
                    .with_context("cause", "moved".into())
                    .with_context("pool", dest.into()),
            ),
            ServingEpoch::Ended => return Err(Anomaly::ended()),
            ServingEpoch::Absent | ServingEpoch::Retired => return Err(keeper_refusal(Refusal::NotFound)),
        };
        let feed_key = rtdb_log::feed_key::at_birth(&feed_key, db);
        Ok(CurrentWorkloadScope { pool, database_id: *db.as_bytes(), writer_epoch, feed_key })
    }
    async fn capability_roots(&self, cell: &str, pool: &str, version: u64) -> Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        let watch = self.pool_watch.get().filter(|watch| cell == self.access.cell() && pool == watch.pool.as_str())
            .ok_or_else(rtdb_trust::trust_roots::unavailable)?;
        watch.roots.for_version(version).await
    }

}

fn no_binding() -> Anomaly {
    Anomaly::new(rtdb_value::error::AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
        "The workload grant has no current database binding")
}

impl std::fmt::Debug for NodeHeads {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NodeHeads").field("cell", &self.access.cell()).finish_non_exhaustive()
    }
}

/// `NodeHeads` behind an `Arc`, as the Flight listener holds its route.
#[derive(Debug)]
pub struct HeadsRoute(pub Arc<NodeHeads>);

impl crate::AdapterHeadsRoute for HeadsRoute {
    fn bind(&self, principal: Arc<Principal>, writer_epoch: Option<u64>) -> Box<dyn HeadsBackend> {
        Box::new(BoundHeads { heads: Arc::clone(&self.0), principal, writer_epoch })
    }
}

#[cfg(test)]
mod tests;

impl NodeHeads {
    pub fn roots_rotated(&self, version: u64) {
        if let Some(watch) = self.pool_watch.get() {
            watch.roots.roots_rotated(version);
        }
    }
}
