//! The adapter's batched head read (`rtdb.cell.v1.Cell/Heads`) on a node, for databases of any pool of its cell.
//!
//! Each authorized database is answered from one head register observation. Parked evidence
//! matches the cut of that observation.

use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::{StreamExt, stream};
use logkeeper_contract::Refusal;
use crate::protocol::proto::{self, Empty, head_evidence::Head as Kind, refusal::{GoneCause, Reason}};
use crate::protocol::{Outcome as Reply, gone, seal_evidence::seal_evidence};
use rtdb_auth::{AccessTarget, LabelCoverage, Principal, Right, TrustRootLookup};
use rtdb_cell::head_access::{Binding, ForkFilterReader, HeadAccess, SealedChangesReader, ServingEpoch};
use rtdb_cell::head_evidence::{BindingRefusal, NameGone};
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};

use crate::cell::lifecycle::refusal;

use super::basis_bytes;

mod pool_envelope;
mod pool_watch;
mod footprint;
pub use footprint::FloorsSealer;
mod route_feed;
mod row_deadlines;
mod seal_history;
mod sealed_changes;
mod sealed_read;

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
    pool_envelope: OnceLock<rtdb_cell::pool_envelope::PoolEnvelopeSource>,
}

impl NodeHeads {
    pub fn route_view_follower(&self) -> rtdb_cell::head_access::RouteViewFollower {
        self.access.route_view_follower()
    }

    pub fn new(access: HeadAccess) -> Arc<Self> {
        Arc::new(Self {
            access,
            pool_watch: OnceLock::new(),
            seal_history: OnceLock::new(),
            fork_filter_reader: OnceLock::new(),
            sealed_changes_reader: OnceLock::new(),
            footprint_inventory: OnceLock::new(),
            pool_envelope: OnceLock::new(),
        })
    }

    pub fn attach_fork_filter_reader(&self, reader: ForkFilterReader) {
        let _ = self.fork_filter_reader.set(reader);
    }

    /// The root set this node admits chains under, answered to any caller: the cell's grant roots and this pool's
    /// signer, as public keys, signature rules and maximum scopes, with the versions a chain names. It carries no
    /// private key, seed or token, and only a fresh observation answers it, so a superseded set is never served.
    pub fn grant_roots(&self, request: &proto::GrantRootsRequest) -> Reply<proto::GrantRootSet> {
        let watch = self.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        if request.pool != watch.pool {
            return Err(Reason::Forbidden(Empty {}));
        }
        let held = watch.roots.observed().map_err(|error| refusal(&error))?;
        let mut roots = Vec::with_capacity(held.roots().roots().len() + usize::from(held.pool_signer().is_some()));
        if let Some(slot) = held.pool_signer() {
            roots.push(proto::GrantRoot {
                root_id: crate::admin::grant_roots::POOL_SIGNER_ROOT.into(),
                version: slot.version(),
                rule: serde_json::to_vec(&slot.rule()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
                maximum_scope: serde_json::to_vec(&slot.ceiling()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
            });
        }
        for (root_id, root) in held.roots().roots() {
            roots.push(proto::GrantRoot {
                root_id: root_id.as_str().to_owned(),
                version: root.version(),
                rule: serde_json::to_vec(root.rule()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
                maximum_scope: serde_json::to_vec(root.ceiling()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
            });
        }
        Ok(proto::GrantRootSet { version: held.roots().version(), roots })
    }

    async fn answer(&self, principal: &Principal, queries: Vec<DatabaseId>, writer_epoch: Option<u64>) -> Vec<proto::HeadEvidence> {
        stream::iter(queries)
            .map(|id| async move {
                let database_id = Bytes::copy_from_slice(&id.0);
                match self.answer_one(principal, id, database_id.clone(), writer_epoch).await {
                    Ok(evidence) => evidence,
                    Err(reason) => proto::HeadEvidence { database_id, head: Some(refused(reason)), ..Default::default() },
                }
            })
            .buffered(IN_FLIGHT)
            .collect()
            .await
    }

    async fn answer_one(&self, principal: &Principal, id: DatabaseId, database_id: Bytes, writer_epoch: Option<u64>) -> std::result::Result<proto::HeadEvidence, Reason> {
        let Binding { database: db, pool, .. } = self.resolve_database(principal, uuid::Uuid::from_bytes(id.0), None).await.map_err(|error| refusal(&error))??;
        let confirmed = self.access.read(&pool, db, writer_epoch, self.seal_history.get())
            .await.map_err(|error| refusal(&error))?;
        super::confirmed(database_id, &pool, self.access.cell(), confirmed)
    }

    async fn resolve(&self, principal: &Principal, database_id: &[u8], expected_name: Option<&str>) -> Result<Reply<Binding>> {
        let db = uuid::Uuid::from_slice(database_id)
            .map_err(|_| Anomaly::from_code(crate::errors::DATABASE_ID, "A database id is 16 bytes"))?;
        self.resolve_database(principal, db, expected_name).await
    }

    async fn resolve_database(&self, principal: &Principal, db: uuid::Uuid, expected_name: Option<&str>) -> Result<Reply<Binding>> {
        Ok(self.access.binding(db, principal.user_id(), |name| match expected_name {
            Some(expected) => name == Some(expected),
            None => name.is_some_and(|name| principal.authorize_right(name, Right::Read).is_ok()),
        }).await?.map_err(|failure| match failure {
            BindingRefusal::Gone(gone) => super::name_gone(gone),
            BindingRefusal::Unauthorized => Reason::Unauthorized(Default::default()),
        }))
    }
}

fn refused(reason: Reason) -> Kind {
    Kind::Refusal(proto::Refusal::new(reason, crate::protocol::RefusalEffect::NotApplied))
}

/// [`NodeHeads`] for one authenticated principal.
pub struct BoundHeads {
    heads: Arc<NodeHeads>,
    principal: Arc<Principal>,
    writer_epoch: Option<u64>,
}

impl BoundHeads {
    async fn fork_filter_pool(&self, id: uuid::Uuid) -> Reply<String> {
        if self.principal.is_capability() {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_fork_opening(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
            Ok(watch.serving_pool().to_owned())
        } else {
            self.heads.resolve_database(&self.principal, id, None).await.map_err(|error| refusal(&error))?
                .map(|binding| binding.pool)
        }
    }
}

/// The directory reads, each authorized for the bound principal and answered on its own.
impl BoundHeads {
    pub async fn heads(&self, queries: Vec<DatabaseId>) -> Reply<Vec<proto::HeadEvidence>> {
        Ok(self.heads.answer(&self.principal, queries, self.writer_epoch).await)
    }

    pub async fn retained_footprint(&self, queries: Vec<proto::HeadQuery>) -> Reply<Vec<proto::RetainedFootprintEntry>> {
        Ok(self.footprints(queries).await)
    }

    pub async fn restorable_floors(&self, database_id: &Bytes) -> Reply<proto::RestorableFloors> {
        self.incarnation_floors(database_id).await
    }

    pub async fn retained_floor(&self, database_id: &Bytes) -> Reply<proto::RetainedFloor> {
        self.retained_history_floor(database_id).await
    }

    pub async fn logical_census(&self, queries: Vec<proto::LogicalCensusQuery>) -> Reply<Vec<proto::LogicalCensusEntry>> {
        Ok(self.censuses(queries).await)
    }

    pub async fn seals_after(&self, request: proto::SealsAfterRequest) -> Reply<proto::SealsAfterPage> {
        self.seal_history(request).await
    }

    pub async fn restore_chain(&self, request: proto::RestoreChainRequest) -> Reply<proto::RestoreChainPage> {
        self.restore_chain_page(request).await
    }

    pub async fn pending_row_dues(&self, request: proto::PendingRowDuesRequest) -> Reply<crate::protocol::PendingRowDuesResponse> {
        self.read_pending_row_dues(request).await
    }

    pub async fn armed_deadlines(&self, request: proto::ArmedDeadlinesRequest) -> Reply<proto::ArmedDeadlinesPage> {
        self.read_armed_deadlines(request).await
    }

    pub async fn fired_deadlines(&self, request: proto::FiredDeadlinesRequest) -> Reply<proto::FiredDeadlinesPage> {
        self.read_fired_deadlines(request).await
    }

    pub async fn sealed_changes(&self, request: proto::SealedChangesRequest) -> Reply<crate::protocol::RowChangeResponse> {
        self.sealed_changes_read(request).await
    }

    pub async fn sealed_read(&self, request: proto::SealedReadRequest) -> Reply<proto::ReadPage> {
        self.sealed_snapshot_read(request).await
    }

    pub async fn fork_filter_opening(&self, database_id: DatabaseId) -> Reply<proto::ForkFilterOpening> {
        let id = uuid::Uuid::from_bytes(database_id.0);
        let pool = self.fork_filter_pool(id).await?;
        let reader = self.heads.fork_filter_reader.get().ok_or(Reason::Unavailable(Empty {}))?;
        let opening = self.heads.access.open_fork_filter(reader, &pool, id, self.writer_epoch).await;
        if self.fork_filter_pool(id).await? != pool {
            return Err(Reason::Unavailable(Empty {}));
        }
        let opening = opening.map_err(|error| refusal(&error))?;
        let opening = opening.ok_or(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: None }))?;
        Ok(proto::ForkFilterOpening {
            canonical_filter: opening.filter.split_bytes().map_err(|error| refusal(&error))?.into(),
            salt: Bytes::copy_from_slice(&opening.salt),
        })
    }

    pub async fn feed_position(&self, request: proto::FeedPositionRequest) -> Reply<proto::PoolWatchPosition> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.position(&self.heads, &self.principal, request).await
    }

    pub async fn pool_watch(&self, request: proto::PoolWatchRequest) -> Reply<proto::PoolWatchPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.poll(&self.heads, &self.principal, request).await
    }

    pub async fn pool_head_replay(&self, request: proto::PoolHeadReplayRequest) -> Reply<proto::PoolHeadReplayPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.replay_heads(&self.heads, &self.principal, request).await
    }

    pub async fn subscribe_feed(
        &self, selection: proto::PoolWatchRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Reply<crate::protocol::PoolFeedSubscription> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.subscribe_feed(Arc::clone(&self.heads), Arc::clone(&self.principal), selection, memory).await
    }

    pub async fn subscribe(&self, request: proto::SubscribeRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>) -> Result<crate::protocol::Subscription> {
        if self.writer_epoch.is_some() {
            return Err(Anomaly::from_code(crate::errors::SUBSCRIPTION_EPOCH, "Subscriptions bind a feed grant"));
        }
        let watch = self.heads.pool_watch.get().ok_or_else(|| Anomaly::from_code(crate::errors::SUBSCRIPTION_FEED, "The pool change feed is unavailable"))?;
        watch.subscribe(Arc::clone(&self.heads), Arc::clone(&self.principal), request, memory).await
    }

    /// Where a database lives (round 28 G3): its pool and RTDB's route generation, from the cell's route register,
    /// answered by any node of any pool. A capability of any pool of the cell admits it with Read on the database; a
    /// configured principal with Read on its name.
    pub async fn database_route(&self, database_id: Bytes) -> Reply<proto::DatabaseRoute> {
        let db = uuid::Uuid::from_slice(&database_id).map_err(|_| Reason::Unauthorized(Default::default()))?;
        let route = if let Some(capability) = self.principal.capability() {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            if capability.cell().as_str() != self.heads.access.cell() {
                return Err(Reason::Unauthorized(Default::default()));
            }
            // A capability's rights on the database decide below, not the tenant's principal list.
            let found = self.heads.access.route(db, |_| true, |_| true).await.map_err(|error| refusal(&error))?;
            let (birth_key, route) = match found {
                Ok(found) => found,
                // An unknown database answers as one the capability does not cover: no existence leaks.
                Err(_) => return Err(Reason::Unauthorized(Default::default())),
            };
            let target = AccessTarget::Database { id: *db.as_bytes(), birth_key: &birth_key, labels: &LabelCoverage::All };
            if !capability.rights_on(target, watch.wall.now()).map_err(|error| refusal(&error))?.contains(Right::Read) {
                return Err(Reason::Unauthorized(Default::default()));
            }
            route
        } else {
            let principal = &self.principal;
            let user = principal.user_id();
            match self.heads.access.route(db, |access| access.admits(user), |name| {
                name.is_some_and(|name| principal.authorize_right(name, Right::Read).is_ok())
            })
                .await.map_err(|error| refusal(&error))?
            {
                Ok((_, route)) => route,
                Err(BindingRefusal::Gone(gone)) => return Err(super::name_gone(gone)),
                Err(BindingRefusal::Unauthorized) => return Err(Reason::Unauthorized(Default::default())),
            }
        };
        Ok(proto::DatabaseRoute { pool: route.pool.to_string(), route_generation: route.generation.0 })
    }

    pub async fn serving_scope(&self, database_id: Bytes) -> Reply<proto::ServingScope> {
        let (db, pool) = if let Some(capability) = self.principal.capability() {
            let db = uuid::Uuid::from_slice(&database_id).map_err(|_| Reason::Unauthorized(Default::default()))?;
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            if capability.cell().as_str() != self.heads.access.cell() {
                return Err(Reason::Unauthorized(Default::default()));
            }
            capability.check(watch.wall.now()).map_err(|error| refusal(&error))?;
            if watch.confirm_interval(&self.heads, &self.principal, db).await.is_ok() {
                (db, watch.serving_pool().to_owned())
            } else if let Some((birth_key, route)) = self.heads.access.moved_from(capability.pool().as_str(), db).await.map_err(|error| refusal(&error))? {
                let target = AccessTarget::Database { id: *db.as_bytes(), birth_key: &birth_key, labels: &LabelCoverage::All };
                if capability.rights_on(target, watch.wall.now()).map_err(|error| refusal(&error))?.contains(Right::Read) {
                    return Err(super::name_gone(NameGone::Moved { pool: route.pool, route_generation: route.generation }));
                }
                return Err(Reason::Unauthorized(Default::default()));
            } else {
                return Err(Reason::Unauthorized(Default::default()));
            }
        } else {
            let Binding { database: db, pool, .. } = self.heads.resolve(&self.principal, &database_id, None).await.map_err(|error| refusal(&error))??;
            (db, pool)
        };
        let epoch = match self.heads.access.serving_epoch(&pool, db).await.map_err(|error| refusal(&error))? {
            ServingEpoch::Current(epoch) => epoch,
            ServingEpoch::Moved { pool, route_generation } => return Err(super::name_gone(NameGone::Moved { pool, route_generation })),
            ServingEpoch::Ended => return Err(gone(GoneCause::Ended)),
            ServingEpoch::Absent | ServingEpoch::Retired => return Err(gone(GoneCause::Unspecified)),
        };
        Ok(proto::ServingScope::placed(
            proto::ScopeRef { database_id, writer_epoch: epoch }, pool.as_str(), self.heads.access.cell(),
        ))
    }
}

/// A node admits every chain of its cell under its own pool's roots: the cell's grant roots are the same in every
/// pool, and a pool signer's chain admits only in the pool that signer serves.
#[async_trait::async_trait]
impl TrustRootLookup for NodeHeads {
    async fn roots_for(
        &self, cell: &str, versions: rtdb_trust::capability::RootVersions,
    ) -> Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        if cell != self.access.cell() {
            return Err(rtdb_trust::trust_roots::unavailable());
        }
        let watch = self.pool_watch.get().ok_or_else(rtdb_trust::trust_roots::unavailable)?;
        watch.roots.for_version(versions).await
    }
}

impl std::fmt::Debug for NodeHeads {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NodeHeads").field("cell", &self.access.cell()).finish_non_exhaustive()
    }
}

impl NodeHeads {
    /// The directory reads for one authenticated principal, bound to `writer_epoch` when the call names one: every
    /// database it answers is authorized as a read of that database.
    pub fn bind(self: &Arc<Self>, principal: Arc<Principal>, writer_epoch: Option<u64>) -> BoundHeads {
        BoundHeads { heads: Arc::clone(self), principal, writer_epoch }
    }
}

#[cfg(test)]
mod tests;

impl NodeHeads {
    /// The control process published the cell's grant root set `version`.
    pub fn roots_rotated(&self, version: u64) {
        if let Some(watch) = self.pool_watch.get() {
            watch.roots.roots_rotated(rtdb_trust::capability::RootVersions { cell: version, signer: 0 });
        }
    }
}
