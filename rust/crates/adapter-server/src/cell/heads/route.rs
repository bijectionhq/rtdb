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
use rtdb_adapter_api::evidence::certificate::CutVerifier;
use rtdb_auth::{AccessTarget, LabelCoverage, Principal, Right, TrustRootLookup};
use rtdb_cell::head_access::{Binding, ForkFilterReader, HeadAccess, SealedChangesReader, ServingEpoch};
use rtdb_cell::{head_evidence::{BindingRefusal, NameGone}, records::Pool};
use crate::cell::decode::{DecodedArmedDeadlines, DecodedFeedPosition, DecodedFiredDeadlines, DecodedPoolHeadReplay, DecodedPoolWatch, DecodedRestoreChain, DecodedSealsAfter, HeadQuery};
use crate::data::decode::{CensusQuery, DecodedPendingRowDues, DecodedSealedChanges, DecodedSealedRead, FootprintQuery};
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
mod owner_counters;
mod seal_history;
mod sealed_changes;
mod owner_feed;
pub(crate) use owner_feed::{OwnerFeedOpen, OwnerFeedPort};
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
    owner_feed_home: Option<rtdb_cell::pool_reads::OwnerFeedHome>,
    footprint_inventory: OnceLock<rtdb_cell::head_access::FootprintInventory>,
    pool_envelope: OnceLock<rtdb_cell::pool_envelope::PoolEnvelopeSource>,
    /// The placed cut verifier the composition installs, or none: the heads and restore chain replies are checked with it.
    cut_verifier: Option<&'static dyn CutVerifier>,
}

impl NodeHeads {
    pub fn access(&self) -> &HeadAccess { &self.access }

    /// The placed cut verifier installed for this node, or none.
    pub(crate) fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> { self.cut_verifier }

    pub fn route_view_follower(&self) -> rtdb_cell::head_access::RouteViewFollower {
        self.access.route_view_follower()
    }

    pub fn new(
        access: HeadAccess, owner_feed_home: Option<rtdb_cell::pool_reads::OwnerFeedHome>, cut_verifier: Option<&'static dyn CutVerifier>,
    ) -> Arc<Self> {
        Arc::new(Self {
            access,
            pool_watch: OnceLock::new(),
            seal_history: OnceLock::new(),
            fork_filter_reader: OnceLock::new(),
            sealed_changes_reader: OnceLock::new(),
            owner_feed_home,
            footprint_inventory: OnceLock::new(),
            pool_envelope: OnceLock::new(),
            cut_verifier,
        })
    }

    pub fn attach_fork_filter_reader(&self, reader: ForkFilterReader) {
        let _ = self.fork_filter_reader.set(reader);
    }

    /// The root set this node admits chains under, answered to any caller: the cell's grant roots and this pool's
    /// signer, as public keys, signature rules and maximum scopes, with the versions a chain names. It carries no
    /// private key, seed or token, and only a fresh observation answers it, so a superseded set is never served.
    pub fn grant_roots(&self, pool: &Pool) -> Reply<proto::GrantRootSet> {
        let watch = self.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        if pool.as_str() != watch.pool.as_str() {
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

    async fn answer(&self, principal: &Principal, queries: Vec<HeadQuery>, writer_epoch: Option<u64>) -> Vec<proto::HeadEvidence> {
        stream::iter(queries)
            .map(|query| async move {
                let database_id = Bytes::copy_from_slice(&query.database.0);
                match self.answer_one(principal, query, database_id.clone(), writer_epoch).await {
                    Ok(evidence) => evidence,
                    Err(reason) => proto::HeadEvidence { database_id, head: Some(refused(reason)), ..Default::default() },
                }
            })
            .buffered(IN_FLIGHT)
            .collect()
            .await
    }

    async fn answer_one(&self, principal: &Principal, query: HeadQuery, database_id: Bytes, writer_epoch: Option<u64>) -> std::result::Result<proto::HeadEvidence, Reason> {
        let db = uuid::Uuid::from_bytes(query.database.0);
        let name = query.incarnation_name.as_ref().map(|name| name.as_str());
        let binding = if let Some(name) = name {
            principal.authorize_right(name, Right::Read).map_err(|error| refusal(&error))?;
            self.access.binding(db, principal.user_id(), |birth_name| birth_name.is_none_or(|birth| birth == name))
                .await.map_err(|error| refusal(&error))?.map_err(|reason| match reason {
                    BindingRefusal::Gone(gone) => super::name_gone(gone),
                    BindingRefusal::Unauthorized => Reason::Unauthorized(Default::default()),
                })?
        } else {
            self.resolve_database(principal, db, None).await.map_err(|error| refusal(&error))??
        };
        let Binding { database: db, pool, .. } = binding;
        let gone = || super::name_gone(rtdb_cell::head_evidence::NameGone::Dropped);
        let birth = match name {
            Some(name) => Some(self.access.name_birth_generation(name, &pool, db).await
                .map_err(|error| refusal(&error))?.ok_or_else(gone)?),
            None => None,
        };
        let confirmed = self.access.read(&pool, db, writer_epoch, self.seal_history.get())
            .await.map_err(|error| refusal(&error))?;
        let mut reply = super::confirmed(database_id, &pool, self.access.cell(), confirmed)?;
        if let Some((name, birth)) = name.zip(birth) {
            if self.access.name_birth_generation(name, &pool, db).await.map_err(|error| refusal(&error))? != Some(birth) {
                return Err(gone());
            }
            let marker = reply.last_restore.as_ref().and_then(|restore| restore.marker.as_ref()).map_or(0, |marker| marker.position);
            let generation = (u128::from(birth.get()) << 64) | u128::from(marker);
            reply.incarnation_generation = Some(Bytes::copy_from_slice(&generation.to_be_bytes()));
        }
        Ok(reply)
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
    /// The placed cut verifier installed for this node, or none.
    pub(crate) fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> { self.heads.cut_verifier() }

    pub(crate) async fn fence_ledger_name(&self, ledger: DatabaseId) -> Reply<String> {
        self.heads.access.binding(ledger.uuid(), self.principal.user_id(), |name| {
            name.is_some_and(|name| self.principal.authorize_right(name, Right::Write).is_ok())
        }).await.map_err(|error| refusal(&error))?
            .map_err(|error| match error {
                BindingRefusal::Gone(gone) => super::name_gone(gone),
                BindingRefusal::Unauthorized => Reason::Unauthorized(Default::default()),
            })?.name.ok_or(Reason::Forbidden(Empty {}))
    }

    pub(crate) async fn swap_fence_lineage(
        &self, proposal: &rtdb_cell::fences::FenceLineageProposal, database: &rtdb_database::serving::HostedDatabase,
    ) -> Result<rtdb_cell::fences::FenceLineageSwap> {
        let namespace = rtdb_typed::fence::FenceNamespace(crate::data::adapter::submit_principal(&self.principal));
        self.heads.access.swap_fence_lineage(namespace, proposal, database).await
    }

    pub(crate) async fn fence_enrollments(
        &self, after: Option<rtdb_cell::fences::FenceEnrollment>, limit: usize,
    ) -> Result<Vec<rtdb_cell::fences::FenceEnrollmentStatus>> {
        let namespace = rtdb_typed::fence::FenceNamespace(crate::data::adapter::submit_principal(&self.principal));
        self.heads.access.fence_enrollments(namespace, after, limit).await
    }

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
    pub(crate) async fn heads(&self, queries: Vec<HeadQuery>) -> Reply<Vec<proto::HeadEvidence>> {
        Ok(self.heads.answer(&self.principal, queries, self.writer_epoch).await)
    }

    pub(crate) async fn retained_footprint(&self, queries: Vec<FootprintQuery>) -> Reply<Vec<proto::RetainedFootprintEntry>> {
        Ok(self.footprints(queries).await)
    }

    pub async fn restorable_floors(&self, database: DatabaseId) -> Reply<proto::RestorableFloors> {
        self.incarnation_floors(database).await
    }

    pub async fn retained_floor(&self, database: DatabaseId) -> Reply<proto::RetainedFloor> {
        self.retained_history_floor(database).await
    }

    pub(crate) async fn logical_census(&self, queries: Vec<CensusQuery>) -> Reply<Vec<proto::LogicalCensusEntry>> {
        Ok(self.censuses(queries).await)
    }

    pub(crate) async fn seals_after(&self, request: DecodedSealsAfter) -> Reply<proto::SealsAfterPage> {
        self.seal_history(request).await
    }

    pub(crate) async fn restore_chain(&self, request: DecodedRestoreChain) -> Reply<proto::RestoreChainPage> {
        self.restore_chain_page(request).await
    }

    pub(crate) async fn pending_row_dues(&self, request: DecodedPendingRowDues) -> Reply<crate::protocol::PendingRowDuesResponse> {
        self.read_pending_row_dues(request).await
    }

    pub(crate) async fn armed_deadlines(&self, request: DecodedArmedDeadlines) -> Reply<proto::ArmedDeadlinesPage> {
        self.read_armed_deadlines(request).await
    }

    pub(crate) async fn fired_deadlines(&self, request: DecodedFiredDeadlines) -> Reply<proto::FiredDeadlinesPage> {
        self.read_fired_deadlines(request).await
    }

    pub(crate) async fn sealed_changes(
        &self, request: DecodedSealedChanges,
    ) -> Reply<(crate::protocol::SealedChangeResponse, crate::protocol::interests::InterestIndex)> {
        self.sealed_changes_read(request).await
    }

    pub(crate) async fn sealed_read(&self, request: DecodedSealedRead) -> Reply<proto::ReadPage> {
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

    pub(crate) async fn feed_position(&self, request: DecodedFeedPosition) -> Reply<proto::PoolWatchPosition> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.position(&self.heads, &self.principal, request).await
    }

    pub(crate) async fn pool_watch(&self, request: DecodedPoolWatch) -> Reply<proto::PoolWatchPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.poll(&self.heads, &self.principal, request).await
    }

    pub(crate) async fn pool_head_replay(&self, request: DecodedPoolHeadReplay) -> Reply<proto::PoolHeadReplayPage> {
        if self.writer_epoch.is_some() {
            return Err(Reason::Forbidden(Empty {}));
        }
        let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        watch.replay_heads(&self.heads, &self.principal, request).await
    }

    pub(crate) async fn subscribe_feed(
        &self, selection: DecodedPoolWatch, memory: Arc<rtdb_budget::memory::MemoryBudget>,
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
    pub async fn database_route(&self, database: DatabaseId) -> Reply<proto::DatabaseRoute> {
        let db = uuid::Uuid::from_bytes(database.0);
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

    pub(crate) async fn tenancy_database_name(&self, database: DatabaseId) -> Reply<String> {
        let id = uuid::Uuid::from_bytes(database.0);
        let binding = if let Some(capability) = self.principal.capability() {
            let watch = self.heads.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
            watch.confirm_database(&self.heads, &self.principal, id, capability.label_coverage())
                .await.map_err(|error| refusal(&error))?;
            self.heads.access.binding(id, self.principal.user_id(), |_| true)
                .await.map_err(|error| refusal(&error))?.map_err(|_| Reason::Unauthorized(Default::default()))?
        } else {
            self.heads.resolve_database(&self.principal, id, None).await.map_err(|error| refusal(&error))??
        };
        binding.name.ok_or(Reason::Unauthorized(Default::default()))
    }

    pub async fn serving_scope(&self, database: DatabaseId) -> Reply<proto::ServingScope> {
        let db = uuid::Uuid::from_bytes(database.0);
        let (db, pool) = if let Some(capability) = self.principal.capability() {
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
            let Binding { database: db, pool, .. } = self.heads.resolve_database(&self.principal, db, None).await.map_err(|error| refusal(&error))??;
            (db, pool)
        };
        let epoch = match self.heads.access.serving_epoch(&pool, db).await.map_err(|error| refusal(&error))? {
            ServingEpoch::Current(epoch) => epoch,
            ServingEpoch::Moved { pool, route_generation } => return Err(super::name_gone(NameGone::Moved { pool, route_generation })),
            ServingEpoch::Ended => return Err(gone(GoneCause::Ended)),
            ServingEpoch::Absent | ServingEpoch::Retired => return Err(gone(GoneCause::Unspecified)),
        };
        Ok(proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::copy_from_slice(&database.0), writer_epoch: epoch }, pool.as_str(), self.heads.access.cell(),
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
