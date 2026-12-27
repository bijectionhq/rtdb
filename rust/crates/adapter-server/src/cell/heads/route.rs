//! The adapter's batched head read (`rtdb.cell.v1.Cell/Heads`) on a node, for databases of any pool of its cell.
//!
//! Each authorized database is answered from one head register observation. Parked evidence
//! matches the cut of that observation.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use bytes::Bytes;
use futures::{StreamExt, stream};
use bijection_effects::WallTime;
use rtdb_log::physical::Refusal;
use crate::protocol::proto::{self, Empty, head_evidence::Head as Kind, refusal::{GoneCause, Reason}};
use crate::protocol::{Outcome as Reply, Verb, gone, seal_evidence::seal_evidence, status::RefusalVerbExt as _};
use rtdb_adapter_api::evidence::recovery_certificate::{Observation, seal_regional_head};
use rtdb_auth::{AccessTarget, LabelCoverage, Principal, Right, TrustRootLookup};
use rtdb_cell::head_access::{AdmittedDatabase, Binding, FootprintAudience, ForkFilterReader, ForkOpening, HeadAccess, SealedChangesReader, Served};
use rtdb_cell_records::records::Pool;
use rtdb_history::continuation::Continuation;
use crate::protocol::decode::cell::{DecodedArmedDeadlines, DecodedFeedPosition, DecodedFiredDeadlines, DecodedHeadsRequest, DecodedPoolWatch, DecodedRestoreChain, DecodedSealsAfter, DecodedWriterContinuation, HeadQuery};
use crate::protocol::decode::data::{CensusQuery, DecodedPendingRowDues, DecodedWakeupDebt, DecodedSealedChanges, DecodedSealedRead, FootprintQuery};
use rtdb_value::coord::DatabaseId;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_value::timestamp::Timestamp;

use crate::protocol::lifecycle::refusal;
use crate::protocol::release::UnaryAnswer;
use crate::protocol::renewed::Renewed;
use rtdb_auth::AnswerRelease;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use rtdb_domain::names::RootId;
use rtdb_trust::{authorization::DirectoryRead, trust_roots::AdmittedCapability};

use reach_step::{CellHeld, CellRead, cell_reach, in_pool, stands_without_epoch};
use route_step::{
    CapableBindingStep, SeenOutcome, ServedKind, SubscribeGate, WireLineagePolicy,
    birth_generation_unchanged, capability_name_matches, capable_binding_step, classify_confirmed,
    confirmed_or_end_checks_capability, fork_birth_is_imported, grant_roots_capacity,
    map_lineage_policy, opened_scope_audience_salt_present, renewed_wall_micros,
    served_outcome_kind, subscribe_feed_gate, trust_root_lookup_admitted,
};
use super::{address_step::{Confirmed, NameGrant, PoolTold, asks_elsewhere, configured_birth, names, pool_told}, proof_bytes};

mod pool_envelope;
mod pool_watch;
pub use pool_watch::PoolWatch;
use super::collaborators::CellHeadsCollaborators;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_feed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod told_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lasting_step;
mod unjudged;
mod database_end;
pub(crate) use database_end::SignedEnd;
mod footprint;
pub use footprint::FloorsSealer;
mod route_feed;
mod row_deadlines;
mod seal_history;
mod sealed_changes;
mod owner_feed;
pub use owner_feed::{OwnerFeedOpen, OwnerFeedPort};
mod sealed_read;

/// The root id under which a pool's node names that pool's own signer, as `rtdb.cell.v1.GrantRoots` does.
pub const POOL_SIGNER_ROOT: &str = "pool-signer";

/// How many databases of one read are answered at once.
const IN_FLIGHT: usize = 32;

/// The node's route for the heads read.
pub struct NodeHeads {
    access: HeadAccess,
    pool_watch: Option<pool_watch::PoolWatch>,
    /// What the domain's objects keep of each log. A role that opens its storage after its heads binds it then.
    seal_history: std::sync::OnceLock<rtdb_cell_records::seal_history::SealHistory>,
    fork_filter_reader: Option<ForkFilterReader>,
    sealed_changes_reader: Option<SealedChangesReader>,
    footprint_inventory: Option<rtdb_cell::head_access::FootprintInventory>,
    pool_envelope: Option<rtdb_cell_membership::pool_envelope::PoolEnvelopeSource>,
    incidents: Option<Arc<dyn rtdb_observe::IncidentSink>>,
    census_client_roots: BTreeSet<RootId>,
    unjudged: unjudged::UnjudgedDatabases,

    frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
}

impl NodeHeads {
    pub fn access(&self) -> &HeadAccess { &self.access }

    /// Gives heads that were built before their storage opened the history that it keeps. Reads that need it are refused until
    /// then, and a second binding changes nothing.
    pub fn bind_seal_history(&self, history: rtdb_cell_records::seal_history::SealHistory) { let _ = self.seal_history.set(history); }

    pub(crate) fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts { self.frame_facts }

    pub fn route_view_follower(&self) -> rtdb_cell::head_access::RouteViewFollower {
        self.access.route_view_follower()
    }

    pub fn new(
        access: HeadAccess,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
        collaborators: CellHeadsCollaborators,
    ) -> Arc<Self> {
        Arc::new(Self {
            access,
            pool_watch: collaborators.pool_watch,
            seal_history: collaborators.seal_history.map(std::sync::OnceLock::from).unwrap_or_default(),
            fork_filter_reader: collaborators.fork_filter_reader,
            sealed_changes_reader: collaborators.sealed_changes_reader,
            footprint_inventory: collaborators.footprint_inventory,
            pool_envelope: collaborators.pool_envelope,
            incidents: collaborators.incidents,
            census_client_roots: collaborators.census_client_roots,
            unjudged: unjudged::UnjudgedDatabases::default(),
            frame_facts,
        })
    }


    /// The root set this node admits chains under, answered to any caller: the cell's grant roots and this pool's
    /// signer, as public keys, signature rules and maximum scopes, with the versions a chain names. It carries no
    /// private key, seed or token, and only a fresh observation answers it, so a superseded set is never served.
    pub fn grant_roots(&self, pool: &Pool) -> Reply<proto::GrantRootSet> {
        let watch = self.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        if !in_pool(pool.as_str(), watch.pool.as_str()) {
            return Err(Reason::Forbidden(Empty {}));
        }
        let held = watch.roots.observed().map_err(|error| refusal(&error))?;
        let mut roots = Vec::with_capacity(grant_roots_capacity(held.roots().roots().len(), held.pool_signer().is_some()));
        if let Some(slot) = held.pool_signer() {
            let ceiling = held.pool_signer_ceiling().ok_or(Reason::Unavailable(Empty {}))?;
            roots.push(proto::GrantRoot {
                root_id: POOL_SIGNER_ROOT.into(),
                version: slot.version(),
                rule: serde_json::to_vec(&slot.rule()).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
                maximum_scope: serde_json::to_vec(&ceiling).map_err(|_| Reason::Unavailable(Empty {}))?.into(),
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

    async fn answer(&self, principal: &Principal, asked: DecodedHeadsRequest, writer_epoch: Option<u64>) -> UnaryAnswer<Vec<proto::HeadEvidence>> {
        let DecodedHeadsRequest { queries, challenge } = asked;
        let entries = stream::iter(queries)
            .map(|query| async move {
                let database_id = Bytes::copy_from_slice(&query.database.0);
                match self.answer_one(principal, query, database_id.clone(), writer_epoch, challenge).await {
                    Ok((evidence, release)) => UnaryAnswer::cleared(Cleared::unerasable(evidence, NoErasable::Directory), release),
                    Err(reason) => UnaryAnswer::refused(proto::HeadEvidence { database_id, head: Some(refused(within_ceiling(principal, reason))), ..Default::default() }),
                }
            })
            .buffered(IN_FLIGHT)
            .collect()
            .await;
        UnaryAnswer::batch(entries)
    }

    async fn answer_one(
        &self, principal: &Principal, query: HeadQuery, database_id: Bytes, writer_epoch: Option<u64>, challenge: Option<[u8; 32]>,
    ) -> Reply<(proto::HeadEvidence, AnswerRelease)> {
        let db = uuid::Uuid::from_bytes(query.database.0);
        let name = query.incarnation_name.as_ref().map(|name| name.as_str());
        if let Some(capability) = principal.capability() {
            let watch = self.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            let pool = watch.serving_pool();
            let binding = self.capable_binding(watch, principal, capability, db).await?;
            let published = binding.name.as_deref();
            // A grant names a database by its id, so the id stands for the published name. No other name does.
            let name = match name {
                None => None,
                Some(name) if capability_name_matches(Some(name) == published, name == db.to_string()) => Some(published.ok_or(Reason::Unavailable(Empty {}))?),
                Some(other) => return Err(self.unnamed(other, published, pool, db).await),
            };
            let named = match name {
                Some(name) => Some((name, self.name_birth(name, published, pool, db).await?)),
                None => None,
            };
            // The clock is read first, so the head is no older than the time says.
            let observation = challenge.map(|challenge| Observation { challenge, at: Timestamp(watch.wall.now().as_micros()) });
            let confirmed = self.access.read(pool, binding.database, writer_epoch, self.seal_history.get())
                .await.map_err(|error| refusal(&error))?;
            let mut reply = super::confirmed(database_id, pool, self.access.cell(), confirmed)?;
            if let Some((name, birth)) = named {
                reply.incarnation_generation = Some(self.incarnation(&reply, name, birth, published, pool, db).await?);
            }
            // Only a database restored from another region has a head that the pool seals. Every other birth answers unsealed.
            let imported = match reply.birth.as_ref().and_then(|birth| birth.birth.as_ref()) {
                Some(proto::birth_evidence::Birth::Forked(frame)) => {
                    let has_root = crate::protocol::seal_evidence::verify_fork_birth(frame)
                        .map_err(|_| Reason::Unavailable(Empty {}))?.imported_root().is_some();
                    fork_birth_is_imported(true, has_root)
                }
                _ => fork_birth_is_imported(false, false),
            };
            if imported {
                let signer = capability.pool_signer().ok_or(Reason::Unavailable(Empty {}))?;
                seal_regional_head(&mut reply, observation, &signer).map_err(|error| refusal(&error))?;
            }
            let release = watch.release_sealed_page(self, principal, db, Duration::ZERO).await.map_err(|error| refusal(&error))?;
            return Ok((reply, release));
        }
        let binding = if let Some(name) = name {
            principal.authorize_whole(name, Right::Read).map_err(|error| refusal(&error))?;
            self.access.binding(db, principal.tenant_member(), |birth_name| Ok(configured_birth(birth_name.map(|birth| birth == name))))
                .await.map_err(|error| refusal(&error))?.map_err(super::unbound)?
        } else {
            self.resolve_database(principal, db).await.map_err(|error| refusal(&error))??
        };
        let Binding { database: admitted, pool, name: published, .. } = binding;
        let birth = match name {
            Some(name) => Some(self.name_birth(name, published.as_deref(), &pool, db).await?),
            None => None,
        };
        let confirmed = self.access.read(&pool, admitted, writer_epoch, self.seal_history.get())
            .await.map_err(|error| refusal(&error))?;
        let mut reply = super::confirmed(database_id, &pool, self.access.cell(), confirmed)?;
        if let Some((name, birth)) = name.zip(birth) {
            reply.incarnation_generation = Some(self.incarnation(&reply, name, birth, published.as_deref(), &pool, db).await?);
        }
        let release = configured_whole_release(self.renewed(principal).await?, name.or(published.as_deref()))?;
        Ok((reply, release))
    }

    /// The binding of `db` in this pool, once its audience and `capability` admit a read of all its rows.
    async fn capable_binding(
        &self, watch: &PoolWatch, principal: &Principal, capability: &AdmittedCapability, db: uuid::Uuid,
    ) -> Reply<Binding> {
        self.confirmed_or_end(watch, principal, db, watch.confirm_interval(self, principal, db).await).await?;
        let found = self.access.binding(db, principal.tenant_member(), |_| Ok(true)).await.map_err(|error| refusal(&error))?;
        let in_serving = found.as_ref().is_ok_and(|b| in_pool(&b.pool, watch.serving_pool()));
        match (capable_binding_step(found.is_ok(), in_serving), found) {
            (CapableBindingStep::Admitted, Ok(binding)) => Ok(binding),
            (CapableBindingStep::WrongPool, _) | (CapableBindingStep::Admitted, Err(_)) => Err(Reason::Unavailable(Empty {})),
            (CapableBindingStep::Unbound, _) => Err(self.end_or_unknown(principal, capability, db, watch.wall.now()).await),
        }
    }

    /// The generation in which `name` was born for `db`, or what a reader of `db` is told of a name without one.
    async fn name_birth(&self, name: &str, published: Option<&str>, pool: &str, db: uuid::Uuid) -> Reply<std::num::NonZeroU64> {
        match self.access.name_birth_generation(name, pool, db).await.map_err(|error| refusal(&error))? {
            Some(birth) => Ok(birth),
            None => Err(self.unnamed(name, published, pool, db).await),
        }
    }

    /// The incarnation of `name` at the head in `reply`: the generation `birth`, read before the head and again here, then the
    /// newest restore.
    async fn incarnation(
        &self, reply: &proto::HeadEvidence, name: &str, birth: std::num::NonZeroU64, published: Option<&str>, pool: &str, db: uuid::Uuid,
    ) -> Reply<Bytes> {
        let rechecked = self.name_birth(name, published, pool, db).await?;
        if !birth_generation_unchanged(birth.get(), rechecked.get()) { return Err(self.unnamed(name, published, pool, db).await); }
        let marker = match reply.last_restore.as_ref().and_then(|restore| restore.marker.as_ref()) {
            Some(marker) => marker.told().map_err(|_| Reason::Internal(Empty {}))?.position,
            None => 0,
        };
        let generation = (u128::from(birth.get()) << 64) | u128::from(marker);
        Ok(Bytes::copy_from_slice(&generation.to_be_bytes()))
    }

    /// What the holder of a grant is told of a database that does not serve it here: how it ended, if the grant may read it,
    /// and otherwise the answer of an unknown database. The birth has to admit the caller, also after disposal, and then only
    /// a grant that names this id and the key it was born with is told. That key is no secret and admits nobody by itself.
    async fn end_or_unknown(
        &self, principal: &Principal, capability: &AdmittedCapability, db: uuid::Uuid, now: bijection_effects::WallTime,
    ) -> Reason {
        let named_key = match &capability.leaf().coverage {
            rtdb_trust::capability::Coverage::Database { id, birth_key, .. } if id == db.as_bytes() => match reads(capability, db, birth_key, now) {
                Ok(admitted) => admitted.then_some(birth_key.as_slice()),
                Err(error) => return refusal(&error),
            },
            _ => None,
        };
        match self.access.told_end(db, principal.tenant_member(), covers(capability, db, now), named_key).await {
            Ok(Some(end)) => super::name_gone(end),
            Ok(None) => Reason::Unauthorized(Default::default()),
            Err(error) => refusal(&error),
        }
    }

    /// `confirmed`, a check of the caller's capability on `db`. A refused capability hears how `db` ended where a route question
    /// would tell it, and otherwise the refusal. One that has ended hears only that, whether or not the id has a database.
    async fn confirmed_or_end<T>(
        &self, watch: &PoolWatch, principal: &Principal, db: uuid::Uuid, confirmed: Result<T>,
    ) -> Reply<T> {
        let elsewhere = asks_elsewhere(seen(&confirmed));
        let error = match confirmed {
            Ok(confirmed) => return Ok(confirmed),
            Err(error) => error,
        };
        let now = watch.wall.now();
        let cap = principal.capability();
        let same_cell = cap.is_some_and(|c| c.cell().as_str() == self.access.cell());
        match cap {
            Some(capability) if confirmed_or_end_checks_capability(true, elsewhere, same_cell) => match capability.check(now) {
                Ok(()) => Err(self.end_or_unknown(principal, capability, db, now).await),
                Err(ended) => Err(refusal(&ended)),
            },
            _ => Err(refusal(&error)),
        }
    }

    /// Whether `capability` reaches a read of this node's cell. `right` says that it holds the right of the read.
    fn reaches_cell(&self, read: CellRead, capability: Option<&AdmittedCapability>, right: bool) -> Reply<()> {
        let held = capability.map(|capability| CellHeld {
            cell: capability.cell().as_str() == self.access.cell(),
            cell_wide: matches!(capability.leaf().pool_ceiling, rtdb_trust::capability::PoolCeiling::CellWide),
            right,
            every_label: matches!(capability.label_coverage(), LabelCoverage::All),
        });
        if !cell_reach(read, held) { return Err(Reason::Unauthorized(Default::default())); }
        Ok(())
    }

    /// The refusal of a head asked for under a name that has no birth generation for the database.
    async fn unnamed(&self, name: &str, published: Option<&str>, pool: &str, db: uuid::Uuid) -> Reason {
        match self.access.unnamed(name, published, pool, db).await {
            Ok(told) => super::name_gone(told),
            Err(error) => refusal(&error),
        }
    }

    /// The rights that `principal` has now. A node without a pool feed has no clock for a chain, and admits none.
    async fn renewed<'a>(&self, principal: &'a Principal) -> Reply<Renewed<'a>> {
        let watch_now = self.pool_watch.as_ref().map(|watch| watch.wall.now().as_micros());
        let now = WallTime::from_micros(renewed_wall_micros(watch_now.is_some(), watch_now.unwrap_or(0)));
        Renewed::once(principal, now).await.map_err(|error| refusal(&error))
    }

    async fn resolve_database(&self, principal: &Principal, db: uuid::Uuid) -> Result<Reply<Binding>> {
        Ok(self.access.binding(db, principal.tenant_member(), |name| {
            authorize_whole_name(principal, name, Right::Read)
        }).await?.map_err(super::unbound))
    }
}

fn configured_whole_release(renewed: Renewed<'_>, name: Option<&str>) -> Reply<AnswerRelease> {
    let name = name.ok_or(Reason::Unauthorized(Default::default()))?;
    let read = renewed.principal().configured_read(name).map_err(|error| refusal(&error))?;
    rtdb_principal::require_unrestricted_read(read.reader_scope()).map_err(|error| refusal(&error))?;
    Ok(read.into_answer_release())
}

/// Whether the grants of `principal` name the database for `right` over all its rows. A grant that names it for less answers
/// the error that says so.
fn authorize_whole_name(principal: &Principal, name: Option<&str>, right: Right) -> Result<bool> {
    granted(name, |name| principal.authorize_whole(name, right))
}

/// Whether a grant names the database that was born as `name`, by the answer of `authorize`. A refusal of the whole name is no
/// error: it is told only as [`super::unbound`] says, and an error here would show that the id has a database.
fn granted<T>(name: Option<&str>, authorize: impl FnOnce(&str) -> Result<T>) -> Result<bool> {
    let judged = name.map(authorize);
    let grant = match &judged {
        None => NameGrant::Unnamed,
        Some(Ok(_)) => NameGrant::Covered,
        Some(Err(error)) if error.code == rtdb_principal::errors::DATABASE_NOT_GRANTED => NameGrant::Ungranted,
        Some(Err(_)) => NameGrant::Refused,
    };
    match (names(grant), judged) {
        (None, Some(Err(error))) => Err(error),
        (named, _) => Ok(named == Some(true)),
    }
}

pub fn refused(reason: Reason) -> Kind {
    Kind::Refusal(proto::Refusal::for_verb(Verb::Heads, reason, true))
}

/// What a caller that opens a database is told of it.
#[derive(Debug, PartialEq)]
pub(crate) struct OpenedScope {
    pub(crate) scope: proto::ServingScope,
    pub(crate) lineage_policy: proto::LineagePolicy,
    /// Absent until the birth is published.
    pub(crate) birth: Option<proto::BirthEvidence>,
    pub(crate) audience_salt: Option<Bytes>,
}

/// [`NodeHeads`] for one authenticated principal.
pub struct BoundHeads {
    heads: Arc<NodeHeads>,
    principal: Arc<Principal>,
    writer_epoch: Option<u64>,
}

/// The change that a caller may order through the heads: a swap of its own fence lineage. [`BoundHeads`] offers only reads.
pub struct BoundFenceLineage(BoundHeads);

impl BoundHeads {
    pub fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts { self.heads.frame_facts() }

    /// The name under which the writer of `ledger` opens for a swap, for a caller that may write all its rows. No answer carries it.
    pub async fn fence_ledger_name(&self, ledger: DatabaseId) -> Reply<String> {
        if let Some(capability) = self.principal.capability() {
            return self.told(self.capable_ledger_name(capability, ledger.uuid()).await);
        }
        self.heads.access.binding(ledger.uuid(), self.principal.tenant_member(), |name| {
            authorize_whole_name(&self.principal, name, Right::Write)
        }).await.map_err(|error| refusal(&error))?
            .map_err(super::unbound)?.name.ok_or(Reason::Forbidden(Empty {}))
    }

    /// The bound principal's stable fence actor in this node's cell, as lineage swaps and enrollment listings report it.
    pub fn fence_actor(&self) -> Result<rtdb_typed::fence::FenceActor> {
        self.heads.fence_actor(&self.principal)
    }

    /// The bound principal's stable actor's lineage of `lineage`. The actor half is never taken from a request.
    pub fn fence_namespace(&self, lineage: &rtdb_typed::fence::FenceLineageName) -> Result<rtdb_typed::fence::FenceNamespace> {
        Ok(rtdb_typed::fence::FenceNamespace::of_lineage(self.heads.fence_actor(&self.principal)?, lineage))
    }

    pub async fn fence_enrollments(
        &self, lineage: &rtdb_typed::fence::FenceLineageName, after: Option<rtdb_cell_records::fences::FenceEnrollment>, limit: usize,
        monotonic: &dyn bijection_effects::Monotonic, wall: &dyn bijection_effects::WallClock,
    ) -> Result<(Vec<rtdb_cell_records::fences::FenceEnrollmentStatus>, AnswerRelease)> {
        let actor = self.fence_actor()?;
        let entries = self.heads.access.fence_enrollments(self.fence_namespace(lineage)?, after, limit).await?;
        let realm = rtdb_domain::names::CellName::try_from(self.heads.access.cell().to_owned())?;
        let permit = Renewed::once(&self.principal, wall.now()).await?.principal().fence_enrollment_read(&realm, actor.digest())?;
        let release = permit.into_answer_release(monotonic.now(), wall.now())?;
        Ok((entries, release))
    }

    /// The watch of this node's pool, for a feed. No feed is of one writer epoch.
    fn feed_watch(&self) -> Reply<&PoolWatch> {
        if !stands_without_epoch(self.writer_epoch) { return Err(Reason::Forbidden(Empty {})); }
        self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))
    }

    async fn capable_ledger_name(&self, capability: &AdmittedCapability, db: uuid::Uuid) -> Reply<String> {
        let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let binding = self.heads.capable_binding(watch, &self.principal, capability, db).await?;
        let birth_key = rtdb_log::feed_key::at_birth(&binding.feed_key, db);
        if !holds(capability, db, &birth_key, Right::Write, watch.wall.now()).map_err(|error| refusal(&error))? {
            return Err(Reason::Unauthorized(Default::default()));
        }
        binding.name.ok_or(Reason::Forbidden(Empty {}))
    }

    /// `answer` as the caller may hear it ([`within_ceiling`]).
    fn told<T>(&self, answer: Reply<T>) -> Reply<T> { answer.map_err(|reason| within_ceiling(&self.principal, reason)) }

    /// The rights that the bound principal has now, for one release.
    async fn renewed(&self) -> Reply<Renewed<'_>> { self.heads.renewed(&self.principal).await }

    async fn directory_release(&self, db: uuid::Uuid, pool: &str) -> Reply<AnswerRelease> {
        if self.principal.is_capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            if !in_pool(watch.serving_pool(), pool) { return Err(Reason::Unavailable(Empty {})); }
            return watch.release_sealed_page(&self.heads, &self.principal, db, Duration::ZERO).await.map_err(|error| refusal(&error));
        }
        let current = self.heads.resolve_database(&self.principal, db).await.map_err(|error| refusal(&error))??;
        if !in_pool(&current.pool, pool) { return Err(Reason::Unavailable(Empty {})); }
        configured_whole_release(self.renewed().await?, current.name.as_deref())
    }

    async fn fork_filter_pool(&self, id: uuid::Uuid) -> Reply<(ForkOpening, String)> {
        if self.principal.is_capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            let child = watch.confirm_fork_opening(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?;
            Ok((child, watch.serving_pool().to_owned()))
        } else {
            self.heads.resolve_database(&self.principal, id).await.map_err(|error| refusal(&error))?
                .map(|binding| (binding.database.into(), binding.pool))
        }
    }
}

impl BoundFenceLineage {
    pub(crate) async fn swap_fence_lineage(
        &self, _permit: crate::data::adapter::LineageSwap, lineage: &rtdb_typed::fence::FenceLineageName, proposal: &rtdb_cell_records::fences::FenceLineageProposal,
        database: &rtdb_database::serving::HostedDatabase,
    ) -> Result<rtdb_cell_records::fences::FenceLineageSwap> {
        self.0.heads.access.swap_fence_lineage(self.0.fence_namespace(lineage)?, proposal, database).await
    }
}

/// The directory reads, each authorized for the bound principal and answered on its own.
impl BoundHeads {
    pub async fn heads(&self, asked: DecodedHeadsRequest) -> UnaryAnswer<Vec<proto::HeadEvidence>> {
        self.heads.answer(&self.principal, asked, self.writer_epoch).await
    }

    pub async fn retained_footprint(&self, queries: Vec<FootprintQuery>) -> crate::protocol::release::UnaryAnswer<Vec<proto::RetainedFootprintEntry>> {
        self.footprints(queries).await
    }

    pub async fn restorable_floors(&self, database: DatabaseId) -> Reply<(proto::RestorableFloors, rtdb_auth::AnswerRelease)> {
        self.told(self.incarnation_floors(database).await)
    }

    pub async fn retained_floor(&self, database: DatabaseId) -> Reply<(proto::RetainedFloor, rtdb_auth::AnswerRelease)> {
        self.told(self.retained_history_floor(database).await)
    }

    pub async fn logical_census(&self, queries: Vec<CensusQuery>) -> crate::protocol::release::UnaryAnswer<Vec<proto::LogicalCensusEntry>> {
        self.censuses(queries).await
    }

    pub async fn seals_after(&self, request: DecodedSealsAfter) -> Reply<(proto::SealsAfterPage, AnswerRelease)> {
        self.told(self.seal_history(request).await)
    }

    pub async fn restore_chain(&self, request: DecodedRestoreChain) -> Reply<(proto::RestoreChainPage, AnswerRelease)> {
        self.told(self.restore_chain_page(request).await)
    }

    pub async fn pending_row_dues(&self, request: DecodedPendingRowDues) -> Reply<(Cleared<crate::protocol::PendingRowDuesResponse>, AnswerRelease)> {
        self.told(self.read_pending_row_dues(request).await)
    }

    pub async fn armed_deadlines(&self, request: DecodedArmedDeadlines) -> Reply<(Cleared<proto::ArmedDeadlinesPage>, AnswerRelease)> {
        self.told(self.read_armed_deadlines(request).await)
    }

    pub async fn fired_deadlines(&self, request: DecodedFiredDeadlines) -> Reply<(Cleared<proto::FiredDeadlinesPage>, AnswerRelease)> {
        self.told(self.read_fired_deadlines(request).await)
    }

    pub async fn sealed_changes(
        &self, request: DecodedSealedChanges,
    ) -> Reply<(Cleared<crate::protocol::SealedChangeResponse>, crate::protocol::interests::InterestIndex, rtdb_auth::AnswerRelease)> {
        self.told(self.sealed_changes_read(request).await)
    }

    pub async fn sealed_read(&self, request: DecodedSealedRead) -> Reply<(Cleared<proto::ReadPage>, rtdb_auth::AnswerRelease)> {
        self.told(self.sealed_snapshot_read(request).await)
    }

    pub async fn fork_filter_opening(&self, database_id: DatabaseId) -> Reply<(proto::ForkFilterOpening, AnswerRelease)> {
        self.told(self.read_fork_filter_opening(database_id).await)
    }

    async fn read_fork_filter_opening(&self, database_id: DatabaseId) -> Reply<(proto::ForkFilterOpening, AnswerRelease)> {
        let id = uuid::Uuid::from_bytes(database_id.0);
        let (child, pool) = self.fork_filter_pool(id).await?;
        let reader = self.heads.fork_filter_reader.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
        let opening = self.heads.access.open_fork_filter(reader, &pool, child, self.writer_epoch).await;
        if !in_pool(&self.fork_filter_pool(id).await?.1, &pool) {
            return Err(Reason::Unavailable(Empty {}));
        }
        let opening = opening.map_err(|error| refusal(&error))?;
        let opening = opening.ok_or(Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: None, inherited_through: None }))?;
        let release = if self.principal.is_capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            watch.release_fork_page(&self.heads, &self.principal, id).await.map_err(|error| refusal(&error))?
        } else {
            self.directory_release(id, &pool).await?
        };
        Ok((proto::ForkFilterOpening {
            canonical_filter: opening.canonical_filter().map_err(|error| refusal(&error))?.into(),
            salt: Bytes::copy_from_slice(opening.salt()),
        }, release))
    }

    pub async fn feed_position(&self, request: DecodedFeedPosition) -> Reply<(proto::PoolWatchPosition, AnswerRelease)> {
        let watch = self.feed_watch()?;
        watch.position(&self.heads, &self.principal, request).await
    }

    pub async fn pool_watch(&self, request: DecodedPoolWatch) -> Reply<(Cleared<proto::PoolWatchPage>, AnswerRelease)> {
        let watch = self.feed_watch()?;
        watch.poll(&self.heads, &self.principal, request).await
    }

    pub async fn subscribe_feed(
        &self, selection: DecodedPoolWatch, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Reply<crate::protocol::PoolFeedSubscription> {
        let watch = self.feed_watch()?;
        watch.subscribe_feed(Arc::clone(&self.heads), Arc::clone(&self.principal), selection, memory).await
    }

    pub async fn subscribe(&self, request: proto::SubscribeRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>) -> Result<crate::protocol::Subscription> {
        match subscribe_feed_gate(stands_without_epoch(self.writer_epoch), self.heads.pool_watch.is_some()) {
            SubscribeGate::BadEpoch => return Err(Anomaly::from_code(crate::protocol::errors::SUBSCRIPTION_EPOCH, "Subscriptions bind a feed grant")),
            SubscribeGate::NoFeed => return Err(Anomaly::from_code(crate::protocol::errors::SUBSCRIPTION_FEED, "The pool change feed is unavailable")),
            SubscribeGate::Ready => {}
        }
        let watch = self.heads.pool_watch.as_ref().ok_or_else(|| Anomaly::from_code(crate::protocol::errors::SUBSCRIPTION_FEED, "The pool change feed is unavailable"))?;
        watch.subscribe(Arc::clone(&self.heads), Arc::clone(&self.principal), request, memory).await
    }

    /// Reservation discovery has the parent's audience and read authority.
    /// The pool ceiling is applied to the answer, independently of the
    /// parent's serving pool. No lifecycle order runs under this grant.
    pub(crate) async fn route(
        &self, asked: crate::protocol::decode::cell::DecodedRoute,
    ) -> Reply<(proto::route_reply::Outcome, AnswerRelease)> {
        use proto::route_reply::Outcome;
        use rtdb_cell_records::records::{Db, ForkSource};
        let database = asked.database;
        if let Some((child, cut, query)) = asked.reservation {
            let source = ForkSource { parent: Db(database.uuid()), cut };
            let member = self.principal.tenant_member();
            let found = if let Some(capability) = self.principal.capability() {
                let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
                self.heads.reaches_cell(CellRead::Database, Some(capability), false)?;
                let now = watch.wall.now();
                capability.check(now).map_err(|error| refusal(&error))?;
                let reservation = self.heads.access.fork_reservation_route(source, child, &query.feed_key, member,
                    |_, key| reads(capability, database.uuid(), key, now)).await.map_err(|error| refusal(&error))?;
                if let Some((pool, birth_key, _)) = reservation {
                    if let PoolTold::OutsideCeiling = pool_told(Some(in_ceiling(capability, pool.as_str()))) {
                        return Err(outside_ceiling());
                    }
                    let pool = rtdb_domain::names::PoolName::try_from(pool.as_str().to_owned())
                        .map_err(|_| Reason::Unauthorized(Default::default()))?;
                    let release = watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Route {
                        pool: &pool, id: database.0, birth_key: &birth_key,
                    })?;
                    Some((pool.as_str().to_owned(), release))
                } else { None }
            } else {
                let reservation = self.heads.access.fork_reservation_route(source, child, &query.feed_key, member,
                    |name, _| authorize_whole_name(&self.principal, name, Right::Read)).await.map_err(|error| refusal(&error))?;
                if let Some((pool, _, name)) = reservation {
                    Some((pool.to_string(), configured_whole_release(self.renewed().await?, name.as_deref())?))
                } else { None }
            };
            if let Some((pool, release)) = found {
                return Ok((Outcome::ForkReservation(proto::ForkReservationRoute { query: Some(query), pool }), release));
            }
        }
        self.database_route(database).await.map(|(route, release)| (Outcome::Route(route), release))
    }

    /// Where a database lives (round 28 G3): its pool and RTDB's route generation, from the cell's route register,
    /// answered by any node of any pool. A capability of any pool of the cell admits it with Read on the database; a
    /// configured principal with Read on its name.
    pub async fn database_route(&self, database: DatabaseId) -> Reply<(proto::DatabaseRoute, AnswerRelease)> {
        let db = uuid::Uuid::from_bytes(database.0);
        let (route, release) = if let Some(capability) = self.principal.capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            self.heads.reaches_cell(CellRead::Database, Some(capability), false)?;
            let now = watch.wall.now();
            capability.check(now).map_err(|error| refusal(&error))?;
            let member = self.principal.tenant_member();
            let found = self.heads.access.route(db, |access| access.admits(member), |_| Ok(true), covers_key(capability, db, now))
                .await.map_err(|error| refusal(&error))?;
            let (birth_key, route) = match found {
                Ok(found) => found,
                Err(_) => return Err(self.heads.end_or_unknown(&self.principal, capability, db, now).await),
            };
            if let PoolTold::OutsideCeiling = pool_told(Some(in_ceiling(capability, route.pool.as_str()))) {
                return Err(outside_ceiling());
            }
            let pool = rtdb_domain::names::PoolName::try_from(route.pool.as_str().to_owned())
                .map_err(|_| Reason::Unauthorized(Default::default()))?;
            self.heads.access.confirm_database_route(db, &route).await.map_err(|error| refusal(&error))?.map_err(super::name_gone)?;
            let release = watch.release_directory(&self.heads, self.renewed().await?, DirectoryRead::Route {
                pool: &pool, id: database.0, birth_key: &birth_key,
            })?;
            (route, release)
        } else {
            let principal = &self.principal;
            let user = principal.tenant_member();
            let route = match self.heads.access.route(db, |access| access.admits(user), |name| {
                authorize_whole_name(principal, name, Right::Read)
            }, |_, _| Ok(true))
                .await.map_err(|error| refusal(&error))?
            {
                Ok((_, route)) => route,
                Err(refusal) => return Err(super::unbound(refusal)),
            };
            self.heads.access.confirm_database_route(db, &route).await.map_err(|error| refusal(&error))?.map_err(super::name_gone)?;
            let release = self.directory_release(db, route.pool.as_str()).await?;
            (route, release)
        };
        Ok((proto::DatabaseRoute { pool: route.pool.to_string(), route_generation: route.generation.0 }, release))
    }

    /// Called only after attaching any recovery evidence for this scope.
    pub(crate) async fn release_scope(&self, database: DatabaseId, scope: &proto::ServingScope) -> Reply<AnswerRelease> {
        self.directory_release(database.uuid(), &scope.pool).await
    }

    /// Whether the region of the cell still answers, asked after the scope was read. Its caller renews on the answer its own
    /// permission to send rows that it already holds, which no read of the database would stop.
    pub(crate) async fn confirm_region(&self, scope: &proto::ServingScope) -> Reply<()> {
        self.heads.access.confirm_region(&scope.pool).await.map_err(|error| refusal(&error))
    }

    /// The serving scope with the lineage policy recorded at the database's birth.
    pub(crate) async fn scope_with_policy(&self, database: DatabaseId) -> Reply<(proto::ServingScope, proto::LineagePolicy)> {
        let (admitted, scope) = self.admitted_scope(database).await?;
        let lineage_policy = self.heads.access.lineage_policy(admitted).await.map_err(|error| refusal(&error))?;
        Ok((scope, lineage_policy_wire(lineage_policy)))
    }

    /// The scope, the recorded lineage policy and the signed birth that binds it and the audience's digest.
    /// A birth signing another lineage policy or audience than the record refuses, and one not yet published is absent.
    pub(crate) async fn opened_scope(&self, database: DatabaseId) -> Reply<OpenedScope> {
        let (admitted, scope) = self.admitted_scope(database).await?;
        let (binding, birth) = self.heads.access.signed_binding(&scope.pool, admitted).await.map_err(|error| refusal(&error))?;
        let birth = birth.as_ref().map(crate::protocol::seal_evidence::birth_evidence).transpose().map_err(|error| refusal(&error))?;
        let audience_salt = opened_scope_audience_salt_present(birth.is_some(), binding.birth.audience_seed.is_some())
            .then(|| binding.birth.audience_seed.map(|seed| Bytes::copy_from_slice(&seed.salt().bytes())))
            .flatten();
        Ok(OpenedScope { scope, lineage_policy: lineage_policy_wire(binding.birth.lineage_policy), birth, audience_salt })
    }

    pub(crate) async fn serving_scope(&self, database: DatabaseId) -> Reply<proto::ServingScope> {
        self.admitted_scope(database).await.map(|(_, scope)| scope)
    }

    async fn admitted_scope(&self, database: DatabaseId) -> Reply<(AdmittedDatabase, proto::ServingScope)> {
        let (admitted, pool) = self.told(self.readable_address(database).await)?;
        let epoch = self.told(served(self.heads.access.serving_epoch(&pool, admitted).await))?;
        Ok((admitted, self.placed_scope(database, epoch, &pool)))
    }

    /// Whether the writer that serves now continues the one of the asked epoch, with the scope that serves.
    pub(crate) async fn writer_continuation(&self, asked: DecodedWriterContinuation) -> Reply<(proto::ServingScope, Continuation)> {
        let DecodedWriterContinuation { scope, restored_at } = asked;
        let database = DatabaseId(*scope.database_id.0.as_bytes());
        let (admitted, pool) = self.told(self.readable_address(database).await)?;
        let (epoch, continuation) = self.told(served(
            self.heads.access.writer_continuation(&pool, admitted, scope.writer_epoch, restored_at).await,
        ))?;
        Ok((self.placed_scope(database, epoch, &pool), continuation))
    }

    fn placed_scope(&self, database: DatabaseId, writer_epoch: u64, pool: &str) -> proto::ServingScope {
        proto::ServingScope::placed(
            proto::ScopeRef { database_id: Bytes::copy_from_slice(&database.0), writer_epoch }, pool, self.heads.access.cell(),
        )
    }

    /// The database and its pool, for a principal that may read its metadata.
    async fn readable_address(&self, database: DatabaseId) -> Reply<(AdmittedDatabase, String)> {
        let db = uuid::Uuid::from_bytes(database.0);
        Ok(if let Some(capability) = self.principal.capability() {
            let watch = self.heads.pool_watch.as_ref().ok_or(Reason::Unavailable(Empty {}))?;
            self.heads.reaches_cell(CellRead::Database, Some(capability), false)?;
            let now = watch.wall.now();
            capability.check(now).map_err(|error| refusal(&error))?;
            let confirmed = admitted_here(watch.confirm_interval(&self.heads, &self.principal, db).await);
            if let Some((admitted, _)) = confirmed.map_err(|error| refusal(&error))? {
                (admitted, watch.serving_pool().to_owned())
            } else if let Some(route) = self.heads.access.moved_from(
                capability.pool().as_str(), db, |access| access.admits(self.principal.tenant_member()), covers_key(capability, db, now),
            ).await.map_err(|error| refusal(&error))? {
                self.heads.access.confirm_database_route(db, &rtdb_cell::head_access::DatabaseRoute {
                    pool: route.pool.clone(), generation: route.generation,
                }).await.map_err(|error| refusal(&error))?.map_err(super::name_gone)?;
                return Err(super::moved(route.pool, route.generation));
            } else {
                return Err(self.heads.end_or_unknown(&self.principal, capability, db, now).await);
            }
        } else {
            let Binding { database: admitted, pool, .. } = self.heads.resolve_database(&self.principal, db).await.map_err(|error| refusal(&error))??;
            (admitted, pool)
        })
    }
}

/// Whether `capability` may read `db`, born with `birth_key`.
fn reads(
    capability: &AdmittedCapability, db: uuid::Uuid, birth_key: &[u8], now: bijection_effects::WallTime,
) -> Result<bool> {
    holds(capability, db, birth_key, Right::Read, now)
}

/// Whether `capability` holds `right` on all rows of `db`, born with `birth_key`.
fn holds(
    capability: &AdmittedCapability, db: uuid::Uuid, birth_key: &[u8], right: Right, now: bijection_effects::WallTime,
) -> Result<bool> {
    let target = AccessTarget::Database { id: *db.as_bytes(), birth_key, labels: &LabelCoverage::All };
    Ok(capability.rights_on(target, now)?.contains(right))
}

/// Whether `capability` may read `db`, born with a key, in a pool. It is asked before every answer that says something of `db`,
/// also before one that says to ask again. An uncovered database answers as an unknown one.
fn covers(
    capability: &AdmittedCapability, db: uuid::Uuid, now: bijection_effects::WallTime,
) -> impl Fn(&Pool, &[u8]) -> Result<bool> {
    move |pool, birth_key| Ok(in_ceiling(capability, pool.as_str()) && reads(capability, db, birth_key, now)?)
}

/// As [`covers`], for an answer that leaves out a pool outside the ceiling by itself.
fn covers_key(
    capability: &AdmittedCapability, db: uuid::Uuid, now: bijection_effects::WallTime,
) -> impl Fn(&Pool, &[u8]) -> Result<bool> {
    move |_, birth_key| reads(capability, db, birth_key, now)
}

fn in_ceiling(capability: &AdmittedCapability, pool: &str) -> bool {
    rtdb_domain::names::PoolName::try_from(pool.to_owned()).is_ok_and(|pool| capability.leaf().pool_ceiling.admits(&pool))
}

/// `reason` as `principal` may hear it. A pool that the ceiling of its capability does not cover is not named.
fn within_ceiling(principal: &Principal, reason: Reason) -> Reason {
    let Reason::Moved(moved) = &reason else { return reason };
    match pool_told(principal.capability().map(|capability| in_ceiling(capability, &moved.pool))) {
        PoolTold::Named => reason,
        PoolTold::OutsideCeiling => outside_ceiling(),
    }
}

/// What a capability hears of a database that it may read in a pool that its ceiling does not cover.
fn outside_ceiling() -> Reason {
    Reason::Unauthorized(proto::refusal::Unauthorized { outside_pool_ceiling: true, ..Default::default() })
}

/// What a head that serves answered, or why it does not serve here.
fn served<T>(read: Result<Served<T>>) -> Reply<T> {
    let served = read.map_err(|error| refusal(&error))?;
    let kind = served_outcome_kind(matches!(served, Served::Current(_)), matches!(served, Served::Moved { .. }));
    match (kind, served) {
        (ServedKind::Current, Served::Current(answer)) => Ok(answer),
        (ServedKind::Moved, Served::Moved { pool, route_generation }) => Err(super::moved(pool, route_generation)),
        (ServedKind::Gone, Served::Gone(state)) => Err(super::name_gone(state)),
        (_, Served::Current(answer)) => Ok(answer),
        (_, Served::Moved { pool, route_generation }) => Err(super::moved(pool, route_generation)),
        (_, Served::Gone(state)) => Err(super::name_gone(state)),
    }
}

/// What `confirmed` read of a database that the pool of the caller's capability serves it. Only a refusal gives `None`, and
/// then the database may be covered elsewhere. A register that could not be read says neither, and the caller gets that error.
fn admitted_here<T>(confirmed: Result<T>) -> Result<Option<T>> {
    if asks_elsewhere(seen(&confirmed)) { return Ok(None); }
    confirmed.map(Some)
}

fn seen<T>(confirmed: &Result<T>) -> Confirmed {
    let is_forbidden = matches!(confirmed, Err(error) if error.category() == AnomalyCategory::Forbidden);
    match classify_confirmed(confirmed.is_ok(), is_forbidden) {
        SeenOutcome::Admitted => Confirmed::Admitted,
        SeenOutcome::Refused => Confirmed::Refused,
        SeenOutcome::Unread => Confirmed::Unread,
    }
}

fn lineage_policy_wire(lineage_policy: rtdb_history::lineage::LineagePolicy) -> proto::LineagePolicy {
    use rtdb_history::lineage::LineagePolicy;
    match map_lineage_policy(matches!(lineage_policy, LineagePolicy::Immutable)) {
        WireLineagePolicy::Mutable => proto::LineagePolicy::Mutable,
        WireLineagePolicy::Immutable => proto::LineagePolicy::Immutable,
    }
}

/// A node admits every chain of its cell under its own pool's roots: the cell's grant roots are the same in every
/// pool, and a pool signer's chain admits only in the pool that signer serves.
#[async_trait::async_trait]
impl TrustRootLookup for NodeHeads {
    async fn roots_for(
        &self, cell: &str, versions: rtdb_trust::capability::RootVersions,
    ) -> Result<Arc<rtdb_trust::trust_roots::TrustRootFreshness>> {
        if !trust_root_lookup_admitted(cell == self.access.cell(), self.pool_watch.is_some()) {
            return Err(rtdb_trust::trust_roots::unavailable());
        }
        let watch = self.pool_watch.as_ref().ok_or_else(rtdb_trust::trust_roots::unavailable)?;
        watch.roots.for_version(versions).await
    }

    fn configured_position(&self, cell: &str, digest: &[u8; 32]) -> Result<rtdb_domain::admission::AuthorityPosition> {
        if !trust_root_lookup_admitted(cell == self.access.cell(), self.pool_watch.is_some()) {
            return Err(rtdb_trust::trust_roots::unavailable());
        }
        let watch = self.pool_watch.as_ref().ok_or_else(rtdb_trust::trust_roots::unavailable)?;
        watch.roots.observed()?.configured_position(digest)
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

    /// The fence lineages of one authenticated principal, for the one call that swaps them.
    pub fn bind_fence_lineage(self: &Arc<Self>, principal: Arc<Principal>) -> BoundFenceLineage {
        BoundFenceLineage(self.bind(principal, None))
    }

    /// The authenticated stable actor that owns `principal`'s fence lineages in this node's cell.
    /// Lineage swaps, enrollment listings and fence-writing submits all take their actor from here.
    pub fn fence_actor(&self, principal: &Principal) -> Result<rtdb_typed::fence::FenceActor> {
        let realm = rtdb_domain::names::CellName::try_from(self.access.cell().to_owned())?;
        principal.fence_actor(&realm).map(rtdb_typed::fence::FenceActor::new)
    }
}

#[cfg(test)]
pub mod test_fixtures;
#[cfg(test)]
mod tests;

impl NodeHeads {
    /// The control process published the cell's grant root set `version`.
    pub fn roots_rotated(&self, version: u64) {
        if let Some(watch) = self.pool_watch.as_ref() {
            watch.roots.roots_rotated(rtdb_trust::capability::RootVersions { cell: version, signer: 0 });
        }
    }
}
