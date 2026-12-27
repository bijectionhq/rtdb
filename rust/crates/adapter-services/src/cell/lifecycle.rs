mod hosted;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hosted_step;
mod in_place;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lifecycle_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;
mod reads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod suspension_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verb_step;

use hosted::{Acts, LifecycleApi};
pub use reads::BoundLifecycleReads;
pub use verb_step::Verb;
use verb_step::{FreshCopy, Gate, copies_to_fresh_audience, gate, needed};
use crate::protocol::decode::admin::{DecodedDatabaseFork, DecodedDatabaseRestore};
use crate::protocol::decode::cell::{drop_statement, DecodedAttach, DecodedCreate, DecodedDrop, DecodedFork, DecodedRestore, DecodedResume, DecodedSealTerminal, DecodedSuspend};

use std::{fmt, sync::Arc};

use prost::Message;
use rtdb_cell::lifecycle::placement::BirthPlacement;
use rtdb_cell::lifecycle::desk::{CallerScope, LifecycleDesk};
use rtdb_cell_registers::records::Pool;
use logkeeper_effects::WallClock;
use rtdb_wire::admin::v1 as admin;
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_value::error::{Anomaly, BusyKind, IncorrectKind, Kind, NotFoundKind, Result};

use crate::protocol::proto::refusal::Reason;
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, Verb as Call, status::Refused, lifecycle::{refusal, unavailable}};

/// The answer to an order. Its refusal says what is known of earlier attempts.
type Ordered<T> = std::result::Result<T, Refused>;

/// A lifecycle order, which [`LifecycleApi`] maps onto a `LifecycleRequest`.
#[derive(Clone, Debug, PartialEq)]
enum Request {
    Publish(Publication),
    Drop(DecodedDrop),
    Fork(DecodedFork),
    DiscardFork(DecodedFork),
    Restore(DecodedRestore),
    SealTerminal(DecodedSealTerminal),
    Suspend(DecodedSuspend),
    Resume(DecodedResume),
}

/// Only publication asks Control to establish an audience from the authenticated creator.
#[derive(Clone, Debug, PartialEq)]
enum Publication {
    Create(DecodedCreate),
    Attach(DecodedAttach),
}

/// Rendered wire lifecycle reply.
#[derive(Clone, Debug, PartialEq)]
enum Done {
    Created(proto::Created),
    Dropped(proto::Dropped),
    Forked(ForkedChild),
    EndedChild(proto::refusal::Gone),
    NeverAttached,
    NeverAdmitted,
    ForkDiscarded(proto::ForkDiscarded),
    Restored(proto::RestoreDone),
    TerminalSealed(proto::TerminalSealed),
    Suspended(proto::SuspensionReceipt),
    Resumed(proto::ResumptionReceipt),
}

#[derive(Clone, Debug, PartialEq)]
pub enum ForkAnswer {
    Born(ForkedChild),
    Ended(proto::refusal::Gone),
    NeverAttached,
    NeverAdmitted,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ForkedChild {
    pub child: rtdb_cell_registers::records::Db,
    pub scope: proto::ServingScope,
    pub birth: proto::ForkBirthEvidence,
    pub audience_salt: Option<bytes::Bytes>,
}

impl Request {
    fn verb(&self) -> Verb {
        match self {
            Self::Publish(Publication::Create(_)) => Verb::Create,
            Self::Drop(_) => Verb::Drop,
            Self::Fork(_) | Self::DiscardFork(_) => self.fork_verb(),
            Self::Publish(Publication::Attach(request)) => verb_step::attachment(matches!(&request.audience, crate::protocol::decode::cell::AttachAudience::Fresh { .. })),
            Self::Restore(_) => Verb::Restore,
            Self::SealTerminal(request) => verb_step::terminal(request.evidence.split_children.len()),
            Self::Suspend(_) | Self::Resume(_) => self.standing_verb(),
        }
    }

    fn fork_verb(&self) -> Verb {
        if matches!(self, Self::DiscardFork(_)) { Verb::DiscardFork } else { Verb::Fork }
    }

    fn standing_verb(&self) -> Verb {
        if matches!(self, Self::Resume(_)) { Verb::Resume } else { Verb::Suspend }
    }
}

/// Tells of the grant alone. The caller may have lost its access after it gave the order, so a refusal says nothing about an
/// earlier attempt, nor about any database.
fn admit(verb: Verb, capability: Option<&AdmittedCapability>, wall: &dyn WallClock) -> Reply<Gate> {
    let Some(access) = needed(verb) else { return Err(Reason::Forbidden(Empty {})) };
    let Some(capability) = capability else { return Ok(Gate::Admitted) };
    let covers = capability.admits_lifecycle(access, wall.now()).map_err(|error| refusal(&error))?;
    let holds = capability.holds_lifecycle(access);
    match gate(verb, covers, holds) {
        Gate::Refused => Err(Reason::Forbidden(Empty {})),
        admitted => Ok(admitted),
    }
}

/// [`PoolLifecycle`] for a caller bound to its admitted grant and the serving pool.
pub struct BoundLifecycle {
    api: Arc<LifecycleApi>,
    caller: CallerScope,
    capability: Option<AdmittedCapability>,
    creator: rtdb_domain::tenant::TenantSelector,
    wall: Arc<dyn WallClock>,
}

impl BoundLifecycle {

    pub fn frame_facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts {
        self.api.frame_facts
    }

    pub fn replication(&self) -> rtdb_log::physical::Replication {
        self.api.replication
    }

    /// The part of this caller's rights that can only ask.
    pub fn reads(&self) -> BoundLifecycleReads {
        BoundLifecycleReads {
            reads: Arc::clone(&self.api.reads), caller: self.caller.clone(), capability: self.capability.clone(),
            creator: self.creator.clone(), wall: Arc::clone(&self.wall), frame_facts: self.api.frame_facts,
        }
    }

    fn admit(&self, verb: Verb) -> Reply<Gate> { admit(verb, self.capability.as_ref(), self.wall.as_ref()) }

    async fn run(&self, request: Request) -> Ordered<Done> {
        let verb = request.verb();
        self.admit(verb).map_err(Refused::before_order)?;
        if let Some(capability) = &self.capability {
            // An inherited audience only narrows the one of the source, and the answer names no row, so `admit` is enough for it.
            if matches!(verb, Verb::CopyAttach)
                && !copies_to_fresh_audience(FreshCopy {
                    reads: capability.rights().contains(rtdb_auth::Right::Read),
                    every_row: capability.reader_scope() == rtdb_domain::scope::ScopeFilter::Unrestricted,
                    // Control decides a birth-gated Export at the exact source birth.
                    exports: capability.held_rights().contains(rtdb_auth::Right::Export),
                    export_access: capability.access().is_some_and(rtdb_trust::access::Access::admits_copy_export),
                })
            {
                return Err(Refused::before_order(Reason::Forbidden(Empty {})));
            }
        }
        self.api.dispatch(&self.caller, Some(&self.creator), self.capability.as_ref(), request).await
    }
}

/// The control plane's lifecycle actions. Each is idempotent under the request's retry key.
impl BoundLifecycle {
    pub async fn create(&self, request: DecodedCreate) -> Ordered<proto::Created> {
        match self.run(Request::Publish(Publication::Create(request))).await? {
            Done::Created(created) => Ok(created),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub fn refuse_decoding(&self, verb: Verb, error: &Anomaly) -> Refused {
        Refused::before_order(match self.admit(verb) {
            Ok(_) => refusal(error),
            Err(reason) => reason,
        })
    }

    pub async fn drop_database(&self, request: DecodedDrop) -> Ordered<proto::Dropped> {
        match self.run(Request::Drop(request)).await? {
            Done::Dropped(dropped) => Ok(dropped),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn fork(&self, request: DecodedFork) -> Ordered<ForkAnswer> {
        use lifecycle_step::{ForkQuestion, fork_answer};
        let question = match request.mode {
            Some(proto::ForkMode::ReplayOnly) => ForkQuestion::Replay,
            Some(proto::ForkMode::ResolveForkExpiry) => ForkQuestion::Resolve,
            Some(proto::ForkMode::Order | proto::ForkMode::Unspecified) | None => ForkQuestion::Order,
        };
        let report = Self::fork_report(self.run(Request::Fork(request)).await);
        fork_answer(question, report).ok_or_else(|| Refused::open(unavailable()))?
    }

    fn fork_report(answer: Ordered<Done>) -> lifecycle_step::ForkReport<ForkAnswer, Refused> {
        use lifecycle_step::ForkReport::*;
        match answer {
            Ok(Done::Forked(forked)) => Birth(ForkAnswer::Born(forked)),
            Ok(Done::EndedChild(end)) => End(ForkAnswer::Ended(end)),
            Ok(Done::NeverAttached) => Absence(ForkAnswer::NeverAttached),
            Ok(Done::NeverAdmitted) => Absence(ForkAnswer::NeverAdmitted),
            Err(error) => {
                let indirect = matches!(error.reason(), Reason::ForkDiscardSelected(_) | Reason::ForkReservationMissing(_));
                Refusal(error, indirect)
            }
            Ok(_) => Unexpected,
        }
    }

    pub async fn discard_fork(&self, request: DecodedFork) -> Ordered<proto::ForkDiscarded> {
        match self.run(Request::DiscardFork(request)).await? {
            Done::ForkDiscarded(discarded) => Ok(discarded),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn attach(&self, request: DecodedAttach) -> Ordered<proto::Created> {
        match self.run(Request::Publish(Publication::Attach(request))).await? {
            Done::Created(created) => Ok(created),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn restore(&self, request: DecodedRestore) -> Ordered<proto::RestoreDone> {
        match self.run(Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn seal_terminal(&self, request: DecodedSealTerminal) -> Ordered<proto::TerminalSealed> {
        match self.run(Request::SealTerminal(request)).await? {
            Done::TerminalSealed(sealed) => Ok(sealed),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn suspend(&self, request: DecodedSuspend) -> Ordered<proto::SuspensionReceipt> {
        match self.run(Request::Suspend(request)).await? {
            Done::Suspended(receipt) => Ok(receipt),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn resume(&self, request: DecodedResume) -> Ordered<proto::ResumptionReceipt> {
        match self.run(Request::Resume(request)).await? {
            Done::Resumed(receipt) => Ok(receipt),
            _ => Err(Refused::open(unavailable())),
        }
    }
}

/// Binds authenticated cell lifecycle callers to the [`LifecycleDesk`] serving this node's pool.
pub struct PoolLifecycle {
    api: Arc<LifecycleApi>,
    pool: Pool,
    wall: Arc<dyn WallClock>,
}

impl PoolLifecycle {
    pub fn new(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn BirthPlacement>,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
    ) -> Self {
        Self::with_replication(desk, pool, wall, placement, frame_facts, rtdb_log::physical::Replication::Standard)
    }

    pub fn with_replication(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn BirthPlacement>,
        frame_facts: &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts,
        replication: rtdb_log::physical::Replication,
    ) -> Self {
        Self { api: LifecycleApi::with_replication(desk, pool.clone(), Arc::clone(&wall), placement, frame_facts, replication), pool, wall }
    }
}

impl std::fmt::Debug for PoolLifecycle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolLifecycle").field("pool", &self.pool).finish_non_exhaustive()
    }
}

impl PoolLifecycle {
    /// Binds the capability or configured control operator admitted on this listener.
    pub fn bind(&self, principal: &rtdb_auth::Principal) -> Option<BoundLifecycle> {
        if let Some(capability) = principal.capability() {
            if capability.pool().as_str() != self.pool.as_str() {
                return None;
            }
            let creator = principal.stable_actor(capability.cell())?;
            let principal = rtdb_trust::actor::lifecycle_principal(capability.tenant_member_key()?, &creator);
            return Some(BoundLifecycle {
                api: Arc::clone(&self.api),
                caller: CallerScope::Pool { principal, pool: self.pool.clone() },
                capability: Some(capability.clone()),
                creator,
                wall: Arc::clone(&self.wall),
            });
        }
        if principal.authorize_control("*").is_ok() {
            let realm = self.api.administrator_realm().ok()?;
            let creator = principal.stable_actor(&realm)?;
            let principal = rtdb_trust::actor::administrator_principal(&creator);
            return Some(BoundLifecycle {
                api: Arc::clone(&self.api),
                caller: CallerScope::Pool { principal, pool: self.pool.clone() },
                capability: None,
                creator,
                wall: Arc::clone(&self.wall),
            });
        }
        None
    }
}

/// The orders of `rtdb.admin.v1` once admitted. A create and a delete are decided under retry keys derived from the request,
/// and every other order under the retry key that it names.
#[async_trait::async_trait]
pub trait DatabaseLifecycle: Send + Sync {
    fn realm(&self) -> Result<rtdb_domain::names::CellName>;

    async fn create_database(
        &self, request: admin::CreateDatabaseRequest, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::NamedDatabase>;

    async fn delete_database(
        &self, request: admin::DeleteDatabaseRequest, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::ErasureProof>;

    async fn fork_database(
        &self, order: DecodedDatabaseFork, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::NamedDatabase>;

    async fn restore_database(
        &self, order: DecodedDatabaseRestore, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::RestoredDatabase>;

    async fn suspend_database(
        &self, order: DecodedSuspend, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::Suspension>;

    async fn resume_database(
        &self, order: DecodedResume, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::ResumedDatabase>;
}

impl fmt::Debug for dyn DatabaseLifecycle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DatabaseLifecycle")
    }
}

#[async_trait::async_trait]
impl DatabaseLifecycle for PoolLifecycle {
    fn realm(&self) -> Result<rtdb_domain::names::CellName> {
        self.api.administrator_realm()
    }

    async fn create_database(
        &self, request: admin::CreateDatabaseRequest, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> Result<admin::NamedDatabase> {
        self.api.require_current_administrator(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(actor), pool: self.pool.clone() };
        let response = match self.api.create_database(&caller, &request, actor).await {
            Ok(Done::Created(created)) => named_database(request, created),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(refused) => Err(admin_refusal(refused.reason())),
        };
        self.api.require_current_administrator(actor).await?;
        response
    }

    async fn delete_database(&self, request: admin::DeleteDatabaseRequest, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::ErasureProof> {
        self.api.require_current_administrator(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(actor), pool: self.pool.clone() };
        if !lifecycle_step::names_writer(request.writer_epoch) { return Err(rtdb_cell_registers::records::DropOrigin::without_writer()); }
        let statement = drop_statement(request.statement.clone()).map_err(|_| admin_refusal(&Reason::InvalidRequest(Default::default())))?;
        let response = match self.api.delete_database(&caller, &request, statement).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.name, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(refused) => Err(admin_refusal(refused.reason())),
        };
        self.api.require_current_administrator(actor).await?;
        response
    }

    async fn fork_database(&self, order: DecodedDatabaseFork, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::NamedDatabase> {
        self.api.require_current_administrator(actor).await?;
        let name = order.name.as_str().to_owned();
        let answer = self.api.fork_database(&self.administrator(actor), order).await;
        self.api.require_current_administrator(actor).await?;
        match answer {
            Ok(Done::Forked(forked)) => Ok(admin::NamedDatabase {
                name, basis: None, database_id: forked.child.0.as_bytes().to_vec(), scope: Some(admin_scope(forked.scope)?),
            }),
            answer => Err(unmade(Call::ForkDatabase, answer)),
        }
    }

    async fn restore_database(&self, order: DecodedDatabaseRestore, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::RestoredDatabase> {
        self.api.require_current_administrator(actor).await?;
        let answer = match self.api.account_acts(actor, order.scope.database_id).await {
            Ok(acts) => in_place::restore(&AccountOrders { api: &self.api, caller: self.administrator(actor), actor, acts }, &order).await,
            Err(reason) => Err(Refused::before_order(reason)),
        };
        self.api.require_current_administrator(actor).await?;
        match answer {
            Ok(done) => restored_database(done),
            Err(refused) => Err(unmade(Call::RestoreDatabase, Err(refused))),
        }
    }

    async fn suspend_database(&self, order: DecodedSuspend, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::Suspension> {
        match self.administer(Request::Suspend(order), actor).await? {
            Ok(Done::Suspended(receipt)) => Ok(admin::Suspension {
                scope: Some(admin_scope(told(receipt.scope)?)?),
                retry_key: receipt.retry_key.to_vec(),
                fence: Some(admin_cut(told(receipt.fence_cut)?)),
            }),
            answer => Err(unmade(Call::SuspendDatabase, answer)),
        }
    }

    async fn resume_database(&self, order: DecodedResume, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::ResumedDatabase> {
        match self.administer(Request::Resume(order), actor).await? {
            Ok(Done::Resumed(receipt)) => Ok(admin::ResumedDatabase {
                scope: Some(admin_scope(told(receipt.successor)?)?),
                head: Some(admin_cut(told(receipt.resumed_cut)?)),
            }),
            answer => Err(unmade(Call::ResumeDatabase, answer)),
        }
    }
}

impl PoolLifecycle {
    fn administrator(&self, actor: &rtdb_domain::tenant::TenantSelector) -> CallerScope {
        CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(actor), pool: self.pool.clone() }
    }

    /// Gives an order of the configured account `actor`, which has to be current before and after it.
    async fn administer(&self, request: Request, actor: &rtdb_domain::tenant::TenantSelector) -> Result<Ordered<Done>> {
        self.api.require_current_administrator(actor).await?;
        let answer = self.api.dispatch(&self.administrator(actor), Some(actor), None, request).await;
        self.api.require_current_administrator(actor).await?;
        Ok(answer)
    }
}

/// The steps of one order of a configured account.
struct AccountOrders<'a> {
    api: &'a LifecycleApi,
    caller: CallerScope,
    actor: &'a rtdb_domain::tenant::TenantSelector,
    acts: Acts,
}

#[async_trait::async_trait]
impl in_place::Orders for AccountOrders<'_> {
    async fn order(&self, step: Request) -> Ordered<Done> { self.api.dispatch_as(&self.caller, Some(self.actor), None, self.acts, step).await }

    async fn serving(&self, database: rtdb_cell_registers::records::Db) -> Reply<proto::ServingScope> { self.api.serving(&self.caller, database).await }
}

/// The anomaly of an order under the caller's own retry key that has no answer of its kind. It says what is known of every
/// attempt under the key.
fn unmade(call: Call, answer: Ordered<Done>) -> Anomaly {
    let refused = answer.err().unwrap_or_else(|| Refused::open(unavailable()));
    rtdb_adapter_api::status::refused(&refused.told(call))
}

fn told<T>(field: Option<T>) -> Result<T> {
    field.ok_or_else(|| Anomaly::from_code(crate::protocol::errors::CREATE_SCOPE, "The order of the pool answered no scope or no cut"))
}

fn admin_scope(scope: proto::ServingScope) -> Result<admin::ServingScope> {
    let reference = told(scope.r#ref)?;
    Ok(admin::ServingScope {
        r#ref: Some(admin::ScopeRef { database_id: reference.database_id.to_vec(), writer_epoch: reference.writer_epoch }),
        pool: scope.pool,
        cell: scope.cell,
    })
}

fn admin_cut(cut: proto::Cut) -> admin::Cut {
    admin::Cut { database_id: cut.database_id.to_vec(), position: cut.position, time_micros: cut.time_micros }
}

/// The `RestoredDatabase` a restore answers: the scope it left, and the rewind that every feed crossing it is told of.
fn restored_database(done: proto::RestoreDone) -> Result<admin::RestoredDatabase> {
    let rewind = done.restored.map(|restored| Ok::<_, Anomaly>(admin::restored_database::Rewind {
        through: told(restored.cap)?, at: told(restored.at)?, through_time_micros: restored.cap_time_micros,
    })).transpose()?;
    Ok(admin::RestoredDatabase {
        scope: Some(admin_scope(told(done.successor)?)?), rewind, kept_database_id: done.kept_database_id.map(|id| id.to_vec()),
    })
}

/// The `NamedDatabase` a create answers: the database it created, which is the request's id when it named one.
fn named_database(request: admin::CreateDatabaseRequest, created: proto::Created) -> Result<admin::NamedDatabase> {
    if !lifecycle_step::made_as_asked(request.database_id.as_deref(), &created.database_id) {
        return Err(Anomaly::from_code(crate::protocol::errors::CREATED_DATABASE_ID, "The pool created another database than the id asked"));
    }
    Ok(admin::NamedDatabase {
        name: request.name,
        basis: None,
        database_id: created.database_id.to_vec(),
        scope: Some(admin_scope(told(created.scope)?)?),
    })
}

/// The `ErasureProof` a delete answers: the recorded `Dropped`, encoded, and its deadline.
fn erasure_proof(name: String, dropped: &proto::Dropped) -> admin::ErasureProof {
    admin::ErasureProof { name, proof: dropped.encode_to_vec(), unreadable_by_micros: dropped.unreadable_by_micros }
}

/// The anomaly an admin call answers for the control process's refusal.
fn admin_refusal(reason: &Reason) -> Anomaly {
    binding_refusal(reason)
        .or_else(|| founder_refusal(reason))
        .or_else(|| grant_refusal(reason))
        .or_else(|| request_refusal(reason))
        .or_else(|| busy_refusal(reason))
        .unwrap_or_else(|| Anomaly::from_code(crate::protocol::errors::ADMIN_UNAVAILABLE, "The pool did not decide the request; retry"))
}

/// What the name or the id of the request binds instead.
fn binding_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::NameTaken(taken) => Anomaly::from_code(crate::protocol::errors::NAME_TAKEN, format!("{} binds another database", taken.name))
            .with_taken_name(&taken.name),
        Reason::KeyConflict(_) => Anomaly::from_code(crate::protocol::errors::RETRY_KEY_REUSED, "The database id was asked for under another name"),
        Reason::Moved(moved) => Anomaly::moved(moved.pool.clone(), moved.route_generation),
        Reason::Gone(_) => Anomaly::from_code(crate::protocol::errors::DATABASE_GONE, "The database that the name or the id names no longer exists"),
        _ => return None,
    })
}

/// What is wrong with the founder that the request names.
fn founder_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::FounderUndeclared(_) => Anomaly::from_code(Kind::NotFound(NotFoundKind::FounderUndeclared).code(), "The founder has no committed declaration entry"),
        Reason::FounderAuthorityIntegrity(_) => Anomaly::from_code(Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity).code(), "The founder entry could not be authenticated"),
        Reason::NotAFounder(_) => Anomaly::from_code(Kind::Incorrect(IncorrectKind::NotAFounder).code(), "The targeted database inherits its family founder"),
        _ => return None,
    })
}

/// What this node, its pool or its key may not do.
fn grant_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::Unauthorized(_) => Anomaly::from_code(crate::protocol::errors::UNAUTHORIZED, "This node's authority does not cover the request"),
        Reason::Forbidden(_) => Anomaly::from_code(crate::protocol::errors::DATABASE_FORBIDDEN, "The database id is taken, or the database is in a pool this node may not administer"),
        Reason::Unsupported(unsupported) => Anomaly::from_code(crate::protocol::errors::POOL_UNSUPPORTED, format!("The pool refused {}", unsupported.feature))
            .with_context("feature", unsupported.feature.clone().into()),
        Reason::KeyMissing(_) => Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::KeyMissing).code(), "Missing unit key"),
        Reason::ReplicationDiffers(_) => Anomaly::from_code(rtdb_frame_evidence::errors::REPLICATION_DIFFERS,
            "Another replication policy than that of the pool's node wrote the log of the database"),
        _ => return None,
    })
}

/// What the request asks for that no pool grants.
fn request_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::GenerationBelowFloor(_) => Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::GenerationBelowFloor).code(), "Generation closed"),
        Reason::LimitExceeded(limit) => limit_refusal(limit.kind),
        Reason::InvalidRequest(_) => Anomaly::from_code(crate::protocol::errors::INVALID_REQUEST, "The pool refused an invalid request"),
        _ => return None,
    })
}

fn limit_refusal(kind: i32) -> Anomaly {
    let class = proto::refusal::LimitKind::try_from(kind).ok().filter(|_| lifecycle_step::names_limit(kind));
    let Some(class) = class else { return Anomaly::from_code(crate::protocol::errors::ADMIN_UNAVAILABLE, "The pool omitted the limit class") };
    let code = rtdb_wire::error_codec::table::refused_limit_of(kind).map_or(crate::protocol::errors::LIMIT_EXCEEDED,
        |native| Kind::Incorrect(IncorrectKind::LimitExceeded(native)).code());
    Anomaly::from_code(code, format!("The pool refused limit {class:?}"))
}

/// What holds the pool up for now.
fn busy_refusal(reason: &Reason) -> Option<Anomaly> {
    let busy = |kind| Anomaly::from_code(Kind::Busy(kind).code(), "The pool is busy");
    Some(match reason {
        Reason::Busy(refusal) => busy(BusyKind::Busy).with_busy_code(refusal.code.clone()),
        Reason::SpanBusy(_) => busy(BusyKind::SpanBusy),
        Reason::StagingExhausted(_) => busy(BusyKind::StagingExhausted),
        Reason::ErasureBehind(_) => busy(BusyKind::ErasureBehind),
        Reason::EraseStagingHeld(_) => busy(BusyKind::EraseStagingHeld),
        Reason::ErasureFenced(_) => busy(BusyKind::ErasureFenced),
        _ => return None,
    })
}

#[cfg(test)]
pub(super) fn placed_ref(scope: Option<&proto::ServingScope>) -> Option<&proto::ScopeRef> {
    scope
        .filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.len() == 16)
}

pub fn custody_seal(sealed: Option<&[u8]>) -> Result<Option<proto::SealEvidence>> {
    let Some(sealed) = sealed else { return Ok(None) };
    let seal = rtdb_log::writer_seal::WriterSeal::decode(sealed)
        .ok_or_else(|| Anomaly::from_code(crate::protocol::errors::CUSTODY_SEAL, "A node's exact seal does not decode"))?;
    crate::protocol::seal_evidence::exact_evidence(&seal).map(Some)
}
