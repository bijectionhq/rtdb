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
mod verb_step;

use rtdb_value::error::public;
use hosted::{Acts, LifecycleApi};
pub use verb_step::Verb;
use verb_step::needed;
use crate::protocol::decode::admin::{DecodedDatabaseFork, DecodedDatabaseRestore, DecodedDatabaseSuspend};
use crate::protocol::decode::cell::{DecodedDrop, DecodedRestore, DecodedResume, DecodedSuspend};

use std::{fmt, sync::Arc};

use prost::Message;
use rtdb_cell::lifecycle::placement::BirthPlacement;
use rtdb_cell::lifecycle::desk::{CallerScope, LifecycleDesk};
use rtdb_cell_registers::{name::DatabaseName, records::{Db, Pool}};
use bijection_effects::WallClock;
use rtdb_wire::admin::v1 as admin;
use rtdb_trust::session::DatabaseSession;
use rtdb_value::error::{Anomaly, BusyKind, IncorrectKind, Kind, Result};

use crate::protocol::proto::Reason;
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, Verb as Call, status::Refused, lifecycle::{refusal, unavailable}};

/// The answer to an order. Its refusal says what is known of earlier attempts.
type Ordered<T> = std::result::Result<T, Refused>;

/// A lifecycle order, which [`LifecycleApi`] maps onto a `LifecycleRequest`.
#[derive(Clone, Debug, PartialEq)]
enum Request {
    Drop(DecodedDrop),
    Restore(DecodedRestore),
    Suspend(DecodedSuspend),
    SuspendDatabase(DecodedDatabaseSuspend),
    Resume(DecodedResume),
}

/// The decisions exposed by named administration.
#[derive(Clone, Debug, PartialEq)]
enum Done {
    Restored(proto::RestoreDone),
    Created(proto::Created),
    AlreadyBorn(proto::Created),
    Dropped(proto::Dropped),
    Forked(Db, Vec<u8>),
    Suspended(proto::SuspensionReceipt),
    Resumed(proto::ResumptionReceipt),
}

/// Tells of the grant alone. The caller may have lost its access after it gave the order, so a refusal says nothing about an
/// earlier attempt, nor about any database.
fn admit(verb: Verb, capability: Option<&DatabaseSession>, wall: &dyn WallClock) -> Reply<()> {
    let Some(capability) = capability else { return Ok(()) };
    if capability.admits_lifecycle(needed(verb), wall.now()).map_err(|error| refusal(&error))? {
        Ok(())
    } else {
        Err(Reason::Forbidden(Empty {}))
    }
}

/// [`PoolLifecycle`] for a caller bound to its admitted grant and the serving pool.
pub struct BoundLifecycle {
    api: Arc<LifecycleApi>,
    caller: CallerScope,
    capability: Option<DatabaseSession>,
    creator: rtdb_domain::tenant::PrincipalIdentity,
    wall: Arc<dyn WallClock>,
}

impl BoundLifecycle {

    pub fn frame_facts(&self) -> &'static dyn rtdb_frame_evidence::frame_facts::FrameFacts {
        self.api.frame_facts
    }

    fn admit(&self, verb: Verb) -> Reply<()> { admit(verb, self.capability.as_ref(), self.wall.as_ref()) }

    async fn run(&self, request: Request) -> Ordered<Done> {
        let verb = match &request {
            Request::Drop(_) => Verb::Drop,
            Request::Restore(_) => Verb::Restore,
            Request::Suspend(_) | Request::SuspendDatabase(_) => Verb::Suspend,
            Request::Resume(_) => Verb::Resume,
        };
        self.admit(verb).map_err(Refused::before_order)?;
        self.api.dispatch(&self.caller, Some(&self.creator), self.capability.as_ref(), request).await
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

    pub async fn restore(&self, request: DecodedRestore) -> Ordered<proto::RestoreDone> {
        match self.run(Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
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
        Self { api: LifecycleApi::new(desk, pool.clone(), Arc::clone(&wall), placement, frame_facts), pool, wall }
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
        use lifecycle_step::PoolBinding;
        let role = principal.role_session().map(|session| (session, session.pool().as_str() == self.pool.as_str()));
        let (creator, caller, capability) = match lifecycle_step::pool_binding(role) {
            PoolBinding::Denied => return None,
            PoolBinding::Role(session) => {
                let creator = principal.stable_actor(session.cell())?;
                let actor = rtdb_trust::actor::lifecycle_principal(session.subject_key(), &creator);
                (creator, CallerScope::Pool { principal: actor, pool: self.pool.clone() }, Some(session.clone()))
            }
            PoolBinding::CheckOperator => {
                let creator = self.operator_identity(principal)?;
                let caller = CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(&creator), pool: self.pool.clone() };
                (creator, caller, None)
            }
        };
        Some(BoundLifecycle { api: Arc::clone(&self.api), caller, capability, creator, wall: Arc::clone(&self.wall) })
    }

    fn operator_identity(&self, principal: &rtdb_auth::Principal) -> Option<rtdb_domain::tenant::PrincipalIdentity> {
        if principal.authorize_control("*").is_err() { return None; }
        let realm = lifecycle_step::operator_realm(self.api.administrator_realm())?;
        principal.stable_actor(&realm)
    }
}

/// The orders of `rtdb.admin.v1` once admitted. A create and a delete are decided under retry keys derived from the request,
/// and every other order under the retry key that it names.
#[async_trait::async_trait]
pub trait DatabaseLifecycle: Send + Sync {
    fn realm(&self) -> Result<rtdb_domain::names::CellName>;

    async fn database_status(&self, database: Db, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::DatabaseStatus>;

    async fn create_database(
        &self, request: admin::CreateDatabaseRequest, actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> rtdb_value::error::Result<admin::NamedDatabase>;

    async fn delete_name(&self, database: Db) -> Result<DatabaseName>;

    async fn delete_database(
        &self, database: Db, name: DatabaseName, expected_version: u64, actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> rtdb_value::error::Result<admin::ErasureProof>;

    async fn fork_database(
        &self, order: DecodedDatabaseFork, actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> rtdb_value::error::Result<admin::NamedDatabase>;

    async fn restore_database(
        &self, order: DecodedDatabaseRestore, actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> rtdb_value::error::Result<admin::RestoredDatabase>;

    async fn suspend_database(
        &self, order: DecodedDatabaseSuspend, actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> rtdb_value::error::Result<admin::Suspension>;

    async fn resume_database(
        &self, order: DecodedResume, actor: &rtdb_domain::tenant::PrincipalIdentity,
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

    async fn database_status(&self, database: Db, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::DatabaseStatus> {
        self.api.require_current_administrator(actor).await?;
        self.api.account_acts(actor, database).await.map_err(|reason| admin_refusal(&reason))?;
        let answer = self.api.database_status(&self.administrator(actor), database).await;
        self.api.require_current_administrator(actor).await?;
        answer.map_err(|reason| admin_refusal(&reason))
    }

    async fn create_database(
        &self, request: admin::CreateDatabaseRequest, actor: &rtdb_domain::tenant::PrincipalIdentity,
    ) -> Result<admin::NamedDatabase> {
        self.api.require_current_administrator(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(actor), pool: self.pool.clone() };
        let response = match self.api.create_database(&caller, &request, actor).await {
            Ok(Done::Created(created)) => named_database(request, created, admin::named_database::Birth::Created),
            Ok(Done::AlreadyBorn(created)) => named_database(request, created, admin::named_database::Birth::AlreadyBorn),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(refused) => Err(admin_refusal(refused.reason())),
        };
        self.api.require_current_administrator(actor).await?;
        response
    }

    async fn delete_name(&self, database: Db) -> Result<DatabaseName> {
        let binding = self.api.desk().records().binding(self.api.desk().cell(), database).await?;
        let name = binding.and_then(|binding| binding.birth.name).ok_or_else(|| Anomaly::from_code(
            rtdb_cell_registers::errors::UNKNOWN_DATABASE, "No named database at this id",
        ))?;
        DatabaseName::parse(&name)
    }

    async fn delete_database(&self, database: Db, name: DatabaseName, expected_version: u64, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::ErasureProof> {
        self.api.require_current_administrator(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(actor), pool: self.pool.clone() };
        let response = match self.api.delete_database(&caller, database, name, expected_version).await {
            Ok(Done::Dropped(dropped)) if dropped.database_id.as_ref() == database.0.as_bytes() =>
                Ok(admin::ErasureProof { database_id: database.0.as_bytes().to_vec(), proof: dropped.encode_to_vec() }),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(refused) => Err(admin_refusal(refused.reason())),
        };
        self.api.require_current_administrator(actor).await?;
        response
    }

    async fn fork_database(&self, order: DecodedDatabaseFork, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::NamedDatabase> {
        self.api.require_current_administrator(actor).await?;
        let name = order.name.as_str().to_owned();
        let answer = self.api.fork_database(&self.administrator(actor), order).await;
        self.api.require_current_administrator(actor).await?;
        match answer {
            Ok(Done::Forked(forked, proof)) => Ok(admin::NamedDatabase {
                birth: Some(admin::named_database::Birth::Forked(proof)),
                name, basis: None, database_id: forked.0.as_bytes().to_vec(),
            }),
            Err(refused) if parent_gone(refused.reason()) =>
                Err(Anomaly::from_code(Kind::NotFound(rtdb_value::error::NotFoundKind::NotRetained).code(), "The parent cut is gone")),
            answer => Err(unmade(Call::ForkDatabase, answer)),
        }
    }

    async fn restore_database(&self, order: DecodedDatabaseRestore, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::RestoredDatabase> {
        self.api.require_current_administrator(actor).await?;
        let answer = match self.api.account_acts(actor, order.database).await {
            Ok(acts) => in_place::restore(&AccountOrders { api: &self.api, caller: self.administrator(actor), actor, acts }, &order).await,
            Err(reason) => Err(Refused::before_order(reason)),
        };
        self.api.require_current_administrator(actor).await?;
        match answer {
            Ok(done) => restored_database(done),
            Err(refused) => Err(unmade(Call::RestoreDatabase, Err(refused))),
        }
    }

    async fn suspend_database(&self, order: DecodedDatabaseSuspend, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::Suspension> {
        if let Some(epoch) = order.writer_epoch {
            self.api.require_current_administrator(actor).await?;
            let answer = self.freeze(&self.administrator(actor), actor, order, epoch).await;
            self.api.require_current_administrator(actor).await?;
            return answer;
        }
        match self.administer(Request::SuspendDatabase(order), actor).await? {
            Ok(Done::Suspended(receipt)) => suspension(receipt, None),
            answer => Err(unmade(Call::SuspendDatabase, answer)),
        }
    }

    async fn resume_database(&self, order: DecodedResume, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<admin::ResumedDatabase> {
        match self.administer(Request::Resume(order), actor).await? {
            Ok(Done::Resumed(receipt)) => Ok(admin::ResumedDatabase {
                database_id: told(told(receipt.successor)?.r#ref)?.database_id.to_vec(),
                head: Some(admin_cut(told(receipt.resumed_cut)?)),
            }),
            answer => Err(unmade(Call::ResumeDatabase, answer)),
        }
    }
}

impl PoolLifecycle {
    // A cached receipt can outlive a resume. Only the standing can confirm that this fence still holds.
    async fn freeze(
        &self, caller: &CallerScope, actor: &rtdb_domain::tenant::PrincipalIdentity, order: DecodedDatabaseSuspend, epoch: u64,
    ) -> Result<admin::Suspension> {
        if let Some(held) = self.frozen(caller, order.database, epoch, None).await? { return Ok(held); }
        let request = Request::Suspend(DecodedSuspend {
            scope: rtdb_cell_registers::records::ScopeRef { database_id: order.database, writer_epoch: epoch },
            retry_key: order.retry_key.clone(),
        });
        let answer = self.api.dispatch(caller, Some(actor), None, request).await;
        let acquired = match &answer {
            Ok(Done::Suspended(own)) => lifecycle_step::freeze_candidate(&order.retry_key, &own.retry_key, own),
            _ => None,
        };
        match self.frozen(caller, order.database, epoch, acquired).await? {
            Some(held) => Ok(held),
            None => Err(unmade(Call::SuspendDatabase, answer)),
        }
    }

    async fn frozen(
        &self, caller: &CallerScope, database: Db, epoch: u64,
        acquired: Option<&proto::SuspensionReceipt>,
    ) -> Result<Option<admin::Suspension>> {
        use rtdb_cell_registers::standing::{Service, Standing};
        let head = self.api.reads.desk.suspension(caller, &self.pool, database).await?
            .ok_or_else(|| admin_refusal(&unavailable()))?;
        let view = head.view();
        if let Standing::Live { service: Service::Suspended { identity, fence, .. }, .. } = &view.standing
            && lifecycle_step::holds_writer(epoch, identity.writer_epoch)
        {
            let receipt = hosted::render_suspension_receipt(identity, fence, head.fence_seal(), &self.pool, self.api.desk().cell())?;
            let freeze = freeze_receipt(&receipt, acquired == Some(&receipt));
            return suspension(receipt, Some(freeze)).map(Some);
        }
        if lifecycle_step::writer_ended(view.standing.is_ended(), epoch, view.standing.retired_through()) {
            let scope = proto::ScopeRef { database_id: hosted::wire(database), writer_epoch: epoch };
            return Ok(Some(admin::Suspension {
                freeze: Some(admin::suspension::Freeze::EpochEnded(scope.encode_to_vec())), ..Default::default()
            }));
        }
        Ok(None)
    }

    fn administrator(&self, actor: &rtdb_domain::tenant::PrincipalIdentity) -> CallerScope {
        CallerScope::Pool { principal: rtdb_trust::actor::administrator_principal(actor), pool: self.pool.clone() }
    }

    /// Gives an order of the configured account `actor`, which has to be current before and after it.
    async fn administer(&self, request: Request, actor: &rtdb_domain::tenant::PrincipalIdentity) -> Result<Ordered<Done>> {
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
    actor: &'a rtdb_domain::tenant::PrincipalIdentity,
    acts: Acts,
}

#[async_trait::async_trait]
impl in_place::Orders for AccountOrders<'_> {
    async fn order(&self, step: Request) -> Ordered<Done> { self.api.dispatch_as(&self.caller, Some(self.actor), None, self.acts, step).await }

    async fn serving(&self, database: rtdb_cell_registers::records::Db) -> Reply<proto::ServingScope> { self.api.serving(&self.caller, database).await }
}

fn freeze_receipt(receipt: &proto::SuspensionReceipt, acquired: bool) -> admin::suspension::Freeze {
    use admin::suspension::Freeze;
    let kind = lifecycle_step::freeze_kind::<fn(Vec<u8>) -> Freeze>(acquired, Freeze::Frozen, Freeze::AlreadySuspended);
    kind(receipt.encode_to_vec())
}

fn parent_gone(reason: &Reason) -> bool {
    lifecycle_step::lost_parent(
        matches!(reason, Reason::Undone(_)), matches!(reason, Reason::CutRetired(_)), matches!(reason, Reason::BasisRetired(_)),
    )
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

fn suspension(receipt: proto::SuspensionReceipt, freeze: Option<admin::suspension::Freeze>) -> Result<admin::Suspension> {
    let reference = receipt.scope.and_then(|scope| scope.r#ref);
    let (reference, fence) = told(lifecycle_step::suspension_parts(reference, receipt.fence_cut))?;
    Ok(admin::Suspension {
        token: reference.encode_to_vec(),
        retry_key: receipt.retry_key.to_vec(),
        fence: Some(admin_cut(fence)),
        freeze,
    })
}

fn admin_cut(cut: proto::Cut) -> admin::Cut {
    admin::Cut { database_id: cut.database_id.to_vec(), position: cut.position, time_micros: cut.time_micros }
}

/// The database and the rewind reported to every feed crossing it.
fn restored_database(done: proto::RestoreDone) -> Result<admin::RestoredDatabase> {
    let rewind = done.restored.map(|restored| Ok::<_, Anomaly>(admin::restored_database::Rewind {
        through: told(restored.cap)?, at: told(restored.at)?, through_time_micros: restored.cap_time_micros,
    })).transpose()?;
    Ok(admin::RestoredDatabase {
        database_id: told(told(done.successor)?.r#ref)?.database_id.to_vec(), rewind,
    })
}

/// The `NamedDatabase` a create answers: the database it created, which is the request's id when it named one.
fn named_database(
    request: admin::CreateDatabaseRequest, created: proto::Created, receipt: fn(Vec<u8>) -> admin::named_database::Birth,
) -> Result<admin::NamedDatabase> {
    if !lifecycle_step::made_as_asked(request.database_id.as_deref(), &created.database_id) {
        return Err(Anomaly::from_code(crate::protocol::errors::CREATED_DATABASE_ID, "The pool created another database than the id asked"));
    }
    let birth = created.birth.ok_or_else(|| admin_refusal(&unavailable()))?;
    Ok(admin::NamedDatabase {
        birth: Some(receipt(birth.encode_to_vec())),
        name: request.name,
        basis: None,
        database_id: created.database_id.to_vec(),
    })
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
    let specific = match reason {
        Reason::BirthEndedUnborn(_) => Some(Anomaly::from_code(public::BIRTH_ENDED_UNBORN.code(), "The reserved birth ended unborn")),
        Reason::NameTaken(taken) => Some(Anomaly::from_code(crate::protocol::errors::NAME_TAKEN, format!("{} binds another database", taken.name)).with_taken_name(&taken.name)),
        Reason::KeyConflict(_) => Some(Anomaly::from_code(crate::protocol::errors::RETRY_KEY_REUSED, "The database id was asked for under another name")),
        _ => None,
    };
    lifecycle_step::admin_detail(specific, location_refusal(reason))
}

fn location_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::Moved(moved) => Anomaly::moved(moved.pool.clone(), moved.route_generation),
        Reason::Gone(_) => Anomaly::from_code(crate::protocol::errors::DATABASE_GONE, "The database that the name or the id names no longer exists"),
        _ => return None,
    })
}

/// What is wrong with the founder that the request names.
fn founder_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::FounderUndeclared(_) => Anomaly::from_code(public::FOUNDER_UNDECLARED.code(), "The founder has no committed declaration entry"),
        Reason::FounderAuthorityIntegrity(_) => Anomaly::from_code(public::FOUNDER_AUTHORITY_INTEGRITY.code(), "The founder entry could not be authenticated"),
        Reason::NotAFounder(_) => Anomaly::from_code(public::NOT_A_FOUNDER.code(), "The targeted database inherits its family founder"),
        _ => return None,
    })
}

/// What this node, its pool or its key may not do.
fn grant_refusal(reason: &Reason) -> Option<Anomaly> {
    let specific = match reason {
        Reason::Unauthorized(_) => Some(Anomaly::from_code(crate::protocol::errors::UNAUTHORIZED, "This node's authority does not cover the request")),
        Reason::Forbidden(_) => Some(Anomaly::from_code(crate::protocol::errors::DATABASE_FORBIDDEN, "The database id is taken, or the database is in a pool this node may not administer")),
        Reason::Unsupported(unsupported) => Some(Anomaly::from_code(crate::protocol::errors::POOL_UNSUPPORTED, format!("The pool refused {}", unsupported.feature)).with_context("feature", unsupported.feature.clone().into())),
        _ => None,
    };
    lifecycle_step::admin_detail(specific, resource_refusal(reason))
}

fn resource_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::KeyMissing(_) => Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::KeyMissing).code(), "Missing unit key"),
        Reason::ReplicationDiffers(_) => Anomaly::from_code(rtdb_frame_evidence::errors::REPLICATION_DIFFERS,
            "Another replication policy than that of the pool's node wrote the log of the database"),
        _ => return None,
    })
}

/// What the request asks for that no pool grants.
fn request_refusal(reason: &Reason) -> Option<Anomaly> {
    Some(match reason {
        Reason::GenerationBelowFloor(_) => Anomaly::from_code(public::GENERATION_BELOW_FLOOR.code(), "Generation closed"),
        Reason::LimitExceeded(limit) => limit_refusal(limit.kind),
        Reason::InvalidRequest(_) => Anomaly::from_code(crate::protocol::errors::INVALID_REQUEST, "The pool refused an invalid request"),
        _ => return None,
    })
}

fn limit_refusal(kind: i32) -> Anomaly {
    let class = lifecycle_step::limit_class(kind, proto::refusal::LimitKind::try_from(kind));
    let Some(class) = class else { return Anomaly::from_code(crate::protocol::errors::ADMIN_UNAVAILABLE, "The pool omitted the limit class") };
    let code = rtdb_wire::error_codec::table::refused_limit_of(kind).map_or(crate::protocol::errors::LIMIT_EXCEEDED,
        |native| Kind::Incorrect(IncorrectKind::LimitExceeded(native)).code());
    Anomaly::from_code(code, format!("The pool refused limit {class:?}"))
}

/// What holds the pool up for now.
fn busy_refusal(reason: &Reason) -> Option<Anomaly> {
    let busy = |kind| Anomaly::from_code(kind, "The pool is busy");
    let specific = match reason {
        Reason::Busy(refusal) => Some(busy(Kind::Busy(BusyKind::Busy).code()).with_busy_code(refusal.code.clone())),
        Reason::SpanBusy(_) => Some(busy(public::SPAN_BUSY.code())),
        Reason::StagingExhausted(_) => Some(busy(public::STAGING_EXHAUSTED.code())),
        _ => None,
    };
    lifecycle_step::admin_detail(specific, erasure_refusal(reason))
}

fn erasure_refusal(reason: &Reason) -> Option<Anomaly> {
    let busy = |kind| Anomaly::from_code(kind, "The pool is busy");
    Some(match reason {
        Reason::ErasureBehind(_) => busy(public::ERASURE_BEHIND.code()),
        Reason::EraseStagingHeld(_) => busy(public::ERASE_STAGING_HELD.code()),
        Reason::ErasureFenced(_) => busy(public::ERASURE_FENCED.code()),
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
