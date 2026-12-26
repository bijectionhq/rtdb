mod hosted;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hosted_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lifecycle_step;
mod loss_holds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reach_step;
mod reads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod suspension_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verb_step;

use hosted::LifecycleApi;
pub use reads::BoundLifecycleReads;
pub(crate) use loss_holds::{LossHoldsOrder, LossHoldsQuestion};
pub use verb_step::Verb;
use verb_step::{FreshCopy, Gate, copies_to_fresh_audience, gate, needed};
use crate::protocol::decode::cell::{hold_decision, DecodedAttach, DecodedCreate, DecodedDrop, DecodedFork, DecodedRestore, DecodedResume, DecodedSealTerminal, DecodedSuspend};

use std::{fmt, sync::Arc};

use prost::Message;
use rtdb_cell::lifecycle::placement::BirthPlacement;
use rtdb_cell::lifecycle::desk::{CallerScope, LifecycleDesk};
use rtdb_cell_records::records::Pool;
use bijection_effects::WallClock;
use rtdb_wire::admin::v1 as admin;
use rtdb_trust::trust_roots::AdmittedCapability;
use rtdb_value::error::{Anomaly, BusyKind, IncorrectKind, Kind, NotFoundKind, Result};

use crate::protocol::proto::refusal::Reason;
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, status::Refused, lifecycle::{refusal, unavailable}};

/// The answer to an order. Its refusal says what is known of earlier attempts.
type Ordered<T> = std::result::Result<T, Refused>;

/// A lifecycle order, which [`LifecycleApi`] maps onto a `LifecycleRequest`.
#[derive(Clone, Debug, PartialEq)]
enum Request {
    Create(DecodedCreate),
    Drop(DecodedDrop),
    Fork(DecodedFork),
    DiscardFork(DecodedFork),
    Attach(DecodedAttach),
    Restore(DecodedRestore),
    SealTerminal(DecodedSealTerminal),
    Suspend(DecodedSuspend),
    Resume(DecodedResume),
}

/// Rendered wire lifecycle reply.
#[derive(Clone, Debug, PartialEq)]
enum Done {
    Created(proto::Created),
    Dropped(proto::Dropped),
    Forked(ForkedChild),
    EndedChild(proto::refusal::Gone),
    NeverAttached,
    ForkNeverAdmitted,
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
}

#[derive(Clone, Debug, PartialEq)]
pub struct ForkedChild {
    pub child: rtdb_cell_records::records::Db,
    pub scope: proto::ServingScope,
    pub birth: proto::ForkBirthEvidence,
    pub audience_salt: Option<bytes::Bytes>,
}

impl Request {
    fn verb(&self) -> Verb {
        match self {
            Self::Create(_) => Verb::Create,
            Self::Drop(_) => Verb::Drop,
            Self::Fork(_) => Verb::Fork,
            Self::DiscardFork(_) => Verb::DiscardFork,
            Self::Attach(request) => verb_step::attachment(matches!(&request.audience, crate::protocol::decode::cell::AttachAudience::Fresh { .. })),
            Self::Restore(_) => Verb::Restore,
            Self::SealTerminal(request) => verb_step::terminal(request.evidence.split_children.len()),
            Self::Suspend(_) => Verb::Suspend,
            Self::Resume(_) => Verb::Resume,
        }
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

    pub fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        self.api.frame_facts
    }

    pub fn replication(&self) -> logkeeper_contract::Replication {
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
                    every_row: capability.reader_scope() == rtdb_value::labels::ReaderScope::Unrestricted,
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
        match self.run(Request::Create(request)).await? {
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
        let replay = matches!(request.mode, Some(proto::ForkMode::ReplayOnly | proto::ForkMode::ResolveForkExpiry));
        let resolving = request.mode == Some(proto::ForkMode::ResolveForkExpiry);
        match self.run(Request::Fork(request)).await {
            Ok(Done::Forked(forked)) => Ok(ForkAnswer::Born(forked)),
            Ok(Done::EndedChild(end)) if replay => Ok(ForkAnswer::Ended(end)),
            // Only the desk's explicit answers can certify absence. A lower-level refusal
            // may speak about an individual attempt or a different order.
            Ok(Done::NeverAttached) if resolving => Err(Refused::open(Reason::ForkDiscardSelected(Empty {}))),
            Ok(Done::ForkNeverAdmitted) if resolving => Err(Refused::settled(Reason::ForkNeverAdmitted(Empty {}))),
            Err(error) if resolving && matches!(error.reason(), Reason::ForkDiscardSelected(_) | Reason::ForkNeverAdmitted(_)) =>
                Err(Refused::open(unavailable())),
            Err(error) => Err(error),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn discard_fork(&self, request: DecodedFork) -> Ordered<proto::ForkDiscarded> {
        match self.run(Request::DiscardFork(request)).await? {
            Done::ForkDiscarded(discarded) => Ok(discarded),
            _ => Err(Refused::open(unavailable())),
        }
    }

    pub async fn attach(&self, request: DecodedAttach) -> Ordered<proto::Created> {
        match self.run(Request::Attach(request)).await? {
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
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
    ) -> Self {
        Self::with_replication(desk, pool, wall, placement, frame_facts, logkeeper_contract::Replication::Standard)
    }

    pub fn with_replication(
        desk: Arc<LifecycleDesk>, pool: Pool, wall: Arc<dyn WallClock>, placement: Arc<dyn BirthPlacement>,
        frame_facts: &'static dyn rtdb_history::frame_facts::FrameFacts,
        replication: logkeeper_contract::Replication,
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
            let realm = self.api.installation_realm().ok()?;
            let creator = principal.stable_actor(&realm)?;
            let principal = rtdb_trust::actor::installation_principal(&creator);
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

/// CreateInstallation and DeleteInstallation once admitted: the cell's lifecycle create and drop, which the control plane
/// decides under retry keys derived from the request.
#[async_trait::async_trait]
pub trait InstallationLifecycle: Send + Sync {
    fn realm(&self) -> Result<rtdb_domain::names::CellName>;

    async fn create_installation(
        &self, request: admin::CreateInstallationRequest, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::Installation>;

    async fn delete_installation(
        &self, request: admin::DeleteInstallationRequest, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> rtdb_value::error::Result<admin::ErasureProof>;
}

impl fmt::Debug for dyn InstallationLifecycle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("InstallationLifecycle")
    }
}

#[async_trait::async_trait]
impl InstallationLifecycle for PoolLifecycle {
    fn realm(&self) -> Result<rtdb_domain::names::CellName> {
        self.api.installation_realm()
    }

    async fn create_installation(
        &self, request: admin::CreateInstallationRequest, actor: &rtdb_domain::tenant::TenantSelector,
    ) -> Result<admin::Installation> {
        self.api.require_current_installation_actor(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::installation_principal(actor), pool: self.pool.clone() };
        let response = match self.api.create_installation(&caller, &request, actor).await {
            Ok(Done::Created(created)) => installation(request, created),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(refused) => Err(admin_refusal(refused.reason())),
        };
        self.api.require_current_installation_actor(actor).await?;
        response
    }

    async fn delete_installation(&self, request: admin::DeleteInstallationRequest, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::ErasureProof> {
        self.api.require_current_installation_actor(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::installation_principal(actor), pool: self.pool.clone() };
        if !lifecycle_step::names_writer(request.writer_epoch) { return Err(rtdb_cell_records::records::DropOrigin::without_writer()); }
        let holds = hold_decision(request.holds.clone()).map_err(|_| admin_refusal(&Reason::InvalidRequest(Default::default())))?;
        let response = match self.api.delete_installation(&caller, &request, holds).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.installation, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(refused) => Err(admin_refusal(refused.reason())),
        };
        self.api.require_current_installation_actor(actor).await?;
        response
    }
}

/// The `Installation` a create answers: the database it created, which is the request's id when it named one.
fn installation(request: admin::CreateInstallationRequest, created: proto::Created) -> Result<admin::Installation> {
    if !lifecycle_step::made_as_asked(request.database_id.as_deref(), &created.database_id) {
        return Err(Anomaly::from_code(crate::protocol::errors::CREATED_DATABASE_ID, "The pool created another database than the id asked"));
    }
    let scope = created.scope.ok_or_else(|| Anomaly::from_code(crate::protocol::errors::CREATE_SCOPE, "The created installation has no serving scope"))?;
    let reference = scope.r#ref.ok_or_else(|| Anomaly::from_code(crate::protocol::errors::CREATE_SCOPE, "The created installation has no scope reference"))?;
    Ok(admin::Installation {
        installation: request.installation,
        basis: None,
        database_id: created.database_id.to_vec(),
        scope: Some(admin::ServingScope {
            r#ref: Some(admin::ScopeRef { database_id: reference.database_id.to_vec(), writer_epoch: reference.writer_epoch }),
            pool: scope.pool,
            cell: scope.cell,
        }),
    })
}

/// The `ErasureProof` a delete answers: the recorded `Dropped`, encoded, and its deadline.
fn erasure_proof(installation: String, dropped: &proto::Dropped) -> admin::ErasureProof {
    admin::ErasureProof { installation, proof: dropped.encode_to_vec(), unreadable_by_micros: dropped.unreadable_by_micros }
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
        Reason::KeyConflict(_) => Anomaly::from_code(crate::protocol::errors::RETRY_KEY_REUSED, "The database id was asked for another installation"),
        Reason::Moved(moved) => Anomaly::moved(moved.pool.clone(), moved.route_generation),
        Reason::Gone(_) => Anomaly::from_code(crate::protocol::errors::INSTALLATION_GONE, "The installation, or the database its id names, no longer exists"),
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
        Reason::Forbidden(_) => Anomaly::from_code(crate::protocol::errors::INSTALLATION_FORBIDDEN, "The database id is another installation's, or the installation is in a pool this node may not administer"),
        Reason::Unsupported(unsupported) => Anomaly::from_code(crate::protocol::errors::POOL_UNSUPPORTED, format!("The pool refused {}", unsupported.feature))
            .with_context("feature", unsupported.feature.clone().into()),
        Reason::KeyMissing(_) => Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::KeyMissing).code(), "Missing unit key"),
        Reason::ReplicationDiffers(_) => Anomaly::from_code(rtdb_log::errors::REPLICATION_DIFFERS,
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
