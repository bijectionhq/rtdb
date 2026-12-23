mod hosted;
mod loss_holds;

use hosted::LifecycleApi;
pub(crate) use loss_holds::{LossHoldsOrder, LossHoldsQuestion};
use crate::protocol::decode::cell::{hold_decision, DecodedAttach, DecodedCreate, DecodedDrop, DecodedFork, DecodedListForks, DecodedReadSuspension, DecodedRestore, DecodedResume, DecodedSealTerminal, DecodedSuspend};

use std::{fmt, sync::Arc};

use prost::Message;
use rtdb_cell::lifecycle::placement::BirthPlacement;
use rtdb_cell::lifecycle::desk::{CallerScope, LifecycleDesk};
use rtdb_cell_records::records::Pool;
use logkeeper_contract::effects::WallClock;
use rtdb_wire::admin::v1 as admin;
use rtdb_trust::{access::AccessVerb, trust_roots::AdmittedCapability};
use rtdb_value::error::{Anomaly, BusyKind, IncorrectKind, Kind, NotFoundKind, Result};

use crate::protocol::proto::refusal::Reason;
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, lifecycle::{refusal, unavailable}};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    CopyAttach,
    Restore,
    SealTerminal,
    Split,
    Suspend,
    ReadSuspension,
    ListForks,
    Resume,
}

/// A lifecycle request mapped onto `LifecycleRequest` or `LifecycleRead` by [`LifecycleApi`].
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
    ReadSuspension(DecodedReadSuspension),
    ListForks(DecodedListForks),
    Resume(DecodedResume),
}

/// Rendered wire lifecycle reply.
#[derive(Clone, Debug, PartialEq)]
enum Done {
    Created(proto::Created),
    Dropped(proto::Dropped),
    Forked(ForkedChild),
    ForkDiscarded(proto::ForkDiscarded),
    Restored(proto::RestoreDone),
    TerminalSealed(proto::TerminalSealed),
    Suspended(proto::SuspensionReceipt),
    SuspensionRead(SuspensionRead),
    ForksListed(proto::ForksPage),
    Resumed(proto::ResumptionReceipt),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ForkedChild {
    pub child: rtdb_cell_records::records::Db,
    pub scope: proto::ServingScope,
    pub birth: proto::ForkBirthEvidence,
}

impl Request {
    fn verb(&self) -> Verb {
        match self {
            Self::Create(_) => Verb::Create,
            Self::Drop(_) => Verb::Drop,
            Self::Fork(_) => Verb::Fork,
            Self::DiscardFork(_) => Verb::DiscardFork,
            Self::Attach(request) if matches!(&request.audience, crate::protocol::decode::cell::AttachAudience::Fresh { .. }) => Verb::CopyAttach,
            Self::Attach(_) => Verb::Attach,
            Self::Restore(_) => Verb::Restore,
            Self::SealTerminal(request) if !request.evidence.split_children.is_empty() => Verb::Split,
            Self::SealTerminal(_) => Verb::SealTerminal,
            Self::Suspend(_) => Verb::Suspend,
            Self::ReadSuspension(_) => Verb::ReadSuspension,
            Self::ListForks(_) => Verb::ListForks,
            Self::Resume(_) => Verb::Resume,
        }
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

    fn admit(&self, verb: Verb) -> Reply<()> {
        let needed = match verb {
            Verb::Create => AccessVerb::Create,
            Verb::Fork | Verb::DiscardFork | Verb::Attach | Verb::CopyAttach => AccessVerb::Fork,
            Verb::Restore => AccessVerb::Restore,
            Verb::Drop => AccessVerb::Drop,
            Verb::Split => AccessVerb::Split,
            Verb::Suspend => AccessVerb::Suspend,
            Verb::ReadSuspension => AccessVerb::ReadSuspension,
            // The list serves the Drop of the parent, as the read of its suspension does.
            Verb::ListForks => AccessVerb::ReadSuspension,
            Verb::Resume => AccessVerb::Resume,
            // Refused to every caller. A Drop ends a database and carries the decision about its legal holds, and this order
            // carries none.
            Verb::SealTerminal => return Err(Reason::Forbidden(Empty {})),
        };
        let Some(capability) = &self.capability else {
            return Ok(());
        };
        match capability.admits_lifecycle(needed, self.wall.now()) {
            Ok(true) => Ok(()),
            // Shape alone copies a database that the grant covers, under the Export right. `run` checks that right at the parent
            // which the fork names. Only Control can resolve the prepared parent of a fresh Attach.
            Ok(false) if matches!(verb, Verb::Fork | Verb::DiscardFork | Verb::CopyAttach)
                && capability.access().is_some_and(|access| access.admits(needed)) => Ok(()),
            // This tells of the grant alone. The caller may have lost Recover after it gave the order, so it says nothing about
            // an earlier attempt.
            Ok(false) => Err(Reason::Forbidden(Empty {})),
            Err(error) => Err(refusal(&error)),
        }
    }

    async fn run(&self, request: Request) -> Reply<Done> {
        self.admit(request.verb())?;
        if let Some(capability) = &self.capability {
            if let Request::Fork(fork) | Request::DiscardFork(fork) = &request {
                if !capability.admits_lifecycle(AccessVerb::Fork, self.wall.now()).map_err(|error| refusal(&error))? {
                    self.api.authorize_copy_parent(capability, &self.creator, fork.parent).await?;
                }
            }
            // A fresh audience is given rows that it could not read, so the caller reads all of them and exports them. An
            // inherited audience only narrows the one of the source, and the answer names no row, so `admit` is enough for it.
            if matches!(&request, Request::Attach(request) if matches!(&request.audience, crate::protocol::decode::cell::AttachAudience::Fresh { .. }))
                && (!capability.rights().contains(rtdb_auth::Right::Read)
                    || capability.reader_scope() != rtdb_value::labels::ReaderScope::Unrestricted
                    // Control decides a birth-gated Export at the exact source birth.
                    || !capability.held_rights().contains(rtdb_auth::Right::Export)
                    || !capability.access().is_some_and(rtdb_trust::access::Access::admits_copy_export))
            {
                return Err(Reason::Forbidden(Empty {}));
            }
        }
        self.api.dispatch(&self.caller, Some(&self.creator), self.capability.as_ref(), request).await
    }
}

/// The control plane's lifecycle actions. Each is idempotent under the request's retry key.
impl BoundLifecycle {
    pub async fn create(&self, request: DecodedCreate) -> Reply<proto::Created> {
        match self.run(Request::Create(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    pub fn refuse_decoding(&self, verb: Verb, error: &Anomaly) -> Reason {
        match self.admit(verb) {
            Ok(()) => refusal(error),
            Err(reason) => reason,
        }
    }

    pub async fn drop_database(&self, request: DecodedDrop) -> Reply<proto::Dropped> {
        match self.run(Request::Drop(request)).await? {
            Done::Dropped(dropped) => Ok(dropped),
            _ => Err(unavailable()),
        }
    }

    pub async fn fork(&self, request: DecodedFork) -> Reply<ForkedChild> {
        match self.run(Request::Fork(request)).await? {
            Done::Forked(forked) => Ok(forked),
            _ => Err(unavailable()),
        }
    }

    pub async fn discard_fork(&self, request: DecodedFork) -> Reply<proto::ForkDiscarded> {
        match self.run(Request::DiscardFork(request)).await? {
            Done::ForkDiscarded(discarded) => Ok(discarded),
            _ => Err(unavailable()),
        }
    }

    pub async fn attach(&self, request: DecodedAttach) -> Reply<proto::Created> {
        match self.run(Request::Attach(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    pub async fn restore(&self, request: DecodedRestore) -> Reply<proto::RestoreDone> {
        match self.run(Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
            _ => Err(unavailable()),
        }
    }

    pub async fn seal_terminal(&self, request: DecodedSealTerminal) -> Reply<proto::TerminalSealed> {
        match self.run(Request::SealTerminal(request)).await? {
            Done::TerminalSealed(sealed) => Ok(sealed),
            _ => Err(unavailable()),
        }
    }

    pub async fn suspend(&self, request: DecodedSuspend) -> Reply<proto::SuspensionReceipt> {
        match self.run(Request::Suspend(request)).await? {
            Done::Suspended(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }

    pub async fn read_suspension(&self, request: DecodedReadSuspension) -> Reply<SuspensionRead> {
        match self.run(Request::ReadSuspension(request)).await? {
            Done::SuspensionRead(read) => Ok(read),
            _ => Err(unavailable()),
        }
    }

    pub async fn list_forks(&self, request: DecodedListForks) -> Reply<proto::ForksPage> {
        match self.run(Request::ListForks(request)).await? {
            Done::ForksListed(page) => Ok(page),
            _ => Err(unavailable()),
        }
    }

    pub async fn resume(&self, request: DecodedResume) -> Reply<proto::ResumptionReceipt> {
        match self.run(Request::Resume(request)).await? {
            Done::Resumed(receipt) => Ok(receipt),
            _ => Err(unavailable()),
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
            Err(reason) => Err(admin_refusal(&reason)),
        };
        self.api.require_current_installation_actor(actor).await?;
        response
    }

    async fn delete_installation(&self, request: admin::DeleteInstallationRequest, actor: &rtdb_domain::tenant::TenantSelector) -> Result<admin::ErasureProof> {
        self.api.require_current_installation_actor(actor).await?;
        let caller = CallerScope::Pool { principal: rtdb_trust::actor::installation_principal(actor), pool: self.pool.clone() };
        if request.writer_epoch == 0 { return Err(rtdb_cell_records::records::DropOrigin::without_writer()); }
        let holds = hold_decision(request.holds.clone()).map_err(|_| admin_refusal(&Reason::InvalidRequest(Empty {})))?;
        let response = match self.api.delete_installation(&caller, &request, holds).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.installation, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        };
        self.api.require_current_installation_actor(actor).await?;
        response
    }
}

/// The `Installation` a create answers: the database it created, which is the request's id when it named one.
fn installation(request: admin::CreateInstallationRequest, created: proto::Created) -> Result<admin::Installation> {
    if request.database_id.as_deref().is_some_and(|id| id != created.database_id.as_ref()) {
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
    let busy = |kind| Anomaly::from_code(Kind::Busy(kind).code(), "The pool is busy");
    match reason {
        Reason::NameTaken(taken) => Anomaly::from_code(crate::protocol::errors::NAME_TAKEN, format!("{} binds another database", taken.name))
            .with_context("name", taken.name.clone().into()),
        Reason::KeyConflict(_) => Anomaly::from_code(crate::protocol::errors::RETRY_KEY_REUSED, "The database id was asked for another installation"),
        Reason::Gone(_) => Anomaly::from_code(crate::protocol::errors::INSTALLATION_GONE, "The installation, or the database its id names, no longer exists"),
        Reason::FounderUndeclared(_) => Anomaly::from_code(Kind::NotFound(NotFoundKind::FounderUndeclared).code(), "The founder has no committed declaration entry"),
        Reason::FounderAuthorityIntegrity(_) => Anomaly::from_code(Kind::Incorrect(IncorrectKind::FounderAuthorityIntegrity).code(), "The founder entry could not be authenticated"),
        Reason::NotAFounder(_) => Anomaly::from_code(Kind::Incorrect(IncorrectKind::NotAFounder).code(), "The targeted database inherits its family founder"),
        Reason::Unauthorized(_) => Anomaly::from_code(crate::protocol::errors::UNAUTHORIZED, "This node's authority does not cover the request"),
        Reason::Forbidden(_) => Anomaly::from_code(crate::protocol::errors::INSTALLATION_FORBIDDEN, "The database id is another installation's, or the installation is in a pool this node may not administer"),
        Reason::Unsupported(unsupported) => Anomaly::from_code(crate::protocol::errors::POOL_UNSUPPORTED, format!("The pool refused {}", unsupported.feature))
            .with_context("feature", unsupported.feature.clone().into()),
        Reason::KeyMissing(_) => Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::KeyMissing).code(), "Missing unit key"),
        Reason::GenerationBelowFloor(_) => Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::GenerationBelowFloor).code(), "Generation closed"),
        Reason::LimitExceeded(limit) => match proto::refusal::LimitKind::try_from(limit.kind) {
            Ok(class) if class != proto::refusal::LimitKind::Unspecified => {
                let code = class.native().map_or(crate::protocol::errors::LIMIT_EXCEEDED,
                    |native| Kind::Incorrect(IncorrectKind::LimitExceeded(native)).code());
                Anomaly::from_code(code, format!("The pool refused limit {class:?}"))
            }
            _ => Anomaly::from_code(crate::protocol::errors::ADMIN_UNAVAILABLE, "The pool omitted the limit class"),
        },
        Reason::InvalidRequest(_) => Anomaly::from_code(crate::protocol::errors::INVALID_REQUEST, "The pool refused an invalid request"),
        Reason::Busy(refusal) => busy(BusyKind::Busy).with_busy_code(refusal.code.clone()),
        Reason::SpanBusy(_) => busy(BusyKind::SpanBusy),
        Reason::StagingExhausted(_) => busy(BusyKind::StagingExhausted),
        Reason::ErasureBehind(_) => busy(BusyKind::ErasureBehind),
        Reason::EraseStagingHeld(_) => busy(BusyKind::EraseStagingHeld),
        Reason::ErasureFenced(_) => busy(BusyKind::ErasureFenced),
        _ => Anomaly::from_code(crate::protocol::errors::ADMIN_UNAVAILABLE, "The pool did not decide the request; retry"),
    }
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
    Ok(Some(crate::protocol::seal_evidence::seal_evidence(&seal.genesis, seal.seal.as_ref(), proto::SealKind::Exact)))
}
