mod hosted;

use hosted::LifecycleApi;
use super::decode::{DecodedAttach, DecodedCreate, DecodedDrop, DecodedFork, DecodedReadSuspension, DecodedRestore, DecodedResume, DecodedSealTerminal, DecodedSuspend};

use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use rtdb_cell::control::BirthPlacement;
use rtdb_cell::lifecycle::desk::{CallerScope, LifecycleDesk};
use rtdb_cell::records::Pool;
use rtdb_effects::WallClock;
use rtdb_wire::admin::v1 as admin;
use rtdb_trust::{access::AccessVerb, trust_roots::AdmittedCapability};
use rtdb_value::error::{Anomaly, AnomalyCategory, BusyKind, Kind, Result};

use crate::protocol::proto::refusal::Reason;
use crate::protocol::proto::{self, Empty};
use crate::protocol::{Outcome as Reply, SuspensionRead, anomaly_refusal};

/// The typed selector a wire selector carries, refusing an absent kind and a place named twice.
pub(crate) fn selector(selector: Option<&proto::Selector>) -> std::result::Result<rtdb_value::place::Selector, &'static str> {
    use proto::selector::Kind;
    use rtdb_value::place::{MAX_SELECTOR_PLACES, Selector};

    match selector.and_then(|selector| selector.kind.as_ref()) {
        Some(Kind::Places(places)) => {
            if places.places.len() > MAX_SELECTOR_PLACES {
                return Err("A selector names between one and 64 places");
            }
            let set: std::collections::BTreeSet<Vec<u8>> = places.places.iter().map(|place| place.to_vec()).collect();
            if set.len() != places.places.len() {
                return Err("A selector names each place once");
            }
            let selector = Selector::Places(set);
            selector.check()?;
            Ok(selector)
        }
        Some(Kind::Family(family)) => {
            let selector = Selector::Family(family.to_vec());
            selector.check()?;
            Ok(selector)
        }
        None => Err("A selector requires its places or family"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Verb {
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    Restore,
    SealTerminal,
    Split,
    Suspend,
    ReadSuspension,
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
    Resumed(proto::ResumptionReceipt),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ForkedChild {
    pub(crate) child: rtdb_cell::records::Db,
    pub(crate) scope: proto::ServingScope,
    pub(crate) birth: proto::ForkBirthEvidence,
}

impl Request {
    fn verb(&self) -> Verb {
        match self {
            Self::Create(_) => Verb::Create,
            Self::Drop(_) => Verb::Drop,
            Self::Fork(_) => Verb::Fork,
            Self::DiscardFork(_) => Verb::DiscardFork,
            Self::Attach(_) => Verb::Attach,
            Self::Restore(_) => Verb::Restore,
            Self::SealTerminal(request) if !request.evidence.split_children.is_empty() => Verb::Split,
            Self::SealTerminal(_) => Verb::SealTerminal,
            Self::Suspend(_) => Verb::Suspend,
            Self::ReadSuspension(_) => Verb::ReadSuspension,
            Self::Resume(_) => Verb::Resume,
        }
    }
}

/// The principal an assigned chain's lifecycle requests and retry keys are recorded under: its subject key.
fn assigned_principal(capability: &AdmittedCapability) -> String {
    format!("assigned:{}", rtdb_value::ordered_hex::hex_bytes(&capability.subject_key()))
}

/// [`PoolLifecycle`] for a caller bound to its admitted grant and the serving pool.
pub struct BoundLifecycle {
    api: Arc<LifecycleApi>,
    caller: CallerScope,
    capability: AdmittedCapability,
    creator: Option<rtdb_value::tenant::TenantSelector>,
    wall: Arc<dyn WallClock>,
}

impl BoundLifecycle {

    pub(crate) fn frame_facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        self.api.frame_facts
    }

    fn admit(&self, verb: Verb) -> Reply<()> {
        let needed = match verb {
            Verb::Create => AccessVerb::Create,
            Verb::Fork | Verb::DiscardFork | Verb::Attach => AccessVerb::Fork,
            Verb::Restore => AccessVerb::Restore,
            Verb::Drop => AccessVerb::Drop,
            Verb::Split => AccessVerb::Split,
            Verb::SealTerminal | Verb::Suspend | Verb::ReadSuspension | Verb::Resume => {
                return Err(Reason::Forbidden(Empty {}));
            }
        };
        match self.capability.admits_lifecycle(needed, self.wall.now()) {
            Ok(true) => Ok(()),
            Ok(false) => Err(Reason::Forbidden(Empty {})),
            Err(error) => Err(refusal(&error)),
        }
    }

    async fn run(&self, request: Request) -> Reply<Done> {
        self.admit(request.verb())?;
        if matches!(&request, Request::Attach(_))
            && (!self.capability.rights().contains(rtdb_auth::Right::Read)
                || self.capability.reader_scope() != rtdb_value::labels::ReaderScope::Unrestricted)
        {
            return Err(Reason::Forbidden(Empty {}));
        }
        self.api.dispatch(&self.caller, self.creator.as_ref(), request).await
    }
}

/// The control plane's lifecycle actions. Each is idempotent under the request's retry key.
impl BoundLifecycle {
    pub(crate) async fn create(&self, request: DecodedCreate) -> Reply<proto::Created> {
        match self.run(Request::Create(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    pub(crate) fn refuse_decoding(&self, verb: Verb, error: &Anomaly) -> Reason {
        match self.admit(verb) {
            Ok(()) => refusal(error),
            Err(reason) => reason,
        }
    }

    pub(crate) async fn drop_database(&self, request: DecodedDrop) -> Reply<proto::Dropped> {
        match self.run(Request::Drop(request)).await? {
            Done::Dropped(dropped) => Ok(dropped),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn fork(&self, request: DecodedFork) -> Reply<ForkedChild> {
        match self.run(Request::Fork(request)).await? {
            Done::Forked(forked) => Ok(forked),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn discard_fork(&self, request: DecodedFork) -> Reply<proto::ForkDiscarded> {
        match self.run(Request::DiscardFork(request)).await? {
            Done::ForkDiscarded(discarded) => Ok(discarded),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn attach(&self, request: DecodedAttach) -> Reply<proto::Created> {
        match self.run(Request::Attach(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn restore(&self, request: DecodedRestore) -> Reply<proto::RestoreDone> {
        match self.run(Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn seal_terminal(&self, request: DecodedSealTerminal) -> Reply<proto::TerminalSealed> {
        match self.run(Request::SealTerminal(request)).await? {
            Done::TerminalSealed(sealed) => Ok(sealed),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn suspend(&self, request: DecodedSuspend) -> Reply<proto::SuspensionReceipt> {
        match self.run(Request::Suspend(request)).await? {
            Done::Suspended(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn read_suspension(&self, request: DecodedReadSuspension) -> Reply<SuspensionRead> {
        match self.run(Request::ReadSuspension(request)).await? {
            Done::SuspensionRead(read) => Ok(read),
            _ => Err(unavailable()),
        }
    }

    pub(crate) async fn resume(&self, request: DecodedResume) -> Reply<proto::ResumptionReceipt> {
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
        Self { api: LifecycleApi::new(desk, pool.clone(), Arc::clone(&wall), placement, frame_facts), pool, wall }
    }
}

impl std::fmt::Debug for PoolLifecycle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolLifecycle").field("pool", &self.pool).finish_non_exhaustive()
    }
}

impl PoolLifecycle {
    /// Binds the capability admitted on this listener.
    pub fn bind(&self, principal: &rtdb_auth::Principal) -> Option<BoundLifecycle> {
        let capability = principal.capability()?;
        if capability.pool().as_str() != self.pool.as_str() {
            return None;
        }
        Some(BoundLifecycle {
            api: Arc::clone(&self.api),
            caller: CallerScope::Pool { principal: assigned_principal(capability), pool: self.pool.clone() },
            capability: capability.clone(),
            creator: principal.tenant_member().and_then(|member|
                rtdb_value::tenant::TenantSelector::from_member(capability.cell(), member)),
            wall: Arc::clone(&self.wall),
        })
    }
}

#[async_trait::async_trait]
impl crate::admin::installation::InstallationLifecycle for PoolLifecycle {
    async fn create_installation(
        &self, request: admin::CreateInstallationRequest, creator: &str, member: rtdb_value::tenant::TenantMember<'_>,
    ) -> Result<admin::Installation> {
        let caller = CallerScope::Pool { principal: creator.to_owned(), pool: self.pool.clone() };
        match self.api.create_installation(&caller, &request, member).await {
            Ok(Done::Created(created)) => installation(request, created),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }

    async fn delete_installation(&self, request: admin::DeleteInstallationRequest) -> Result<admin::ErasureProof> {
        let caller = CallerScope::Pool { principal: "deployment".into(), pool: self.pool.clone() };
        match self.api.delete_installation(&caller, &request).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.installation, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }
}

/// The `Installation` a create answers: the database it created, which is the request's id when it named one.
fn installation(request: admin::CreateInstallationRequest, created: proto::Created) -> Result<admin::Installation> {
    if request.database_id.as_deref().is_some_and(|id| id != created.database_id.as_ref()) {
        return Err(Anomaly::from_code(crate::errors::CREATED_DATABASE_ID, "The pool created another database than the id asked"));
    }
    let scope = created.scope.ok_or_else(|| Anomaly::from_code(crate::errors::CREATE_SCOPE, "The created installation has no serving scope"))?;
    let reference = scope.r#ref.ok_or_else(|| Anomaly::from_code(crate::errors::CREATE_SCOPE, "The created installation has no scope reference"))?;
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
        Reason::NameTaken(taken) => Anomaly::from_code(crate::errors::NAME_TAKEN, format!("{} binds another database", taken.name))
            .with_context("name", taken.name.clone().into()),
        Reason::KeyConflict(_) => Anomaly::from_code(crate::errors::RETRY_KEY_REUSED, "The database id was asked for another installation"),
        Reason::Gone(_) => Anomaly::from_code(crate::errors::INSTALLATION_GONE, "The installation, or the database its id names, no longer exists"),
        Reason::Unauthorized(_) => Anomaly::from_code(crate::errors::UNAUTHORIZED, "This node's authority does not cover the request"),
        Reason::Forbidden(_) => Anomaly::from_code(crate::errors::INSTALLATION_FORBIDDEN, "The database id is another installation's, or the installation is in a pool this node may not administer"),
        Reason::Unsupported(unsupported) => Anomaly::from_code(crate::errors::POOL_UNSUPPORTED, format!("The pool refused {}", unsupported.feature))
            .with_context("feature", unsupported.feature.clone().into()),
        Reason::LimitExceeded(limit) => Anomaly::from_code(crate::errors::LIMIT_EXCEEDED, format!("The pool refused limit {:?}", limit.kind())),
        Reason::InvalidRequest(_) => Anomaly::from_code(crate::errors::INVALID_REQUEST, "The pool refused an invalid request"),
        Reason::Busy(refusal) => busy(BusyKind::Busy).with_busy_code(refusal.code.clone()),
        Reason::SpanBusy(_) => busy(BusyKind::SpanBusy),
        Reason::StagingExhausted(_) => busy(BusyKind::StagingExhausted),
        Reason::ErasureBehind(_) => busy(BusyKind::ErasureBehind),
        Reason::EraseStagingHeld(_) => busy(BusyKind::EraseStagingHeld),
        Reason::ErasureFenced(_) => busy(BusyKind::ErasureFenced),
        _ => Anomaly::from_code(crate::errors::ADMIN_UNAVAILABLE, "The pool did not decide the request; retry"),
    }
}

/// The adapter refusal for an anomaly a lifecycle request raised, chosen by its kind.
pub fn refusal(error: &Anomaly) -> Reason {
    if let Some(reason) = anomaly_refusal(error) {
        return reason;
    }
    match error.category() {
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::InvalidRequest(Empty {}),
        AnomalyCategory::NotFound => crate::protocol::gone(proto::refusal::GoneCause::Unspecified),
        _ => unavailable(),
    }
}

pub fn unavailable() -> Reason {
    Reason::Unavailable(Empty {})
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
        .ok_or_else(|| Anomaly::from_code(crate::errors::CUSTODY_SEAL, "A node's exact seal does not decode"))?;
    Ok(Some(crate::protocol::seal_evidence::seal_evidence(&seal.genesis, seal.seal.as_ref(), proto::SealKind::Exact)))
}

pub fn suspension_receipt(
    suspension: rtdb_cell::head_access::SuspensionEvidence<'_>, pool: &str, cell: &str,
) -> Result<proto::SuspensionReceipt> {
    use proto::read_cut_evidence::{Anchor, Record};
    let sealed = custody_seal(suspension.sealed)?;
    let anchor = match (suspension.position, suspension.frame_digest) {
        (0, _) => Some(Anchor::Genesis(Empty {})),
        (_, Some(digest)) => Some(Anchor::Record(Record { frame_digest: Bytes::copy_from_slice(&digest) })),
        (_, None) => None,
    };
    let database_id = Bytes::copy_from_slice(&suspension.database);
    Ok(proto::SuspensionReceipt {
        scope: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: suspension.writer_epoch },
            pool,
            cell,
        )),
        retry_key: Bytes::copy_from_slice(suspension.retry_key),
        fence_cut: Some(proto::Cut { database_id, position: suspension.position, time_micros: suspension.time_micros }),
        fence_head_version: suspension.fence_head_version,
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { frame: None, frame_sealed: None, anchor: Some(anchor), sealed: sealed.clone(), certificate: None }),
        sealed,
    })
}

pub fn resumption_receipt(
    resume: rtdb_cell::head_access::ResumptionEvidence<'_>, successor_epoch: u64, pool: &str, cell: &str,
) -> Result<proto::ResumptionReceipt> {
    let database_id = Bytes::copy_from_slice(&resume.suspension.database);
    Ok(proto::ResumptionReceipt {
        suspension: Some(suspension_receipt(resume.suspension, pool, cell)?),
        successor: Some(proto::ServingScope::placed(
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: successor_epoch },
            pool,
            cell,
        )),
        retry_key: Bytes::copy_from_slice(resume.retry_key),
        resumed_cut: Some(proto::Cut { database_id, position: resume.position, time_micros: resume.time_micros }),
        sealed: custody_seal(resume.sealed)?,
    })
}
