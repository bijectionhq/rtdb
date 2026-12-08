mod hosted;

use hosted::LifecycleApi;

use std::sync::Arc;

use bytes::Bytes;
use prost::Message;
use rtdb_cell::control::RETRY_KEY_REUSED;
use rtdb_cell::decide::CLAIMED_ID_TAKEN;
use rtdb_cell::records::LEDGER_CLASS;
use rtdb_native_api::admin::v1 as admin;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_cell::lifecycle_directory::{Caller, CellLifecycle, Pool, serve::request_fingerprint};
use rtdb_effects::WallClock;
use rtdb_trust::{access::AccessVerb, trust_roots::AdmittedCapability};

use crate::protocol::{LifecycleBackend, Outcome as Reply, SuspensionRead, anomaly_refusal};
use crate::protocol::proto::{self, Empty};
use crate::protocol::proto::refusal::{NameTaken, Reason};

pub(crate) fn census_register(declaration: Option<&proto::CensusRegister>) -> Result<rtdb_format::census::CensusRegister> {
    use rtdb_format::census::{CensusCounter, CensusGroup, CensusRegister};
    use rtdb_value::id::TableRef;

    match declaration {
        Some(declaration) => {
            let groups = declaration.groups.iter().map(|group| {
                let invalid = |message: &str| Anomaly::incorrect("rtdb.census/register", message.to_owned());
                let table = group.table.as_ref().ok_or_else(|| invalid("A census group must name a table"))?;
                let selector = selector(group.selector.as_ref()).map_err(invalid)?;
                Ok(CensusGroup { name: group.name.clone(), table: TableRef::new(&table.schema, &table.name), selector })
            }).collect::<Result<_>>()?;
            let counters = declaration.counters.iter().map(|counter| {
                let table = counter.table.as_ref().ok_or_else(|| {
                    Anomaly::incorrect("rtdb.census/register", "A census counter must name a table")
                })?;
                Ok(CensusCounter {
                    name: counter.name.clone(), table: TableRef::new(&table.schema, &table.name),
                    key: counter.key.to_vec(), field: counter.field.clone(),
                })
            }).collect::<Result<_>>()?;
            CensusRegister::with_counters(declaration.version, groups, counters)
        }
        None => Ok(CensusRegister::ungrouped()),
    }
}

/// The fork filter wire entries carry, in canonical sorted order: each a table, a selector and an optional id range.
pub(crate) fn fork_filter(entries: &[proto::ForkFilterEntry]) -> Result<rtdb_history::lineage::ForkFilter> {
    use rtdb_history::lineage::{ForkFilter, ForkFilterEntry, ForkIdRange};
    use rtdb_value::id::TableRef;

    let invalid = |message: &str| Anomaly::incorrect("rtdb/fork-range", message.to_owned());
    let entries = entries.iter().map(|entry| {
        let table = entry.table.as_ref().ok_or_else(|| invalid("A fork filter entry must name a table"))?;
        let selector = selector(entry.selector.as_ref()).map_err(invalid)?;
        let ids = entry.ids.as_ref()
            .map(|ids| ForkIdRange::new(ids.start.to_vec(), ids.end.as_ref().map(|end| end.to_vec())))
            .transpose()?;
        ForkFilterEntry::new(TableRef::new(&table.schema, &table.name), selector, ids)
    }).collect::<Result<Vec<_>>>()?;
    ForkFilter::new(entries)
}

/// The typed selector a wire selector carries, refusing an absent kind and a place named twice.
pub(crate) fn selector(selector: Option<&proto::Selector>) -> std::result::Result<rtdb_format::place::Selector, &'static str> {
    use proto::selector::Kind;
    use rtdb_format::place::{MAX_SELECTOR_PLACES, Selector};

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
enum Verb { Create, Drop, Fork, DiscardFork, Attach, Restore, BindSource, UnbindSource, SealTerminal, Suspend, ReadSuspension, Resume, DeleteDeployment }

/// One lifecycle request, as the retry record identifies it.
#[derive(Clone, Debug, PartialEq)]
enum Request {
    Create(proto::CreateRequest),
    Drop(proto::DropRequest),
    Fork(proto::ForkRequest),
    DiscardFork(proto::ForkRequest),
    Attach(proto::AttachRequest),
    Restore(proto::RestoreRequest),
    BindSource(proto::BindSourceRequest),
    UnbindSource(proto::UnbindSourceRequest),
    SealTerminal(proto::SealTerminalRequest),
    Suspend(proto::SuspendRequest),
    ReadSuspension(proto::ReadSuspensionRequest),
    Resume(proto::ResumeRequest),
}

/// What a lifecycle request did.
#[derive(Clone, Debug, PartialEq)]
enum Done {
    Created(proto::Created),
    Dropped(proto::Dropped),
    Forked(proto::Forked),
    ForkDiscarded(proto::ForkDiscarded),
    Restored(proto::RestoreDone),
    SourceBound(proto::SourceBound),
    SourceUnbound(proto::SourceUnbound),
    TerminalSealed(proto::TerminalSealed),
    Suspended(proto::SuspensionReceipt),
    /// A suspension read: the receipt or the placed scope as asked.
    SuspensionRead(SuspensionRead),
    Resumed(proto::ResumptionReceipt),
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
            Self::BindSource(_) => Verb::BindSource,
            Self::UnbindSource(_) => Verb::UnbindSource,
            Self::SealTerminal(_) => Verb::SealTerminal,
            Self::Suspend(_) => Verb::Suspend,
            Self::ReadSuspension(_) => Verb::ReadSuspension,
            Self::Resume(_) => Verb::Resume,
        }
    }

    fn retry_key(&self) -> &[u8] {
        match self {
            Self::Create(request) => &request.retry_key,
            Self::Drop(request) => &request.retry_key,
            Self::Fork(request) | Self::DiscardFork(request) => &request.retry_key,
            Self::Attach(request) => &request.fork_retry_key,
            Self::Restore(request) => &request.retry_key,
            Self::BindSource(request) => &request.retry_key,
            Self::UnbindSource(request) => &request.retry_key,
            Self::SealTerminal(request) => &request.retry_key,
            Self::Suspend(request) => &request.retry_key,
            Self::ReadSuspension(_) => &[],
            Self::Resume(request) => &request.retry_key,
        }
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Create(request) => request.encode_to_vec(),
            Self::Drop(request) => request.encode_to_vec(),
            Self::Fork(request) | Self::DiscardFork(request) => request.encode_to_vec(),
            Self::Attach(request) => request.encode_to_vec(),
            Self::Restore(request) => request.encode_to_vec(),
            Self::BindSource(request) => request.encode_to_vec(),
            Self::UnbindSource(request) => request.encode_to_vec(),
            Self::SealTerminal(request) => request.encode_to_vec(),
            Self::Suspend(request) => request.encode_to_vec(),
            Self::ReadSuspension(request) => request.encode_to_vec(),
            Self::Resume(request) => request.encode_to_vec(),
        }
    }

    fn digest(&self) -> String {
        if let Self::DiscardFork(fork) = self { return Self::Fork(fork.clone()).digest(); }
        let mut keyless = self.clone();
        match &mut keyless {
            Self::Create(request) => request.retry_key = Bytes::new(),
            Self::Drop(request) => request.retry_key = Bytes::new(),
            Self::Fork(request) | Self::DiscardFork(request) => {
                request.retry_key = Bytes::new();
                request.mode = proto::LifecycleMode::Order.into();
            }
            Self::Attach(request) => request.fork_retry_key = Bytes::new(),
            Self::Restore(request) => request.retry_key = Bytes::new(),
            Self::BindSource(request) => request.retry_key = Bytes::new(),
            Self::UnbindSource(request) => request.retry_key = Bytes::new(),
            Self::SealTerminal(request) => {
                request.retry_key = Bytes::new();
                request.mode = proto::LifecycleMode::Order.into();
            }
            Self::Suspend(request) => request.retry_key = Bytes::new(),
            Self::ReadSuspension(_) => {}
            Self::Resume(request) => request.retry_key = Bytes::new(),
        }
        request_fingerprint(&format!("{:?}", self.verb()), &keyless.encode())
    }
}

/// What admitted a lifecycle caller.
enum LifecycleAuthority {
    /// A named account: every verb, as the pool's grants decide.
    Account,
    /// A chain under the pool's assignment root with pool coverage: Recover admits Create, Fork and Restore, and Shape
    /// admits Fork and the terminal seal that splits a range. Every other verb is refused.
    Assigned { capability: AdmittedCapability, wall: Arc<dyn WallClock> },
}

impl LifecycleAuthority {
    fn admit(&self, verb: Verb) -> Reply<()> {
        let Self::Assigned { capability, wall } = self else { return Ok(()) };
        let needed = match verb {
            Verb::Create => AccessVerb::Create,
            Verb::Fork | Verb::DiscardFork | Verb::Attach => AccessVerb::Fork,
            Verb::Restore => AccessVerb::Restore,
            Verb::SealTerminal => AccessVerb::Split,
            Verb::Drop | Verb::BindSource | Verb::UnbindSource | Verb::Suspend | Verb::ReadSuspension | Verb::Resume
            | Verb::DeleteDeployment => return Err(Reason::Forbidden(Empty {})),
        };
        match capability.admits_lifecycle(needed, wall.now()) {
            Ok(true) => Ok(()),
            Ok(false) | Err(_) => Err(Reason::Forbidden(Empty {})),
        }
    }
}

/// The principal an assigned chain's lifecycle requests and retry keys are recorded under: its subject key.
fn assigned_principal(capability: &AdmittedCapability) -> String {
    let key: String = capability.subject_key().iter().map(|byte| format!("{byte:02x}")).collect();
    format!("assigned:{key}")
}

struct BoundLifecycle {
    api: Arc<LifecycleApi>,
    caller: Caller,
    principal: String,
    authority: LifecycleAuthority,
}

impl BoundLifecycle {
    fn new(api: Arc<LifecycleApi>, caller: Caller, principal: String, authority: LifecycleAuthority) -> Self {
        Self { api, caller, principal, authority }
    }

    async fn run(&self, request: Request) -> Reply<Done> {
        self.authority.admit(request.verb())?;
        self.api.dispatch(&self.caller, &self.principal, request).await
    }
}

#[async_trait::async_trait]
impl LifecycleBackend for BoundLifecycle {
    async fn create(&self, request: proto::CreateRequest) -> Reply<proto::Created> {
        match self.run(Request::Create(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn drop_database(&self, request: proto::DropRequest) -> Reply<proto::Dropped> {
        match self.run(Request::Drop(request)).await? {
            Done::Dropped(dropped) => Ok(dropped),
            _ => Err(unavailable()),
        }
    }

    async fn fork(&self, request: proto::ForkRequest) -> Reply<proto::Forked> {
        match self.run(Request::Fork(request)).await? {
            Done::Forked(forked) => Ok(forked),
            _ => Err(unavailable()),
        }
    }

    async fn discard_fork(&self, request: proto::ForkRequest) -> Reply<proto::ForkDiscarded> {
        match self.run(Request::DiscardFork(request)).await? {
            Done::ForkDiscarded(discarded) => Ok(discarded),
            _ => Err(unavailable()),
        }
    }

    async fn attach(&self, request: proto::AttachRequest) -> Reply<proto::Created> {
        match self.run(Request::Attach(request)).await? {
            Done::Created(created) => Ok(created),
            _ => Err(unavailable()),
        }
    }

    async fn restore(&self, request: proto::RestoreRequest) -> Reply<proto::RestoreDone> {
        match self.run(Request::Restore(request)).await? {
            Done::Restored(done) => Ok(done),
            _ => Err(unavailable()),
        }
    }

    async fn bind_source(&self, request: proto::BindSourceRequest) -> Reply<proto::SourceBound> {
        match self.run(Request::BindSource(request)).await? {
            Done::SourceBound(bound) => Ok(bound),
            _ => Err(unavailable()),
        }
    }

    async fn unbind_source(&self, request: proto::UnbindSourceRequest) -> Reply<proto::SourceUnbound> {
        match self.run(Request::UnbindSource(request)).await? {
            Done::SourceUnbound(unbound) => Ok(unbound),
            _ => Err(unavailable()),
        }
    }

    async fn seal_terminal(&self, request: proto::SealTerminalRequest) -> Reply<proto::TerminalSealed> {
        match self.run(Request::SealTerminal(request)).await? {
            Done::TerminalSealed(sealed) => Ok(sealed),
            _ => Err(unavailable()),
        }
    }

    async fn suspend(&self, request: proto::SuspendRequest) -> Reply<proto::SuspensionReceipt> {
        match self.run(Request::Suspend(request)).await? {
            Done::Suspended(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }

    async fn read_suspension(&self, request: proto::ReadSuspensionRequest) -> Reply<SuspensionRead> {
        match self.run(Request::ReadSuspension(request)).await? {
            Done::SuspensionRead(read) => Ok(read),
            _ => Err(unavailable()),
        }
    }

    async fn resume(&self, request: proto::ResumeRequest) -> Reply<proto::ResumptionReceipt> {
        match self.run(Request::Resume(request)).await? {
            Done::Resumed(receipt) => Ok(receipt),
            _ => Err(unavailable()),
        }
    }
}

/// Binds authenticated Flight callers to the lifecycle API of this node's pool.
pub struct PoolLifecycle {
    api: Arc<LifecycleApi>,
    pool: Pool,
    wall: Arc<dyn WallClock>,
}

impl PoolLifecycle {
    pub fn new(cell: Arc<CellLifecycle>, pool: Pool, wall: Arc<dyn WallClock>) -> Self {
        Self { api: LifecycleApi::new(cell), pool, wall }
    }
}

impl std::fmt::Debug for PoolLifecycle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PoolLifecycle").field("pool", &self.pool).finish_non_exhaustive()
    }
}

impl crate::AdapterLifecycleRoute for PoolLifecycle {
    fn bind(&self, principal: &rtdb_auth::Principal) -> Option<Box<dyn LifecycleBackend>> {
        let caller = Caller::Pool(self.pool.clone());
        // An assigned chain admits only the lifecycle verbs its access does, whoever bears it.
        if let Some(capability) = principal.capability().filter(|capability| capability.access().is_some()) {
            if capability.pool().as_str() != self.pool.as_str() {
                return None;
            }
            let name = assigned_principal(capability);
            let authority = LifecycleAuthority::Assigned { capability: capability.clone(), wall: Arc::clone(&self.wall) };
            return Some(Box::new(BoundLifecycle::new(Arc::clone(&self.api), caller, name, authority)));
        }
        let user = principal.user_id().filter(|user| !user.is_empty())?;
        Some(Box::new(BoundLifecycle::new(Arc::clone(&self.api), caller, user.to_owned(), LifecycleAuthority::Account)))
    }
}

#[async_trait::async_trait]
impl rtdb_native_api::deployment::DeploymentLifecycle for PoolLifecycle {
    async fn create_deployment(&self, request: admin::CreateDeploymentRequest) -> Result<admin::Deployment> {
        match self.api.create_deployment(&Caller::Pool(self.pool.clone()), &request).await {
            Ok(Done::Created(created)) => deployment(request, created),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }

    async fn delete_deployment(&self, request: admin::DeleteDeploymentRequest) -> Result<admin::ErasureProof> {
        match self.api.delete_deployment(&Caller::Pool(self.pool.clone()), &request).await {
            Ok(Done::Dropped(dropped)) => Ok(erasure_proof(request.deployment, &dropped)),
            Ok(_) => Err(admin_refusal(&unavailable())),
            Err(reason) => Err(admin_refusal(&reason)),
        }
    }
}

/// The `Deployment` a create answers: the database it created, which is the request's id when it named one.
fn deployment(request: admin::CreateDeploymentRequest, created: proto::Created) -> Result<admin::Deployment> {
    if request.database_id.as_deref().is_some_and(|id| id != created.database_id.as_ref()) {
        return Err(Anomaly::fault("rtdb.multi/database-id", "The pool created another database than the id asked"));
    }
    let scope = created.scope.ok_or_else(|| Anomaly::fault("rtdb.multi/create-scope", "The created deployment has no serving scope"))?;
    let reference = scope.r#ref.ok_or_else(|| Anomaly::fault("rtdb.multi/create-scope", "The created deployment has no scope reference"))?;
    Ok(admin::Deployment {
        deployment: request.deployment, basis: None, database_id: created.database_id.to_vec(),
        scope: Some(admin::ServingScope {
            r#ref: Some(admin::ScopeRef { database_id: reference.database_id.to_vec(), writer_epoch: reference.writer_epoch }),
            pool: scope.pool, cell: scope.cell,
        }),
    })
}

/// The `ErasureProof` a delete answers: the recorded `Dropped`, encoded, and its deadline.
fn erasure_proof(deployment: String, dropped: &proto::Dropped) -> admin::ErasureProof {
    admin::ErasureProof { deployment, proof: dropped.encode_to_vec(), unreadable_by_micros: dropped.unreadable_by_micros }
}

/// The anomaly an admin call answers for the control process's refusal.
fn admin_refusal(reason: &Reason) -> Anomaly {
    match reason {
        Reason::NameTaken(taken) => Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken", format!("{} binds another database", taken.name))
            .with_context("name", taken.name.clone().into()),
        Reason::KeyConflict(_) => Anomaly::new(AnomalyCategory::Conflict, RETRY_KEY_REUSED, "The database id was asked for another deployment"),
        Reason::Gone(_) => Anomaly::new(AnomalyCategory::NotFound, "rtdb.multi/deployment-gone", "The deployment, or the database its id names, no longer exists"),
        Reason::Forbidden(_) => Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/deployment-forbidden", "The database id is another deployment's, or the deployment is in a pool this node may not administer"),
        Reason::Unsupported(unsupported) => Anomaly::incorrect(unsupported.feature.clone(), format!("The pool refused {}", unsupported.feature)),
        Reason::LimitExceeded(limit) => Anomaly::incorrect("rtdb.multi/limit-exceeded", format!("The pool refused limit {:?}", limit.kind())),
        Reason::InvalidRequest(_) => Anomaly::incorrect("rtdb.multi/invalid-request", "The pool refused an invalid request"),
        _ => Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/admin-unavailable", "The pool did not decide the request; retry"),
    }
}

/// The adapter refusal for an anomaly a lifecycle request raised.
pub fn refusal(error: &Anomaly) -> Reason {
    if error.code == RETRY_KEY_REUSED { return Reason::KeyConflict(Empty {}); }
    // A node's refusal reaches the control process by its code alone.
    if error.code == "rtdb.multi/fork-evidence" {
        return Reason::InvalidRequest(Empty {});
    }
    if error.code == CLAIMED_ID_TAKEN { return Reason::Forbidden(Empty {}); }
    if error.code == LEDGER_CLASS { return Reason::LedgerClass(Empty {}); }
    if let Some(reason) = anomaly_refusal(error) { return reason; }
    if error.code == "rtdb/name-taken" {
        let name = error.context.get("name").and_then(|name| name.as_str()).unwrap_or_default().to_owned();
        return Reason::NameTaken(NameTaken { name });
    }
    match error.category() {
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::InvalidRequest(Empty {}),
        _ => unavailable(),
    }
}

fn fork_evidence<'a>(cut: Option<&'a proto::Cut>, evidence: Option<&proto::SealEvidence>) -> Result<(&'a proto::Cut, Vec<u8>)> {
    use crate::protocol::seal_evidence;
    let invalid = || Anomaly::incorrect("rtdb.multi/fork-evidence", "A fork requires an exact parent cut and an Exact seal with inline genesis");
    let cut = cut.filter(|cut| cut.position > 0 && cut.time_micros.is_some()).ok_or_else(invalid)?;
    let evidence = evidence.filter(|evidence| evidence.kind == proto::SealKind::Exact as i32).ok_or_else(invalid)?;
    let (genesis, seal) = seal_evidence::decode(evidence, None).map_err(|_| invalid())?;
    let seal = seal.ok_or_else(invalid)?;
    let verified = rtdb_log::writer_seal::VerifiedSeal::verify(&genesis, &seal).map_err(|_| invalid())?;
    if !verified.holds(logkeeper_contract::Lsn(cut.position)) { return Err(invalid()); }
    let bytes = rtdb_log::writer_seal::WriterSeal { genesis, seal: Some(seal) }.bytes().ok_or_else(invalid)?;
    Ok((cut, bytes))
}

pub fn unavailable() -> Reason { Reason::Unavailable(Empty {}) }

#[cfg(test)]
pub(super) fn placed_ref(scope: Option<&proto::ServingScope>) -> Option<&proto::ScopeRef> {
    scope.filter(|scope| !scope.pool.is_empty() && !scope.cell.is_empty())
        .and_then(|scope| scope.r#ref.as_ref())
        .filter(|reference| reference.database_id.len() == 16)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_digest_ignores_the_retry_key_and_sees_every_field() {
        let request = |key: u8, name: &str| Request::Create(proto::CreateRequest {
            name: name.into(), retry_key: Bytes::from(vec![key; 16]), ..Default::default()
        });
        assert_eq!(request(1, "a").digest(), request(2, "a").digest());
        assert_ne!(request(1, "a").digest(), request(1, "b").digest());
    }
}

pub fn custody_seal(sealed: Option<&[u8]>) -> Result<Option<proto::SealEvidence>> {
    let Some(sealed) = sealed else { return Ok(None) };
    let seal = rtdb_log::writer_seal::WriterSeal::decode(sealed)
        .ok_or_else(|| Anomaly::fault("rtdb.multi/custody-seal", "A node's exact seal does not decode"))?;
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
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: suspension.writer_epoch }, pool, cell,
        )),
        retry_key: Bytes::copy_from_slice(suspension.retry_key),
        fence_cut: Some(proto::Cut { database_id, position: suspension.position, time_micros: suspension.time_micros }),
        fence_head_version: suspension.fence_head_version,
        cut_evidence: anchor.map(|anchor| proto::ReadCutEvidence { anchor: Some(anchor), sealed: sealed.clone() }),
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
            proto::ScopeRef { database_id: database_id.clone(), writer_epoch: successor_epoch }, pool, cell,
        )),
        retry_key: Bytes::copy_from_slice(resume.retry_key),
        resumed_cut: Some(proto::Cut { database_id, position: resume.position, time_micros: resume.time_micros }),
        sealed: custody_seal(resume.sealed)?,
    })
}
