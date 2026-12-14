//! `rtdb control`: the cell's control process (Pass C §1.3, §3.2).
//!
//! Hosts [`LifecycleDesk`] over [`ControlDispatcher`] (implementing [`ActDispatcher`] over the
//! cell peer protocol) and answers the operator admin API (`peer::Request::Admin`).
//! Fence recovery enumerates the cell's head registers; acting nodes hold the authority to seal and read the logs.

mod balancer;
mod copy_export;
mod framed;
mod fence_recovery;
pub(crate) use copy_export::CopyAttachPermit;
use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt, stream};
use rtdb_effects::{WallClock, WallTime};
use rtdb_format::census::CensusRegister;
use rtdb_identity::{Certified, network_caps::{CellChannel, ControlOperator}};
use rtdb_store::register::{Cell, Db, Domain, NodeId, Pool};
use rtdb_tx::founder_authority::{FounderAuthority, StaleWorkBound};
use rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result}};
use rtdb_domain::{names::CellName, tenant::{TenantMember, TenantSelector, TenantSelectors}};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::admin::{Reply, Request};
use crate::decide::{LossEvidence, check_window};
use rtdb_cell_records::extension::unsupported;
use rtdb_cell_membership::dispatch::DispatchBudget;
use crate::lifecycle::dispatch_unavailable;
use crate::lifecycle::desk::{
    ActDispatcher, AllowAuthorized, CallerScope, DropScope, FounderProvision, GenesisDatabase, IdClaim, LifecycleAct, LifecycleDesk,
    LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest, LifecycleRequest, PoolRetirement,
};
use rtdb_cell_membership::membership::{ControlQuery, ControlRank, DispatchResolution, Membership, WriterPeer};
use rtdb_cell_records::name::DatabaseName;
use crate::peer::{self, Answer, Dialer, Handler};
use rtdb_cell_membership::pool_envelope::{PlacementCapacity, placement_pool};
use rtdb_cell_records::pool_class::PoolClass;
use rtdb_cell_records::standing::ReceiptKey;
use rtdb_cell_records::records::{
    ControlFamily, ControlRecords, DatabaseClass, DropOrigin, FounderRaise, HistoryPolicy,
    JournalReply, JournalRequest, LifecycleOutcome, NameRecord, NamedRecord, Provisioned, QuarantineBound, QuarantineRecord, QuarantineStatus,
    ReceiptBirth, ReceiptBirthOwner, RetryId, RouteAppender, RouteAppends,
    ScopeRef, ServingScope,
};
use rtdb_cell_due::due_store::DueStore;
use rtdb_cell_records::registers::Registers;
use rtdb_cell_records::timing::ACT_TIMEOUT;
use rtdb_cell_membership::routing::{CellRouter, RouteControl};
use rtdb_cell_records::standing::Standing;

/// How many ranked candidates one act tries when they refuse or are unreachable.
const CANDIDATES: usize = 3;
const ROOT_NOTIFIERS: usize = 32;
const ROOT_NOTIFY_TIMEOUT: Duration = Duration::from_secs(1);
/// How long the control process caches routes and rings.
const EDGE_TTL: Duration = Duration::from_secs(5);
/// Maximum clock skew tolerated on receipt timestamps.
const MAX_FUTURE_SKEW_MILLIS: i64 = 60_000;



#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedCreate<A = rtdb_domain::tenant::TenantSelectors> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custody_edep: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_work_bound_micros: Option<u64>,
    pub ordering: rtdb_typed::reservation::DatabaseOrdering,
    pub pool_class: PoolClass,
    pub name: DatabaseName,
    pub database: Db,
    pub history_window: Option<Duration>,
    pub class: DatabaseClass,
    pub census: CensusRegister,
    pub audience: A,
    /// The birth's explicit Erase and Export extensions, each naming a stable assigned key of the final audience.
    #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
    pub ceilings: rtdb_domain::tenant::ExplicitCeilings,
    pub feed_key: Vec<u8>,
}

impl<A> PlacedCreate<A> {
    pub fn map_audience<B>(self, admit: impl FnOnce(A) -> Result<B>) -> Result<PlacedCreate<B>> {
        let Self { custody_edep, stale_work_bound_micros, ordering, pool_class, name, database, history_window, class, census, audience, ceilings, feed_key } = self;
        Ok(PlacedCreate {
            custody_edep, stale_work_bound_micros, ordering, pool_class, name, database, history_window, class, census,
            audience: admit(audience)?, ceilings, feed_key,
        })
    }
}

#[async_trait]
pub trait BirthPlacement: Send + Sync {
    async fn create(&self, order: &ReceiptKey, request: PlacedCreate) -> Result<LifecycleOutcome>;
    async fn create_installation(&self, order: &ReceiptKey, request: InstallationCreate) -> Result<LifecycleOutcome>;
    async fn attach(&self, request: PlacedAttach) -> Result<LifecycleOutcome>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstallationCreate {
    pub name: DatabaseName,
    pub database: Db,
    pub actor: TenantSelector,
}

impl InstallationCreate {
    /// Admits the exact founder request carried by an already authenticated installation placement port.
    pub async fn admit(self, desk: &LifecycleDesk, pool: Pool, order: &ReceiptKey, now: i64) -> Result<LifecycleOutcome> {
        if self.database.0.is_nil() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DATABASE_ID, "An installation needs a nonzero database ID"));
        }
        let principal = rtdb_trust::actor::installation_principal(&self.actor);
        if matches!(self.actor, TenantSelector::CapabilityKey { .. }) || order.principal != principal {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The installation authority is unavailable"));
        }
        let records = desk.records();
        let cell = desk.cell();
        records.require_current_actor(cell, &self.actor).await?;
        let audience = TenantSelectors::provision(self.actor.clone(), None)?;
        let caller = CallerScope::Pool { principal, pool: pool.clone() };
        let request = LifecycleRequest::Create {
            founder: FounderProvision::Declare { stale_work_bound_micros: None },
            name: self.name,
            pool,
            history_window: None,
            planned: self.database,
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            custody_edep: None,
            audience,
            // An installation's audience is its proved account, which takes Erase and Export from configured grants.
            ceilings: rtdb_domain::tenant::ExplicitCeilings::NONE,
        };
        let outcome = desk.admit(&caller, order, now, request).await;
        records.require_current_actor(cell, &self.actor).await.map_err(Anomaly::with_prior_use_unknown)?;
        outcome
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedAttach {
    pub child: Db,
    pub name: Option<DatabaseName>,
    pub reservation: ReceiptKey,
    pub audience: PlacedAttachAudience,
    /// The extensions this Attach declares: a fresh audience carries only these, and inherited history keeps its
    /// source's, which a declaration may restate but never widen.
    #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
    pub ceilings: rtdb_domain::tenant::ExplicitCeilings,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacedAttachAudience {
    Inherited(TenantSelectors),
    Fresh { audience: TenantSelectors, proof: CopyExportProof },
}

/// A live certified ingress conveys verification inputs. Control verifies the chain under the source's roots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyExportProof {
    pub actor: TenantSelector,
    pub subject_key: [u8; 32],
    pub signed_chain: Vec<u8>,
}

/// One framed Admin request admitted by [`rtdb_trust::operator::authorize`] for the operator its channel proved.
/// The desk caller, generated receipts and the audit all use the permit's stable actor.
struct FramedOperator {
    permit: rtdb_trust::operator::Permit,
    caller: CallerScope,
}

struct FramedAdminRelease(rtdb_cell_membership::peer_protocol::PreparedFrame<'static>);

impl FramedAdminRelease {
    async fn write(self, channel: &mut CellChannel) -> Result<()> {
        self.0.write(channel).await
    }
}

impl FramedOperator {
    fn admit(permit: rtdb_trust::operator::Permit) -> Self {
        let caller = CallerScope::Control { principal: permit.actor().principal() };
        Self { permit, caller }
    }

    fn receipt_key(&self, now: WallTime) -> Result<(i64, ReceiptKey)> {
        self.permit.require_live(now)?;
        let now = now.as_millis();
        Ok((now, ReceiptKey {
            issued_at_millis: now, principal: self.caller.principal().to_owned(), key: Uuid::new_v4().to_string(),
        }))
    }

    fn audience(&self, additional: Option<TenantSelectors>) -> Result<TenantSelectors> {
        let actor = self.permit.actor();
        let creator = TenantSelector::CapabilityKey { cell: actor.cell().clone(), key_digest: actor.proved_key() };
        TenantSelectors::provision(creator, additional)
    }
}

/// Peer-protocol [`ActDispatcher`] sending `LifecycleAct` and `LifecycleRead` to pool nodes.
struct ControlDispatcher {
    edge: Arc<CellRouter>,
    dialer: Dialer,
    registers: DueStore,
    heads: Arc<rtdb_log::scoped_head::HeadCensus>,
}

#[async_trait]
impl ActDispatcher for ControlDispatcher {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, budget: DispatchBudget) -> Result<LifecycleOutcome> {
        let db = act.db().ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::CONTROL_POOL, "This act stays on the control desk"))?;
        let key = db.to_string();
        let targets = self.targets(pool, &key, budget).await;
        if targets.is_empty() {
            return Err(dispatch_unavailable());
        }
        if let LifecycleAct::Create { name, access, claim, .. } = &act {
            let control = self.dialer.identity();
            let cell = Cell::new(control.scope().cell.as_str());
            let records = self.registers.control_records();
            let named = records.named(&cell, db).await?.map(|record| record.value);
            if named.as_ref().is_some_and(NamedRecord::inherits_founder) {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "A family member cannot be commissioned as a founder"));
            }
            let bound_micros = match claim {
                IdClaim::Genesis => {
                    let declaration = GenesisDatabase::require_pending(&records, &cell, pool, name, db, access).await?;
                    if named.as_ref().is_some_and(|birth| !GenesisDatabase::matches_birth(name, access, birth)) {
                        return Err(declaration.conflict());
                    }
                    declaration.stale_work_bound_micros
                }
                IdClaim::First | IdClaim::Again => {
                    let provision = named.and_then(|birth| birth.provisioned).filter(|birth| &birth.pool == pool)
                        .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN,
                            "Create requires the founder's exact birth reservation in its commissioning pool"))?;
                    provision.stale_work_bound_micros
                }
            };
            let initial_bound = match bound_micros {
                Some(micros) => StaleWorkBound::Declared(micros),
                None => StaleWorkBound::Undeclared,
            };
            match records.open_founder_birth(&cell, db, pool).await {
                Ok(_) => {}
                Err(error) if error.is(&Kind::NotFound(NotFoundKind::FounderUndeclared)) => {
                    if records.read_route(&cell, db).await?.is_some() {
                        records.open_founder_birth(&cell, db, pool).await?;
                    } else {
                        let reference = logkeeper_contract::DbRef {
                            cell: logkeeper_contract::CellId::new(cell.as_str())
                                .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION, "Invalid keeper cell"))?,
                            pool: records.log_pool(pool).await?,
                            db: logkeeper_contract::DbId(db.0.as_u128()),
                        };
                        match self.heads.read(&reference).await {
                            Err(logkeeper_contract::Refusal::NotFound) => {
                                records.create_founder_authority(&cell, db, pool, initial_bound, control).await?;
                            }
                            Ok(_) => {
                                records.open_founder_birth(&cell, db, pool).await?;
                            }
                            Err(error) => return Err(rtdb_log::log_error(error)),
                        }
                    }
                }
                Err(error) => return Err(error),
            }
        }
        let request = peer::Request::Act(act);
        let mut failure = None;
        for target in targets.into_iter().take(CANDIDATES) {
            if budget.expired() { return Err(dispatch_unavailable()); }
            let answer = match self.request_target(&target, &request, budget).await {
                Ok(answer) => answer,
                Err(error) if error.prior_use_unknown() => return Err(error),
                Err(error) => {
                    failure = Some(error);
                    continue;
                }
            };
            match answer {
                Answer::Acted(outcome) => return Ok(outcome),
                Answer::Refused(refusal) => match refusal.retry() {
                    rtdb_value::error::Retry::Never | rtdb_value::error::Retry::ResolveFirst => return Err(refusal),
                    rtdb_value::error::Retry::Now => failure = Some(refusal),
                    rtdb_value::error::Retry::Later => {
                        if let Some(delay) = refusal.retry_after()
                            && !budget.retry_after(delay).await
                        {
                            return Err(dispatch_unavailable());
                        }
                        failure = Some(refusal);
                    }
                },
                _ => {
                    failure = Some(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "A node answered a lifecycle act with something else"));
                }
            }
        }
        Err(failure.filter(|_| !budget.expired()).unwrap_or_else(dispatch_unavailable))
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead, budget: DispatchBudget) -> Result<LifecycleReadAnswer> {
        let key = read.db().map(ToString::to_string).unwrap_or_default();
        let request = peer::Request::Read(read);
        let mut failure = None;
        for target in self.targets(pool, &key, budget).await.into_iter().take(CANDIDATES) {
            if budget.expired() { return Err(dispatch_unavailable()); }
            match self.request_target(&target, &request, budget).await {
                Ok(Answer::Read(answer)) => return Ok(answer),
                Ok(Answer::Refused(refusal)) if matches!(refusal.retry(), rtdb_value::error::Retry::Never) => {
                    return Err(refusal);
                }
                Ok(Answer::Refused(refusal)) => failure = Some(refusal),
                Ok(_) => {
                    failure = Some(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "A node answered a lifecycle read with something else"));
                }
                Err(error) => failure = Some(error),
            }
        }
        Err(failure.filter(|_| !budget.expired()).unwrap_or_else(dispatch_unavailable))
    }
}

impl ControlDispatcher {
    async fn request_target(&self, target: &WriterPeer, request: &peer::Request, budget: DispatchBudget) -> Result<Answer> {
        match self.dialer.request_writer_peer(target, request, budget).await {
            Err(error) if error.code == rtdb_net::errors::DIAL_FAILED && !error.prior_use_unknown() => {
                // The exchange has not started. A running member can have republished its address
                // since the ranked view was read, so try its new authenticated address once.
                match self.edge.changed_dispatch_address(target, budget).await? {
                    Some(current) => self.dialer.request_writer_peer(&current, request, budget).await,
                    None => Err(error),
                }
            },
            settled => settled,
        }
    }

    async fn targets(&self, pool: &Pool, key: &str, budget: DispatchBudget) -> Vec<WriterPeer> {
        match self.edge.resolve_dispatch(pool, key, budget).await {
            DispatchResolution::Live(targets) => targets,
            DispatchResolution::NoEligibleMember | DispatchResolution::Unknown => Vec::new(),
        }
    }
}

/// A pool's passive forwarding port to the control lifecycle desk.
pub struct ControlLifecycleClient {
    records: ControlRecords,
    dialer: Dialer,
    wall: Arc<dyn WallClock>,
}

impl ControlLifecycleClient {
    pub fn new(records: ControlRecords, dialer: Dialer, wall: Arc<dyn WallClock>) -> Self {
        Self { records, dialer, wall }
    }

    pub async fn rotate_grant_root(
        &self, rotation: rtdb_trust::rotation::Rotation,
    ) -> Result<u64> {
        if rotation.statement(&self.dialer.identity().scope().cell).is_none() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::FRAME_SIZE, "Invalid grant root rotation statement"));
        }
        if !rotation.has_bounded_signatures() {
            return Err(Anomaly::from_code(
                rtdb_trust::errors::ROOT_ROTATION_SIGNATURES, "Invalid grant root rotation signature count or size",
            ));
        }
        let key = rotation.root_id.as_str().to_owned();
        match self.ask(&key, peer::Request::RotateGrantRoot(rotation)).await? {
            Answer::GrantRootRotated(rotated) => Ok(rotated),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    pub async fn retire(
        &self, pool: Pool, mode: PoolRetirement, retry_key: Vec<u8>, chain: Vec<u8>, proved_key: rtdb_crypto::KeyDigest,
    ) -> Result<LifecycleOutcome> {
        let request = peer::Request::RetirePool { pool: pool.clone(), mode, retry_key, chain, proved_key };
        match self.ask(pool.as_str(), request).await? {
            Answer::Acted(outcome @ (LifecycleOutcome::PoolRetired { .. } | LifecycleOutcome::PoolDraining { .. })) => {
                match &outcome {
                    LifecycleOutcome::PoolRetired { pool: returned, .. } if *returned == pool => Ok(outcome),
                    LifecycleOutcome::PoolDraining { pool: returned, .. } if *returned == pool && mode == PoolRetirement::BeginDrain => {
                        Ok(outcome)
                    }
                    _ => Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "Control returned another pool retirement")),
                }
            }
            other => Err(unexpected_control_answer(&other)),
        }
    }

    pub async fn original_receipt_birth(&self, actor: TenantMember<'_>, issued_key: &[u8]) -> Result<Option<ReceiptBirth>> {
        let (key, owner) = self.receipt_birth_owner(actor, issued_key)?;
        match self.ask(key.as_str(), peer::Request::ReadReceiptBirth(owner)).await.map_err(Anomaly::with_prior_use_unknown)? {
            Answer::ReceiptBirth(birth) => Ok(birth),
            other => Err(unexpected_control_answer(&other).with_prior_use_unknown()),
        }
    }

    pub async fn bind_original_receipt_birth(
        &self, actor: TenantMember<'_>, issued_key: &[u8], birth: ReceiptBirth,
    ) -> Result<ReceiptBirth> {
        let (key, owner) = self.receipt_birth_owner(actor, issued_key)?;
        match self.ask(key.as_str(), peer::Request::BindReceiptBirth { owner, birth }).await.map_err(Anomaly::with_prior_use_unknown)? {
            Answer::ReceiptBirth(Some(birth)) => Ok(birth),
            other => Err(unexpected_control_answer(&other).with_prior_use_unknown()),
        }
    }

    fn receipt_birth_owner(&self, actor: TenantMember<'_>, issued_key: &[u8]) -> Result<(rtdb_store::register::RegisterKey, ReceiptBirthOwner)> {
        let realm = &self.dialer.identity().scope().cell;
        let actor = TenantSelector::from_member(realm, actor).ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "Receipt birth is unavailable to this actor").with_prior_use_unknown()
        })?;
        let owner = ReceiptBirthOwner::new(actor, issued_key.to_vec());
        Ok((owner.key(&Cell::new(realm.as_str()))?, owner))
    }

    async fn ask(&self, key: &str, request: peer::Request) -> Result<Answer> {
        let budget = DispatchBudget::standard();
        let ordered = budget.run(Membership::resolve_control(
            &self.records, self.wall.as_ref(), ControlQuery::Ranked(ControlRank::Lifecycle(key)),
        )).await.ok_or_else(dispatch_unavailable)??;
        for member in ordered.iter().take(CANDIDATES) {
            if budget.expired() { return Err(dispatch_unavailable()); }
            match budget.run(self.dialer.request_control_member(&self.records, member, &request)).await
                .ok_or_else(|| dispatch_unavailable().with_prior_use_unknown())?
            {
                Ok(Answer::Refused(error)) => return Err(error),
                Ok(answer) => return Ok(answer),
                Err(error) => tracing::debug!(code = %error.code, node = member.node().as_str(), "A control replica did not answer a lifecycle request"),
            }
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "No live control replica answered the lifecycle request"))
    }
}

#[async_trait]
impl BirthPlacement for ControlLifecycleClient {
    async fn create(&self, order: &ReceiptKey, request: PlacedCreate) -> Result<LifecycleOutcome> {
        let key = request.database.to_string();
        match self.ask(&key, peer::Request::CreatePlaced { order: order.clone(), request }).await? {
            Answer::Acted(outcome) => Ok(outcome),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    async fn create_installation(&self, order: &ReceiptKey, request: InstallationCreate) -> Result<LifecycleOutcome> {
        let key = request.database.to_string();
        match self.ask(&key, peer::Request::CreateInstallation { order: order.clone(), request }).await? {
            Answer::Acted(outcome) => Ok(outcome),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    async fn attach(&self, request: PlacedAttach) -> Result<LifecycleOutcome> {
        let key = request.child.to_string();
        match self.ask(&key, peer::Request::AttachPlaced(request)).await? {
            Answer::Acted(outcome) => Ok(outcome),
            other => Err(unexpected_control_answer(&other)),
        }
    }
}

fn unexpected_control_answer(answer: &Answer) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, format!("Unexpected answer from the control lifecycle desk: {answer:?}"))
}

/// Control process hosting [`LifecycleDesk`] and routing admin acts to pool nodes.
pub struct ControlPlane {
    control: RouteControl,
    registers: DueStore,
    heads: Arc<rtdb_log::scoped_head::HeadCensus>,
    grant_roots: rtdb_cell_records::grant_roots::GrantRoots,
    proof_clock: Arc<rtdb_trust::trust_roots::CapabilityProofClock>,
    wall: Arc<dyn WallClock>,
    edge: Arc<CellRouter>,
    dialer: Dialer,
    desk: LifecycleDesk,
    route_appender: Arc<RouteAppends>,
    instance: Uuid,
}

impl ControlPlane {
    async fn choose_pool(&self, desired: &PoolClass, db: Db, domain: Option<&Domain>, exclude: Option<&Pool>) -> Result<Pool> {
        let records = self.desk.records();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let mut open = Vec::new();
        for (pool, _) in self.membership().pool_views() {
            if exclude == Some(&pool) { continue; }
            if !matches!(self.membership().placement_capacity(&pool, now), PlacementCapacity::Available(_)) { continue; }
            if records.pool_class(&pool).await?.as_ref() != Some(desired) {
                continue;
            }
            if let Some(domain) = domain
                && records.pool_domain(&pool).await?.as_ref() != Some(domain)
            {
                continue;
            }
            match records.require_open_route_pool(self.desk.cell(), &pool).await {
                Ok(()) => open.push(pool),
                Err(error) if error.code == rtdb_cell_records::errors::POOL_CLOSED => {}
                Err(error) => return Err(error),
            }
        }
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let candidates = open.into_iter().filter_map(|pool| {
            let PlacementCapacity::Available(weight) = self.membership().placement_capacity(&pool, now) else { return None; };
            Some((pool, weight))
        }).collect();
        placement_pool(db, candidates).ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::NO_NODE, format!("No open pool of class {} has headroom", desired.as_str()))
        })
    }

    async fn create_placed(&self, order: ReceiptKey, request: PlacedCreate) -> Result<LifecycleOutcome> {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        self.desk.policy().resolve(request.history_window)?;
        let records = self.desk.records();
        let cell = self.desk.cell();
        let db = request.database;
        if db.0.is_nil() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DATABASE_ID, "A placed database needs a nonzero id"));
        }
        request.ceilings.require_within(&request.audience)?;
        let canonical = serde_json::to_vec(&request)
            .map_err(|error| Anomaly::from_code(rtdb_cell_records::errors::REQUEST_FINGERPRINT, error.to_string()))?;
        let fingerprint = rtdb_value::ordered_hex::hex_bytes(&Sha256::digest(canonical));
        let owner = RetryId::new(&order.principal, order.key.as_bytes());
        if records.named(cell, db).await?.is_none() {
            let pool = self.choose_pool(&request.pool_class, db, None, None).await?;
            let watermark = records.receipt_watermarks().read(&records.receipt_watermark_key(&pool)?).await?
                .map_or(i64::MIN, |record| record.value);
            rtdb_cell_records::records::check_receipt_admission(&order, now, MAX_FUTURE_SKEW_MILLIS, watermark)?;
            let record = NamedRecord {
                ordering: request.ordering,
                class: request.class,
                feed_key: request.feed_key,
                provisioned: Some(Provisioned {
                    owner: owner.clone(), request: fingerprint.clone(), pool,
                    stale_work_bound_micros: request.stale_work_bound_micros,
                }),
                birth_access: Some(rtdb_database::attached::TenantAccess::restricted(request.audience.clone(), request.ceilings.clone())),
                ..NamedRecord::new(request.name.as_str())
            };
            records.create_named(cell, db, &record).await?;
        }
        let record = records.named(cell, db).await?;
        let Some(reserved) = record.and_then(|record| record.value.provisioned)
            .filter(|reserved| reserved.owner == owner && reserved.request == fingerprint
                && reserved.stale_work_bound_micros == request.stale_work_bound_micros)
        else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "The database id belongs to a different birth"));
        };
        let pool = reserved.pool.clone();
        let watermark = records.receipt_watermarks().read(&records.receipt_watermark_key(&pool)?).await?
            .map_or(i64::MIN, |record| record.value);
        rtdb_cell_records::records::check_receipt_admission(&order, now, MAX_FUTURE_SKEW_MILLIS, watermark)?;
        if !records.receipts().read(&records.receipt_key(&pool, &order)?).await?.is_some_and(|receipt| receipt.value.outcome.is_some()) {
            records.require_open_route_pool(cell, &pool).await?;
            records.reserve_create_name(cell, &pool, request.name.as_str(), db).await?;
        }
        let caller = CallerScope::Control { principal: order.principal.clone() };
        self.desk.admit(&caller, &order, now, LifecycleRequest::Create {
            founder: FounderProvision::Reserved(reserved),
            name: request.name, pool, history_window: request.history_window, planned: db,
            class: request.class, census: request.census, custody_edep: request.custody_edep, audience: request.audience,
            ceilings: request.ceilings,
        }).await
    }

    async fn attach_placed(&self, request: PlacedAttach) -> Result<LifecycleOutcome> {
        let budget = DispatchBudget::standard();
        let records = self.desk.records();
        let cell = self.desk.cell();
        let (audience, copy_permit) = match request.audience {
            PlacedAttachAudience::Inherited(audience) => (audience, None),
            PlacedAttachAudience::Fresh { audience, proof } => {
                let permit = self.copy_export(request.child, request.name.as_ref(), &request.reservation, &audience, proof).await?;
                (audience, Some(permit))
            }
        };
        let pool = records.named(cell, request.child).await?
            .and_then(|birth| birth.value.fork_reservation_pool)
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::FORK_NEVER_ADMITTED, "The child has no fork reservation"))?;
        let placement = match records.fork_disposition(&pool, request.child).await?.map(|record| record.value) {
            Some(rtdb_cell_records::records::ForkDisposition::Attached { pool, .. }) => pool,
            _ => match records.birth_pool(cell, request.child).await? {
                Some(pool) => pool,
                None => {
                    let class = records.pool_class(&pool).await?.ok_or_else(|| {
                        Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION, "The fork's preparation pool has no class")
                    })?;
                    let domain = records.pool_domain(&pool).await?.ok_or_else(|| {
                        Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "The fork's preparation pool has no storage domain")
                    })?;
                    self.choose_pool(&class, request.child, Some(&domain), None).await?
                }
            }
        };
        let order = ReceiptKey {
            issued_at_millis: request.reservation.issued_at_millis,
            principal: request.reservation.principal.clone(),
            key: format!("attach-{}", request.reservation.key),
        };
        let caller = CallerScope::Control { principal: order.principal.clone() };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        self.desk.admit_publication(&caller, &order, now, LifecycleRequest::Attach {
            child: request.child, name: request.name, pool, placement,
            reservation_receipt: request.reservation, audience, ceilings: request.ceilings,
        }, copy_permit, budget).await
    }

    /// `dialer` presents the process's control pool certificate; nodes refuse control-only acts
    /// from any other pool.
    pub fn new(
        registers: rtdb_blob::RegisterSpace,
        heads: rtdb_log::scoped_head::HeadCensus,
        cell: Cell,
        dialer: Dialer,
        instance: Uuid,
        wall: Arc<dyn WallClock>,
        legal_erasure_bound: Duration,
    ) -> (Arc<Self>, RouteAppender) {
        let grant_roots = rtdb_cell_records::grant_roots::GrantRoots::new(registers.clone(), cell.clone());
        let proof_clock = Arc::new(rtdb_trust::trust_roots::CapabilityProofClock::new(Arc::clone(dialer.monotonic())));
        let registers = Registers::new(registers);
        let (route_appender, appender_driver) = RouteAppends::new(
            registers.control_records(), cell.clone(), instance, Arc::new(ControlAppendAuthority {
                records: registers.control_records(), dialer: dialer.clone(), instance, wall: Arc::clone(&wall),
            }),
        );
        let registers = DueStore::on(registers.with_route_appender(Arc::clone(&route_appender)));
        let edge = Arc::new(CellRouter::new(registers.directory().clone(), cell.clone(), EDGE_TTL, None, Arc::clone(&wall)));
        let heads = Arc::new(heads);
        let dispatcher = Arc::new(ControlDispatcher {
            edge: Arc::clone(&edge), dialer: dialer.clone(), registers: registers.clone(),
            heads: Arc::clone(&heads),
        });
        let desk = LifecycleDesk::new(
            cell.clone(),
            registers.control_records(),
            HistoryPolicy::default(),
            MAX_FUTURE_SKEW_MILLIS,
            Arc::new(AllowAuthorized),
            dispatcher,
            legal_erasure_bound,
        );
        (Arc::new(Self {
            grant_roots,
            proof_clock,
            edge,
            wall,
            control: RouteControl { registers: registers.directory().clone(), cell },
            registers,
            heads,
            dialer,
            desk,
            route_appender,
            instance,
        }), appender_driver)
    }

    pub fn membership(&self) -> &Arc<rtdb_cell_membership::membership::Membership> { self.edge.membership() }
    pub fn desk(&self) -> &LifecycleDesk { &self.desk }
    fn registers(&self) -> &DueStore { &self.registers }

    /// Opens the current signed family authority for a member in the selected storage domain.
    pub async fn founder_authority(
        &self, domain: &rtdb_unit_store::unit_store::UnitStore, member: Db,
    ) -> Result<FounderAuthority> {
        self.desk.records().member_founder_authority(self.desk.cell(), domain, member).await
    }

    /// Raises the bound for a founder after in-process operator admission.
    pub async fn raise_stale_work_bound(
        &self, caller: &CallerScope, founder: Db, expected_revision: NonZeroU64, bound_micros: u64,
        receipt: &ReceiptKey,
    ) -> Result<FounderAuthority> {
        let request = FounderRaise { expected_revision, bound_micros };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        self.desk.raise_stale_work_bound(caller, founder, request, receipt, now, self.dialer.identity()).await
    }

    /// Performs a forced lineage switch for the cell operator, within this cell.
    pub async fn force_swap_fence_lineage(
        &self, namespace: rtdb_typed::fence::FenceNamespace, proposal: &rtdb_cell_records::fences::FenceLineageProposal,
    ) -> Result<rtdb_cell_records::fences::FenceLineageSwap> {
        let cell = self.desk.cell();
        let records = self.desk.records();
        if records.read_route(cell, Db(proposal.next.ledger.uuid())).await?.is_none() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The proposed fence ledger is outside this cell"));
        }
        rtdb_cell_records::fences::FenceLineages::new(records.store().clone(), cell.clone())
            .swap(namespace, proposal, rtdb_cell_records::fences::FenceSwapAuthority::Operator).await
    }

    /// The cell's published grant root set, [`rtdb_trust::capability::RootSet::genesis`] when it has published none.
    pub async fn grant_root_set(&self) -> Result<rtdb_trust::capability::RootSet> {
        Ok(self.grant_roots.current().await?.unwrap_or_else(rtdb_trust::capability::RootSet::genesis))
    }

    /// Opens the cell's root authority epoch before serving. A fresh cell activates its first cut here, before its
    /// first grant root, and a cell holding legacy authority stays closed.
    pub async fn open_authority_epoch(&self) -> Result<rtdb_cell_records::records::AuthorityEpoch> {
        self.desk.records().open_authority_epoch(self.desk.cell()).await
    }

    /// DueStore the deployment's assignment root as the cell's first root when the cell has published no root set,
    /// under this process's own control-pool tenure, and wakes the data pools' nodes when it did.
    pub async fn genesis(&self, root: &rtdb_trust::access::AssignmentRoot) -> Result<rtdb_trust::admin::Genesis> {
        let genesis = self.grant_roots.genesis(root).await?;
        if genesis == rtdb_trust::admin::Genesis::Registered {
            self.push_grant_roots(1).await;
        }
        Ok(genesis)
    }

    /// Drives the deployment's genesis declarations while the control listener and membership run.
    /// The initial pools may be applied independently and join after the control process starts.
    pub async fn genesis_databases(&self, databases: &[GenesisDatabase]) -> Result<()> {
        GenesisDatabase::validate_all(databases)?;
        futures::future::try_join_all(databases.iter().map(|database| async move {
            loop {
                match self.desk.genesis_database(database).await {
                    Ok(()) => return Ok(()),
                    Err(error) if error.retry() != rtdb_value::error::Retry::Never => {
                        tracing::debug!(code = %error.code, name = %database.name, pool = %database.pool,
                            "Waiting to commission a genesis database");
                        tokio::time::sleep(error.retry_after().unwrap_or(Duration::from_secs(2)).min(ACT_TIMEOUT)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        })).await?;
        Ok(())
    }

    /// Records a terminal revocation at Control and returns its stable register identity.
    pub async fn revoke_principal(&self, principal: [u8; 32]) -> Result<Uuid> {
        let row = self.desk.records().revoke_principal(self.desk.cell(), principal).await?;
        self.carry_terminal_revocations().await?;
        Ok(row.revocation_id())
    }

    /// Carries Control's accepted terminal revocation snapshot in the cell's grant-root stream, so that data hosts
    /// observe every accepted revocation in the snapshot they already read, and wakes the data pools' nodes when a
    /// revision was recorded. Control start repeats it, so a crash after the row was created only delays the carry.
    pub async fn carry_terminal_revocations(&self) -> Result<()> {
        let accepted = self.desk.records().terminal_principal_revocations(self.desk.cell()).await?;
        let before = self.grant_root_set().await?.version();
        self.grant_roots.record_revocations(&accepted).await?;
        let after = self.grant_root_set().await?.version();
        if after != before {
            self.push_grant_roots(after).await;
        }
        Ok(())
    }

    /// Records the cell's effective configured access policy as the latest grant-root revision when it differs, and
    /// wakes the data pools' nodes when a revision was recorded.
    pub async fn record_configured_policy(&self, digest: [u8; 32]) -> Result<()> {
        let before = self.grant_root_set().await?.version();
        self.grant_roots.record_policy(digest).await?;
        let after = self.grant_root_set().await?.version();
        if after != before {
            self.push_grant_roots(after).await;
        }
        Ok(())
    }

    /// One edit of the cell's grant root set, which every pool of the cell then admits under.
    pub async fn edit_grant_root(&self, version: u64, transition: rtdb_trust::capability::RootTransition) -> Result<()> {
        self.grant_roots.apply(version, transition).await?;
        self.push_grant_roots(version).await;
        Ok(())
    }

    async fn require_live_node(&self, peer: &Certified, pool: &Pool) -> Result<()> {
        if !Membership::admits_data_peer(self.desk.records(), self.desk.cell(), pool, self.wall.as_ref(), peer).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::NOT_A_NODE, "This peer is not a live member of its pool"));
        }
        Ok(())
    }

    async fn retire_pool(
        &self, peer: Certified, pool: Pool, mode: PoolRetirement, retry_key: Vec<u8>, chain: Vec<u8>, proved_key: rtdb_crypto::KeyDigest,
    ) -> Result<LifecycleOutcome> {
        use rtdb_trust::capability::Chain;
        use rtdb_domain::names::PoolName;

        let budget = DispatchBudget::standard();
        let pool = rtdb_cell_records::pool_name::data_pool(pool.as_str())?;
        let target_pool = PoolName::try_from(pool.as_str().to_owned())?;
        let source_pool = PoolName::try_from(peer.scope.pool().to_owned())?;
        let forwarding_pool = Pool::new(source_pool.as_str());
        let chain = Chain::decode_base64url(&chain)?;
        self.admit_pool_retirement(&source_pool, &target_pool, &chain, proved_key).await?;
        let issued_at_millis = retry_key.get(..8)
            .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
            .map(i64::from_be_bytes)
            .filter(|issued| *issued > 0 && (16..=64).contains(&retry_key.len()))
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::RETIRE_POOL_KEY, "Pool retirement needs a stamped 16- to 64-byte retry key"))?;
        let principal = format!("retire-pool:{}", rtdb_value::ordered_hex::hex_bytes(&proved_key));
        let key = ReceiptKey { issued_at_millis, principal, key: rtdb_value::ordered_hex::hex_bytes(&retry_key) };
        let live = budget.run(self.require_live_node(&peer, &forwarding_pool)).await;
        let now = self.admit_pool_retirement(&source_pool, &target_pool, &chain, proved_key).await?;
        live.ok_or_else(dispatch_unavailable)??;
        self.desk.retire_pool(pool, mode, &key, now.as_millis(), budget).await
    }

    async fn admit_pool_retirement(
        &self, source_pool: &rtdb_domain::names::PoolName, target_pool: &rtdb_domain::names::PoolName,
        chain: &rtdb_trust::capability::Chain, proved_key: rtdb_crypto::KeyDigest,
    ) -> Result<rtdb_effects::WallTime> {
        use rtdb_trust::{capability::PoolRoots, trust_roots::TrustRootFreshness};
        use rtdb_domain::names::CellName;

        let cell = CellName::try_from(self.control.cell.as_str().to_owned())?;
        let observed_at = self.dialer.monotonic().now();
        let roots = PoolRoots::new(cell, source_pool.clone(), self.grant_root_set().await?, None);
        let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(&self.proof_clock)));
        current.install(roots, observed_at);
        let now = self.wall.now();
        let permit = current.admit(chain, proved_key, now)?;
        if !permit.leaf().admits_pool_retirement(target_pool) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "A pool retirement needs its own cell grant"));
        }
        permit.check(self.wall.now())?;
        Ok(now)
    }

    async fn handle_framed_admin(&self, operator: ControlOperator, request: Request) -> Result<FramedAdminRelease> {
        let cell = CellName::try_from(self.control.cell.as_str().to_owned())?;
        let (actor, operation) = (framed::actor(&operator), framed::operation(&request));
        let permit = self.desk.records().claim_with_terminal_revocations(&self.control.cell, |current| {
            rtdb_trust::operator::authorize(&cell, actor, operation, current, self.wall.now())
        }).await?;
        let operator = FramedOperator::admit(permit);
        let budget = if matches!(&request, Request::RebuildFenceRegisters { .. }) {
            DispatchBudget::until(tokio::time::Instant::now() + fence_recovery::FENCE_RECOVERY_BUDGET)
        } else {
            DispatchBudget::standard()
        };
        tracing::info!(target: "rtdb_multi::control", operator = %operator.caller.principal(), ?request, "Admin request");
        let writes = operator.permit.writes();
        let answer = match self.execute_framed_admin(&operator, request, budget).await {
            Ok(reply) => Answer::Admin(reply),
            Err(error) => Answer::refused(&error),
        };
        let prepared = rtdb_cell_membership::peer_protocol::PreparedFrame::encode(peer::CELL_PEER_PROTOCOL, &answer);
        self.desk.records().claim_with_terminal_revocations(&self.control.cell, |current| {
            operator.permit.advance(current, self.wall.now())?;
            prepared.map(FramedAdminRelease)
        }).await.map_err(|error| {
            if writes { error.with_prior_use_unknown() } else { error }
        })
    }

    async fn require_framed_operator(&self, operator: &FramedOperator) -> Result<()> {
        operator.permit.require_live(self.wall.now())?;
        self.desk.records().claim_with_terminal_revocations(&self.control.cell, |current| {
            operator.permit.advance(current, self.wall.now())
        }).await
    }

    async fn framed_receipt_key(&self, operator: &FramedOperator) -> Result<(i64, ReceiptKey)> {
        self.require_framed_operator(operator).await?;
        operator.receipt_key(self.wall.now())
    }

    async fn execute_framed_admin(&self, operator: &FramedOperator, request: Request, budget: DispatchBudget) -> Result<Reply> {
        let caller = &operator.caller;
        match request {
            Request::RotateFounderTrust { expected_revision, roots_der } => {
                self.require_framed_operator(operator).await?;
                let revision = self.desk.records().rotate_founder_trust(
                    self.desk.cell(), expected_revision, roots_der, self.dialer.identity(),
                ).await?;
                Ok(Reply::FounderTrustRotated { revision })
            }
            Request::ReadStaleWorkBound { founder } => {
                require_founder_id(founder)?;
                let authority = self.desk.records()
                    .founder_authority(self.desk.cell(), founder).await?;
                Ok(authority.into())
            }
            Request::RaiseStaleWorkBound { founder, expected_revision, bound_micros, retry_key } => {
                require_founder_id(founder)?;
                let (issued, _) = retry_key.split_first_chunk::<8>().expect("a 32-byte key has an 8-byte prefix");
                let issued_at_millis = i64::from_be_bytes(*issued);
                if issued_at_millis < 0 {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::RECEIPT_SKEW, "A founder retry key requires a nonnegative issuance time"));
                }
                let receipt = ReceiptKey {
                    issued_at_millis,
                    principal: caller.principal().to_owned(),
                    key: rtdb_value::ordered_hex::hex_bytes(&retry_key),
                };
                self.require_framed_operator(operator).await?;
                let authority = self.raise_stale_work_bound(caller, founder, expected_revision, bound_micros, &receipt).await?;
                Ok(authority.into())
            }
            Request::RebuildFenceRegisters { actor, lineage, rebuild } => {
                self.require_framed_operator(operator).await?;
                let namespace = rtdb_typed::fence::FenceNamespace::of_lineage(actor, &lineage);
                let stamp = self.rebuild_fence_registers(namespace, rebuild, budget).await?;
                let issuer = stamp.issuer();
                Ok(Reply::FenceRegistersRebuilt { issuer })
            }
            Request::Create { name, pool, window_secs, stale_work_bound_micros, tenant_grants, explicit_ceilings } => {
                rtdb_cell_records::pool_name::data_pool(pool.as_str())?;
                let db_name = DatabaseName::parse(&name)?;
                asked_window(self.desk.policy(), window_secs)?;
                let (now, key) = self.framed_receipt_key(operator).await?;
                let audience = operator.audience(tenant_grants)?;
                explicit_ceilings.require_within(&audience)?;
                let outcome = self
                    .desk
                    .admit_until(
                        caller,
                        &key,
                        now,
                        LifecycleRequest::Create {
                            founder: FounderProvision::Declare { stale_work_bound_micros },
                            custody_edep: None,
                            name: db_name,
                            pool,
                            history_window: window_secs.map(Duration::from_secs),
                            planned: Db(Uuid::new_v4()),
                            class: DatabaseClass::Data,
                            census: CensusRegister::ungrouped(),
                            audience,
                            ceilings: explicit_ceilings,
                        },
                        budget,
                    )
                    .await?;
                match outcome {
                    LifecycleOutcome::Created { database, writer_epoch, pool, .. } => Ok(Reply::Created {
                        name,
                        db: database,
                        scope: ServingScope {
                            r#ref: ScopeRef { database_id: database, writer_epoch },
                            pool,
                            cell: self.control.cell.clone(),
                        },
                    }),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Drop { name } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Done) };
                let quarantined = matches!(
                    self.desk
                        .read_until(caller, LifecycleReadRequest {
                            name: db_name.clone(),
                            pool: pool.clone(),
                            read: LifecycleRead::Head { db },
                        }, budget)
                        .await?,
                    LifecycleReadAnswer::Head(Some(view)) if view.standing.is_quarantined()
                );
                let lo_micros = match self
                    .desk
                    .read_until(caller, LifecycleReadRequest {
                        name: db_name.clone(),
                        pool: pool.clone(),
                        read: LifecycleRead::ForkTime,
                    }, budget)
                    .await?
                {
                    LifecycleReadAnswer::ForkTime { lo_micros, .. } => lo_micros,
                    other => return Err(unexpected_read(&other)),
                };
                let origin = DropOrigin { caller_label: caller.principal().as_bytes().to_vec(), ..Default::default() };
                let record = self.desk.drop_record(lo_micros, origin);
                let scope = if quarantined { DropScope::EvenQuarantined } else { DropScope::Ordinary };
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(caller, &key, now, LifecycleRequest::Drop { name: db_name, pool, db, record, scope }, budget)
                    .await?
                {
                    LifecycleOutcome::Dropped { .. } => Ok(Reply::Done),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Fork { parent, child, as_of_micros, window_secs } => {
                let parent_name = DatabaseName::parse(&parent)?;
                let child_name = DatabaseName::parse(&child)?;
                let route = self.control.route_record(&parent).await?.value;
                asked_window(self.desk.policy(), window_secs)?;
                let pool = route.pool;
                let Some(parent_db) = self.bound(&pool, &parent).await? else { return Ok(Reply::Gone) };
                let cut_position = match as_of_micros {
                    Some(ts) => match self
                        .desk
                        .read_until(caller, LifecycleReadRequest {
                            name: parent_name.clone(),
                            pool: pool.clone(),
                            read: LifecycleRead::RestoreTime { db: parent_db, as_of_micros: ts },
                        }, budget)
                        .await?
                    {
                        LifecycleReadAnswer::RestoreTime { cut, .. } => cut.position,
                        other => return Err(unexpected_read(&other)),
                    },
                    None => match self
                        .desk
                        .read_until(caller, LifecycleReadRequest {
                            name: parent_name.clone(),
                            pool: pool.clone(),
                            read: LifecycleRead::Head { db: parent_db },
                        }, budget)
                        .await?
                    {
                        LifecycleReadAnswer::Head(Some(view)) => view.position,
                        LifecycleReadAnswer::Head(None) => return Ok(Reply::Gone),
                        other => return Err(unexpected_read(&other)),
                    },
                };
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(
                        caller,
                        &key,
                        now,
                        LifecycleRequest::Fork {
                            custody_edep: None,
                            parent: parent_name,
                            parent_db,
                            cut_position,
                            filter: None,
                            child: child_name,
                            pool,
                            history_window: window_secs.map(Duration::from_secs),
                            planned: Db(Uuid::new_v4()),
                        },
                        budget,
                    )
                    .await?
                {
                    LifecycleOutcome::Forked { child: db, writer_epoch, pool, .. } => Ok(Reply::Created {
                        name: child,
                        db,
                        scope: ServingScope {
                            r#ref: ScopeRef { database_id: db, writer_epoch },
                            pool,
                            cell: self.control.cell.clone(),
                        },
                    }),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Restore { name, as_of_micros, keep_undone } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                let to = match self
                    .desk
                    .read_until(caller, LifecycleReadRequest {
                        name: db_name.clone(),
                        pool: pool.clone(),
                        read: LifecycleRead::RestoreTime { db, as_of_micros },
                    }, budget)
                    .await?
                {
                    LifecycleReadAnswer::RestoreTime { cut, .. } => cut,
                    other => return Err(unexpected_read(&other)),
                };
                let keep_as = keep_undone
                    .as_deref()
                    .map(DatabaseName::parse)
                    .transpose()?;
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(
                        caller,
                        &key,
                        now,
                        LifecycleRequest::Restore {
                            custody_edep: None,
                            name: Some(db_name),
                            pool,
                            db,
                            target_position: to.position,
                            keep_as,
                            history_window: None,
                        },
                        budget,
                    )
                    .await?
                {
                    LifecycleOutcome::Restored { kept, receipt, .. } => Ok(Reply::Restored {
                        name,
                        kept,
                        receipt: *receipt.ok_or_else(|| {
                            Anomaly::from_code(rtdb_cell_records::errors::RESTORE_SCOPE, "The restore answered no scope transition")
                        })?,
                    }),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Move { name, to_pool } => {
                let db_name = DatabaseName::parse(&name)?;
                rtdb_cell_records::pool_name::data_pool(to_pool.as_str())?;
                self.require_framed_operator(operator).await?;
                let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
                match self.desk.move_named(caller, db_name, to_pool, now, budget).await {
                    Ok((pool, route_generation)) => {
                        self.edge.forget(&name);
                        Ok(Reply::Routed { name, pool, route_generation })
                    }
                    Err(error) if error.code == rtdb_cell_records::errors::MOVE_UNBOUND => Ok(Reply::Gone),
                    Err(error) => Err(error),
                }
            }
            Request::DeclareLoss { name, keepers, terminated, statement, confirmed, custody_edep } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                let evidence = LossEvidence::from_operator(keepers, terminated, statement, confirmed)?;
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(
                        caller,
                        &key,
                        now,
                        LifecycleRequest::DeclareLost {
                            name: db_name.clone(),
                            pool: pool.clone(),
                            db,
                            successor: (db_name.clone(), Db(Uuid::new_v4())),
                            custody_edep,
                            history_window: None,
                            evidence,
                        },
                        budget,
                    )
                    .await?
                {
                    LifecycleOutcome::Lost { successor, .. } => {
                        let writer_epoch = match self
                            .desk
                            .read_until(caller, LifecycleReadRequest {
                                name: db_name,
                                pool: pool.clone(),
                                read: LifecycleRead::Head { db: successor },
                            }, budget)
                            .await?
                        {
                            LifecycleReadAnswer::Head(Some(view)) => view.writer_epoch,
                            _ => 1,
                        };
                        Ok(Reply::Created {
                            name,
                            db: successor,
                            scope: ServingScope {
                                r#ref: ScopeRef { database_id: successor, writer_epoch },
                                pool,
                                cell: self.control.cell.clone(),
                            },
                        })
                    }
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Route { name, pool } => {
                self.require_framed_operator(operator).await?;
                let route = self.control.route_to(&name, &pool).await?;
                self.edge.forget(&name);
                Ok(Reply::Routed { name, pool: route.pool, route_generation: route.generation })
            }
            Request::SetHistoryWindow { name, window_secs } => {
                let db_name = DatabaseName::parse(&name)?;
                let route = self.control.route_record(&name).await?.value;
                let window = Duration::from_secs(window_secs);
                check_window(self.desk.policy(), window)?;
                let pool = route.pool;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(caller, &key, now, LifecycleRequest::EditHistoryWindow { name: db_name, pool, db, window }, budget)
                    .await?
                {
                    LifecycleOutcome::HistoryWindowEdited { .. } => Ok(Reply::Done),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::EditCensusRegister { name, declaration } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(
                        caller,
                        &key,
                        now,
                        LifecycleRequest::EditCensusRegister { name: db_name, pool, db, declaration },
                        budget,
                    )
                    .await?
                {
                    LifecycleOutcome::CensusRegisterEdited { .. } => Ok(Reply::Done),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Resolve { name } => {
                DatabaseName::parse(&name)?;
                let route = self.registers().control_records().read_named_route(&self.control.cell, &name).await?;
                let db = match route {
                    Some(route) => self.bound(&route.value.pool, &name).await?,
                    None => None,
                };
                Ok(Reply::Resolved { name, db })
            }
            Request::ReadQuarantine { name } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                let records = self.registers().control_records();
                let key = ControlFamily::QuarantineEvidence.key(self.control.cell.as_str(), &[&db.to_string()])?;
                let incident = match records.quarantine_evidence().read(&key).await? {
                    Some(evidence) => {
                        let status = match self
                            .desk
                            .read_until(caller, LifecycleReadRequest {
                                name: db_name,
                                pool,
                                read: LifecycleRead::Head { db },
                            }, budget)
                            .await?
                        {
                            LifecycleReadAnswer::Head(Some(view)) => match view.standing {
                                Standing::Live { quarantine: Some(q), .. } => match q.verified_through {
                                    Some(through) => QuarantineStatus::Verified(QuarantineBound {
                                        through,
                                        seal: evidence.value.held.clone().unwrap_or_default(),
                                    }),
                                    None => QuarantineStatus::Pending,
                                },
                                _ => QuarantineStatus::Accepted {
                                    bound: QuarantineBound {
                                        through: 0,
                                        seal: evidence.value.held.clone().unwrap_or_default(),
                                    },
                                    successor: [0; 16],
                                },
                            },
                            _ => QuarantineStatus::Pending,
                        };
                        Some(QuarantineRecord {
                            genesis: evidence.value.genesis,
                            held: evidence.value.held,
                            sent: evidence.value.sent,
                            status,
                        })
                    }
                    None => records.quarantine(&self.control.cell, db).await?,
                };
                Ok(Reply::Quarantine { db, incident })
            }
            Request::AcceptQuarantine { name, db, seal } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let (now, key) = self.framed_receipt_key(operator).await?;
                match self
                    .desk
                    .admit_until(caller, &key, now, LifecycleRequest::ClearQuarantine { name: db_name, pool, db, seal }, budget)
                    .await?
                {
                    LifecycleOutcome::QuarantineCleared { .. } => Ok(Reply::Done),
                    other => Err(unexpected_outcome(&other)),
                }
            }
            Request::Extension(_) => Err(unsupported()),
            Request::PoolSigner { name, pool } => {
                let pool = rtdb_cell_records::pool_name::data_pool(pool.as_str())?;
                let slot = self.grant_roots.signer(&pool).await?.ok_or_else(|| {
                    Anomaly::from_code(rtdb_cell_records::errors::POOL_SIGNER, "The pool has published no pool signer")
                })?;
                let pool_signer = crate::admin::PublishedPoolSigner::new(self.control.cell.as_str(), pool.as_str(), &slot);
                Ok(Reply::PoolSigner { name, pool_signer })
            }
            Request::RestorePoints { name } => {
                let db_name = DatabaseName::parse(&name)?;
                let pool = self.edge.route(&name).await?;
                let Some(db) = self.bound(&pool, &name).await? else { return Ok(Reply::Gone) };
                match self
                    .desk
                    .read_until(caller, LifecycleReadRequest {
                        name: db_name,
                        pool,
                        read: LifecycleRead::RestorePoints { db },
                    }, budget)
                    .await?
                {
                    LifecycleReadAnswer::RestorePoints(points) => Ok(Reply::RestorePoints { name, points }),
                    other => Err(unexpected_read(&other)),
                }
            }
        }
    }

    /// Wakes every live node of every pool of the cell: each admits chains under the cell's grant roots.
    async fn push_grant_roots(&self, version: u64) {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let request = peer::Request::RootsRotated { version };
        let addresses: Vec<_> = self
            .edge
            .membership()
            .pools()
            .iter()
            .flat_map(|view| view.live_nodes(now).map(|node| node.record.addr().to_owned()).collect::<Vec<_>>())
            .collect();
        let request = &request;
        stream::iter(addresses)
            .map(|address| async move {
                tokio::time::timeout(ROOT_NOTIFY_TIMEOUT, self.dialer.request(&address, request)).await
            })
            .buffer_unordered(ROOT_NOTIFIERS)
            .for_each(|_| async {})
            .await;
    }

    /// The database `name` binds in `pool`, if any.
    async fn bound(&self, pool: &Pool, name: &str) -> Result<Option<Db>> {
        Ok(match self.registers().control_records().name(pool, name).await?.map(|observed| observed.value) {
            Some(NameRecord::Bound { db, .. }) => Some(db),
            _ => None,
        })
    }
}

fn require_founder_id(founder: Db) -> Result<()> {
    if founder.0.is_nil() {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::DATABASE_ID, "A founder must have a nonzero database ID"));
    }
    Ok(())
}

/// Refuses a create's or fork's window past `policy`'s cap, before any route is written.
fn asked_window(policy: HistoryPolicy, window_secs: Option<u64>) -> Result<()> {
    match window_secs {
        Some(secs) => check_window(policy, Duration::from_secs(secs)),
        None => Ok(()),
    }
}

fn unexpected_outcome(outcome: &LifecycleOutcome) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, format!("The pool answered {outcome:?}; retry"))
}

fn unexpected_read(answer: &LifecycleReadAnswer) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, format!("Unexpected lifecycle read answer: {answer:?}"))
}

/// The control process answers the operator API.
pub struct ControlHandler {
    pub plane: Arc<ControlPlane>,
    pub operator_http2: tokio::sync::mpsc::Sender<rtdb_net::NetStream>,
}

impl ControlHandler {
    async fn create_installation(&self, peer: Certified, order: ReceiptKey, request: InstallationCreate) -> Result<LifecycleOutcome> {
        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());
        request.admit(&self.plane.desk, pool, &order, now).await
    }

    async fn receipt_birth(&self, peer: Certified, owner: ReceiptBirthOwner) -> Result<Option<ReceiptBirth>> {
        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let cell = self.plane.desk.cell();
        let records = self.plane.desk.records();
        records.require_active_authority_cut(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        records.receipt_birth(cell, &owner).await
    }

    async fn bind_receipt_birth(&self, peer: Certified, owner: ReceiptBirthOwner, birth: ReceiptBirth) -> Result<ReceiptBirth> {
        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let cell = self.plane.desk.cell();
        let records = self.plane.desk.records();
        records.require_active_authority_cut(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        records.bind_receipt_birth(cell, owner, birth, &pool).await
    }

    async fn create_placed(&self, peer: Certified, order: ReceiptKey, request: PlacedCreate) -> Result<LifecycleOutcome> {
        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        self.plane.create_placed(order, request).await
    }

    async fn attach_placed(&self, peer: Certified, request: PlacedAttach) -> Result<LifecycleOutcome> {
        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        self.plane.attach_placed(request).await
    }

    async fn append_routes(&self, peer: Certified, pool: Pool, request: JournalRequest) -> Result<JournalReply> {
        let refused = || Anomaly::from_code(rtdb_cell_records::errors::CONTROL_CERTIFICATE, "The route appender caller is not a live control member");
        if !peer.scope.is_control() {
            return Err(refused());
        }
        let records = self.plane.desk.records();
        let node = NodeId::new(peer.node.to_string());
        rtdb_cell_records::pool_name::data_pool(pool.as_str())?;
        let member = Membership::resolve_control(
            records, self.plane.wall.as_ref(), ControlQuery::Exact(&node),
        ).await?;
        if member.is_empty() {
            return Err(refused());
        }
        self.plane.route_appender.local(pool, request).await
    }

    async fn dispose_registers(&self, peer: Certified, key: String) -> Result<()> {
        let (pool, node) = (Pool::new(peer.scope.pool()), NodeId::new(peer.node.to_string()));
        let requester = crate::agent::disposal::DisposalRequester { pool: &pool, node: &node };
        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());
        let registers = self.plane.registers();
        let heads = crate::agent::disposal::HeadRegisters::new(self.plane.control.cell.clone(), registers.directory().shared().objects().clone(), registers.control_records());
        let membership = self.plane.membership();
        crate::agent::disposal::RegisterDisposer(registers)
            .fire_register_disposal(&self.plane.control.cell, &requester, membership.as_ref(), &heads, now, &key)
            .await
    }

    async fn claim_route(&self, peer: Certified, name: Option<String>, db: Db, vacant: bool) -> Result<()> {
        use rtdb_cell_records::records::ForkDisposition;
        let pool = Pool::new(peer.scope.pool());
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        self.plane.require_live_node(&peer, &pool).await?;
        let reservation = records.named(cell, db).await?.and_then(|birth| birth.value.fork_reservation_pool);
        if let Some(reservation) = reservation {
            let disposition = records.fork_disposition(&reservation, db).await?;
            if !disposition.is_some_and(|disposition| match disposition.value {
                ForkDisposition::Attaching { binding } | ForkDisposition::Attached { binding, .. } => binding.name == name,
                ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => false,
            }) || records.birth_pool(cell, db).await?.as_ref() != Some(&pool) {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "No matching fork publication belongs to this pool and database"));
            }
        } else if name.is_none() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "No unnamed fork reservation belongs to this database"));
        }
        let Some(name) = name else {
            return records.publish_unnamed_route(cell, &pool, db).await;
        };
        DatabaseName::parse(&name)?;
        let binding = records.name(&pool, &name).await?;
        if binding.as_ref().and_then(|bound| bound.value.serving()).is_some_and(|bound| bound != db) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "The pool name binds another database"));
        }
        records.claim_route(self.plane.desk.cell(), &name, &pool, db, vacant || binding.is_none()).await
    }

    async fn succeed_route(&self, peer: Certified, name: String, lost: Db, successor: Db) -> Result<()> {
        let pool = Pool::new(peer.scope.pool());
        let records = self.plane.desk.records();
        self.plane.require_live_node(&peer, &pool).await?;
        DatabaseName::parse(&name)?;
        if records.name(&pool, &name).await?.and_then(|bound| bound.value.serving()) != Some(successor) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_CONFLICT, "The pool name does not bind the successor"));
        }
        records.succeed_route(self.plane.desk.cell(), &pool, &name, lost, successor).await
    }

    async fn rotate_grant_root(&self, peer: Certified, rotation: rtdb_trust::rotation::Rotation) -> Result<u64> {
        let pool = rtdb_cell_records::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let rotated = self.plane.desk.rotate_grant_root(rotation).await?;
        self.plane.push_grant_roots(rotated).await;
        Ok(rotated)
    }
}

fn boxed_send<'a, T>(
    future: impl std::future::Future<Output = T> + Send + 'a,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>> {
    Box::pin(future)
}

#[async_trait]
impl Handler for ControlHandler {
    fn operator_http2(&self) -> Option<&tokio::sync::mpsc::Sender<rtdb_net::NetStream>> {
        Some(&self.operator_http2)
    }

    async fn handle(&self, request: peer::Request, mut channel: CellChannel) {
        let peer = channel.peer().clone();
        let answer = match request {
            peer::Request::CreateInstallation { order, request } => match boxed_send(self.create_installation(peer, order, request)).await {
                Ok(outcome) => Answer::Acted(outcome),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::ReadReceiptBirth(owner) => match self.receipt_birth(peer, owner).await {
                Ok(birth) => Answer::ReceiptBirth(birth),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::BindReceiptBirth { owner, birth } => match self.bind_receipt_birth(peer, owner, birth).await {
                Ok(birth) => Answer::ReceiptBirth(Some(birth)),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::CreatePlaced { order, request } => match boxed_send(self.create_placed(peer, order, request)).await {
                Ok(outcome) => Answer::Acted(outcome),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::AttachPlaced(request) => match boxed_send(self.attach_placed(peer, request)).await {
                Ok(outcome) => Answer::Acted(outcome),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::AppendRoutes { pool, request } => match boxed_send(self.append_routes(peer, pool, request)).await {
                Ok(reply) => Answer::RoutesAppended(reply),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::DisposeRegisters { key } => match boxed_send(self.dispose_registers(peer, key)).await {
                Ok(()) => Answer::Done,
                Err(error) => Answer::refused(&error),
            },
            peer::Request::ClaimRoute { name, db, vacant } => match boxed_send(self.claim_route(peer, name, db, vacant)).await {
                Ok(()) => Answer::Done,
                Err(error) => Answer::refused(&error),
            },
            peer::Request::SucceedRoute { name, lost, successor } => match boxed_send(self.succeed_route(peer, name, lost, successor)).await {
                Ok(()) => Answer::Done,
                Err(error) => Answer::refused(&error),
            },
            peer::Request::RetirePool { pool, mode, retry_key, chain, proved_key } => {
                match boxed_send(self.plane.retire_pool(peer, pool, mode, retry_key, chain, proved_key)).await {
                    Ok(outcome) => Answer::Acted(outcome),
                    Err(error) => Answer::refused(&error),
                }
            }
            peer::Request::RotateGrantRoot(rotation) => match boxed_send(self.rotate_grant_root(peer, rotation)).await {
                Ok(rotated) => Answer::GrantRootRotated(rotated),
                Err(error) => Answer::refused(&error),
            },
            peer::Request::Admin(request) => {
                let admitted = match channel.control_operator() {
                    Ok(operator) => boxed_send(self.plane.handle_framed_admin(operator, request)).await,
                    Err(_) => Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The operator is not a certified control member of this cell")),
                };
                let _ = match admitted {
                    Ok(release) => release.write(&mut channel).await,
                    Err(error) => peer::write_frame(&mut channel, &Answer::refused(&error)).await,
                };
                return;
            }
            _ => Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::NOT_A_NODE, "The control process answers operator requests")),
        };
        let _ = peer::write_frame(&mut channel, &answer).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn admitted(node: u8, key: u8) -> FramedOperator {
        let cell = CellName::try_from("cell-one".to_owned()).unwrap();
        let actor = framed::fixture_actor(cell.clone(), node, key, WallTime::from_micros(2_000_000));
        let request = Request::Move { name: "orders".into(), to_pool: Pool::new("blue") };
        let accepted = rtdb_domain::principal_revocation::PrincipalRevocations::empty(cell.to_string());
        let permit = rtdb_trust::operator::authorize(
            &cell, actor, framed::operation(&request), &accepted, WallTime::from_micros(1_000_000),
        ).unwrap();
        FramedOperator::admit(permit)
    }

    #[test]
    fn framed_admin_uses_one_certified_caller_for_the_move_and_its_receipt() {
        use rtdb_domain::tenant::TenantMember;

        let now = WallTime::from_micros(1_000_000);
        let (operator, other) = (admitted(0x81, 0x51), admitted(0x82, 0x51));
        let (_, receipt) = operator.receipt_key(now).unwrap();
        assert_eq!(receipt.principal, operator.caller.principal());
        assert_ne!(receipt.principal, other.caller.principal());
        rtdb_store::register::check_component(&receipt.principal).unwrap();
        let cell = CellName::try_from("cell-one".to_owned()).unwrap();
        let audience = operator.audience(None).unwrap();
        assert!(audience.admits(&cell, TenantMember::CapabilityKey { cell: &cell, key_digest: [0x51; 32] }));
        assert!(!audience.admits(&cell, TenantMember::Local("operator")));
        assert_eq!(admitted(0x81, 0x52).caller, operator.caller);
        assert!(operator.receipt_key(WallTime::from_micros(2_000_000)).is_err());
    }

    #[test]
    fn missing_terminal_evidence_is_retryable_through_the_lifecycle() {
        use rtdb_value::error::{Code, Kind, Retry, TERMINAL_UNSEALED, UnavailableKind};

        let missing = Anomaly::from_code(Code::new(TERMINAL_UNSEALED, Kind::Unavailable(UnavailableKind::TerminalUnsealed)), "");
        assert_eq!(missing.retry(), Retry::Now);
    }

    #[tokio::test]
    async fn a_move_between_pools_of_different_storage_domains_is_refused() {
        let registers = DueStore::in_memory();
        let (blue, also_blue, green, unstarted) = (Pool::new("blue"), Pool::new("blue2"), Pool::new("green"), Pool::new("idle"));
        let records = ControlRecords::on(registers.directory().shared().objects().clone());
        records.bind_pool_domain(&blue, &Domain::new("d1")).await.unwrap();
        records.bind_pool_domain(&also_blue, &Domain::new("d1")).await.unwrap();
        records.bind_pool_domain(&green, &Domain::new("d2")).await.unwrap();
        records.require_same_move_domain(&blue, &also_blue).await.unwrap();
        assert_eq!(records.require_same_move_domain(&blue, &green).await.unwrap_err().code.name, "rtdb.multi/move-domain");
        let unknown = records.require_same_move_domain(&blue, &unstarted).await.unwrap_err();
        assert_eq!((unknown.category(), unknown.code.name), (rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown"));
    }

    #[test]
    fn default_history_policy_matches_storage() {
        let policy = HistoryPolicy::default();
        assert_eq!(policy.max_window, rtdb_history::history_pin::MAX_HISTORY_WINDOW);
        assert_eq!(policy.default_window, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW);
    }

    #[test]
    fn history_policy_defaults_and_caps_windows() {
        use crate::decide::create_window;
        let day = Duration::from_secs(86_400);
        let one_day = HistoryPolicy::new(day, day).unwrap();
        let standard = HistoryPolicy::default();
        assert_eq!(create_window(one_day, None).unwrap(), day);
        assert_eq!(create_window(standard, None).unwrap(), 7 * day);
        assert_eq!(create_window(standard, Some(35 * day)).unwrap(), 35 * day);
        assert_eq!(create_window(one_day, Some(2 * day)).unwrap_err().code.name, "rtdb.multi/history-window");
    }

    #[test]
    fn window_past_policy_cap_is_refused_at_control() {
        let day = 86_400;
        let one_day = HistoryPolicy::new(Duration::from_secs(day), Duration::from_secs(day)).unwrap();
        let standard = HistoryPolicy::default();
        assert!(asked_window(one_day, None).is_ok());
        assert!(asked_window(one_day, Some(day)).is_ok());
        assert_eq!(asked_window(one_day, Some(2 * day)).unwrap_err().code.name, "rtdb.multi/history-window");
        assert!(asked_window(standard, Some(35 * day)).is_ok());
        assert_eq!(check_window(one_day, Duration::from_secs(2 * day)).unwrap_err().code.name, "rtdb.multi/history-window");
        assert!(check_window(standard, Duration::from_secs(35 * day)).is_ok());
    }

    #[test]
    fn a_history_window_is_bounded() {
        use crate::decide::check_history_window;
        assert!(check_history_window(Duration::from_secs(1)).is_ok());
        assert!(check_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW).is_ok());
        assert_eq!(check_history_window(Duration::ZERO).unwrap_err().code.name, "rtdb.multi/history-window");
        assert_eq!(
            check_history_window(rtdb_history::history_pin::MAX_HISTORY_WINDOW + Duration::from_secs(1)).unwrap_err().code.name,
            "rtdb.multi/history-window"
        );
    }
}

#[async_trait::async_trait]
impl rtdb_cell_records::records::RoutePublication for ControlLifecycleClient {
    async fn claim_route(&self, name: Option<&str>, db: Db, vacant: bool) -> Result<()> {
        let key = db.to_string();
        match self.ask(&key, peer::Request::ClaimRoute { name: name.map(str::to_owned), db, vacant }).await? {
            Answer::Done => Ok(()),
            other => Err(unexpected_control_answer(&other)),
        }
    }

    async fn succeed_route(&self, name: &str, lost: Db, successor: Db) -> Result<()> {
        match self.ask(name, peer::Request::SucceedRoute { name: name.to_owned(), lost, successor }).await? {
            Answer::Done => Ok(()),
            other => Err(unexpected_control_answer(&other)),
        }
    }
}

struct ControlAppendAuthority {
    records: ControlRecords,
    dialer: Dialer,
    instance: Uuid,
    wall: Arc<dyn WallClock>,
}

impl ControlAppendAuthority {
    async fn leader(&self, pool: &Pool) -> Result<rtdb_cell_membership::membership::ControlMember> {
        Membership::resolve_control(&self.records, self.wall.as_ref(), ControlQuery::Ranked(ControlRank::RouteAppender(pool.as_str())))
            .await?.into_iter().next().ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_records::errors::ROUTE, format!("The route journal of {pool} changed lifecycle tenure; retry"))
            })
    }

    fn is_own(&self, leader: &rtdb_cell_membership::membership::ControlMember) -> bool {
        *leader.node() == NodeId::new(self.dialer.identity().node().to_string()) && leader.instance() == self.instance
    }
}

#[async_trait::async_trait]
impl rtdb_cell_records::records::RouteAppendAuthority for ControlAppendAuthority {
    async fn owns(&self, pool: &Pool) -> Result<bool> {
        Ok(self.is_own(&self.leader(pool).await?))
    }

    async fn dispatch(&self, pool: &Pool, request: JournalRequest) -> Result<rtdb_cell_records::records::AppendDispatch> {
        let leader = self.leader(pool).await?;
        if self.is_own(&leader) {
            return Ok(rtdb_cell_records::records::AppendDispatch::Local(request));
        }
        let request = peer::Request::AppendRoutes { pool: pool.clone(), request };
        match self.dialer.request_control_member(&self.records, &leader, &request).await? {
            peer::Answer::RoutesAppended(reply) => Ok(rtdb_cell_records::records::AppendDispatch::Forwarded(reply)),
            peer::Answer::Refused(error) => Err(error),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::ROUTE, "The control peer did not answer the route appender request")),
        }
    }
}
