//! The data calls the service `rtdb.data.v1.Data` binds (Pass N §3.3: decode, then port): an admitted call bound to the
//! database its request names, driving that database's session attachment directly.
//!
//! A read call binds a catalog attachment or, through pool ingress and only for a read bounded by its own cut, a
//! followed replica; a writer call binds only a catalog attachment, the one that serves the adapter's lifecycle verbs
//! (feed holds, erase status) and its erasures.


use bytes::Bytes;
use rtdb_adapter_api::evidence::edep;
use rtdb_typed::filter::WitnessSelection;
use rtdb_typed::interest::{IndexedSelection, WitnessInterest};
use rtdb_typed::read::AnswerWitness;
use rtdb_adapter_api::typed as typed_wire;
use futures::StreamExt;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;
use crate::protocol::decode::data::{DecodedEraseStatus, DecodedPlanJoinOrder, DecodedRead};
#[cfg(test)]
use crate::protocol::{lower_data_submit, proto::SubmitRequest, dedicated_turn};
#[cfg(test)]
use crate::protocol::proto::ReadRequest;

use crate::protocol::pages::{
    TypedChangeSource, TypedChangesRead, frame_sealed_exactly, project_typed_changes, read_cut, sealed_exactly,
    typed_read_page,
};
use super::adapter_step::{self, ReadCutRefusalKind};
use super::writer_step::{Grant, WriterVerb, needs, verb_of};
pub use super::writer_step::WriterPurpose;
pub use rtdb_database::serving::PlannedJoinOrder;
use crate::verbs;
use crate::protocol::{
    ChangeFeedPort, DataSubmitError, database::to_wire, EraseAnswer, EraseStatus, FeedPage, FeedRead, Outcome, ReadStream,
    RowChangeResponse, SubmitAnswer, SubmitOrder, SubmitResult, WriteOutcome, WriterBinding, anomaly_refusal,
    proto::{self, refusal::Reason},
    receipt_submit,
    interests::{Admission, InterestId, InterestIndex, KeyedInterest},
    change_feed::WitnessAdvances,
    status::WriteRefused,
};
use rtdb_database::{MinCut, ReplicaRead};
use rtdb_value::coord::{DatabaseId, Version, WriterEpoch};
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, FeedPinRequest};
use crate::protocol::principal::{principal_pin_name, submit_principal};
use rtdb_auth::{AnswerRelease, Coverage, Principal, Right, RightSet};
use rtdb_trust::authorization::{Authorized, DatabaseTarget};
use rtdb_value::scope::ScopeFilter;
use rtdb_value::admission::ClientAdmissionTag;
use rtdb_domain::admission::WriteAdmission;
use rtdb_cell::handoff::HandToSuccessor;
use bijection_effects::{WallClock, WallTime};
use rtdb_database::delivery::cleared::Cleared;
use rtdb_database::feeds::AdapterReadDelivery;
use rtdb_database::read_progress::{FeedAdvance, FeedFamilyBasis, InflightBasis};
use rtdb_typed::submit::SubmitWork;
use rtdb_database::serving::{HostedDatabase, ServingAttachment};
use rtdb_tx::transact::LiveWitness;
use rtdb_index_witness::witness::WitnessEvidence;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::error::{Anomaly, Kind, NotFoundKind};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use rtdb_grpc::origin::RequestOrigin;
use rtdb_auth::chain::ChainAdmission;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod authority_step;
mod change_port;
mod publication;
mod change_feed;
pub(crate) use authority_step::LineageSwap;
use authority_step::{Change, Guard, Held, TagWithoutGrant, attributed, describes, guard, part_guards, reads_every_place, submits};
pub(crate) use change_feed::FeedPort;
use change_port::Lifecycle;
use change_feed::AttachedChanges;
pub(super) use publication::{PublicationTarget, target as publication_target};

/// A pool member's ingress: the replica of a database another node may write, for a bounded read, and the writer's
/// node for a writer call, a change feed and a linearizable read.
#[async_trait::async_trait]
pub trait AdapterIngress: Debug + Send + Sync {
    fn pool(&self) -> &str;

    /// Local pool member identity for operator diagnostics at page handoff.
    fn serving_node(&self) -> Option<String> { None }

    /// Opens a followed handle for a caller-bounded or writer-certified read.
    /// A caller-bounded read at a node may be relayed to a follower.
    async fn reader(
        &self, name: &str, principal: &Principal, origin: RequestOrigin, read: ReplicaRead,
    ) -> rtdb_value::error::Result<ReaderTarget>;

    async fn writer(&self, name: &str, principal: &Principal, origin: RequestOrigin, purpose: WriterPurpose) -> rtdb_value::error::Result<WriterTarget>;

    /// A replica here of a suspended database, and the read of its confirmed head. The caller is admitted as for
    /// [`Self::reader`]. `None` on a process that is no pool node.
    async fn suspended_reader(&self, _name: &str, _principal: &Principal) -> rtdb_value::error::Result<Option<SuspendedReader>> {
        Ok(None)
    }

    fn read_indexes(&self) -> Option<&dyn ReadIndexRouting> { None }
    fn family_member_routing(&self) -> Option<&dyn FamilyMemberRouting> { None }

    /// Revalidate the live name and provisioning before releasing each
    /// replica page, including caller-bounded reads without a writer index.
    async fn recheck_certified_read(
        &self, _name: &str, _database: DatabaseId, _principal: &Principal,
    ) -> rtdb_value::error::Result<()> {
        Err(Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "This process serves no replica read"))
    }
}

#[async_trait::async_trait]
pub trait FamilyMemberRouting: Send + Sync {
    async fn member_read_skew(&self, member: DatabaseId) -> rtdb_value::error::Result<Option<Duration>>;

    fn family_subject_history(
        &self, member: DatabaseId,
    ) -> rtdb_value::error::Result<rtdb_database::serving::FamilySubjectHistory>;

    async fn family_root(
        &self, name: &str, account: Option<rtdb_domain::tenant::TenantMember<'_>>,
        capability: &rtdb_trust::trust_roots::AdmittedCapability,
    ) -> rtdb_value::error::Result<(DatabaseId, rtdb_database::read_tokens::ReadTokens)>;

    async fn family_members(
        &self, roster: &mut rtdb_cell::pool_reads::FamilyRoster, visits: &mut u32, max_members: usize,
    ) -> rtdb_value::error::Result<Option<std::collections::BTreeSet<DatabaseId>>>;

    async fn family_member_pool(&self, member: DatabaseId) -> rtdb_value::error::Result<rtdb_domain::names::PoolName>;

    async fn admit_routed_family(
        &self, root: DatabaseId, root_name: Option<&str>, member: DatabaseId, home: &rtdb_domain::names::PoolName,
        account: Option<rtdb_domain::tenant::TenantMember<'_>>, coverage: &Coverage,
    ) -> rtdb_value::error::Result<()>;

    async fn admit_family_member(
        &self, member: DatabaseId, account: Option<rtdb_domain::tenant::TenantMember<'_>>, coverage: &Coverage,
    ) -> rtdb_value::error::Result<()>;

    async fn family_member_target(
        &self, member: DatabaseId, origin: RequestOrigin,
    ) -> rtdb_value::error::Result<FamilyMemberTarget>;
}

pub enum FamilyMemberTarget {
    Writer(WriterTarget),
    /// A parked or ended member read through a cut view, whose permit `hold` keeps until the page is served.
    Dormant { database: HostedDatabase, hold: Box<dyn Send + Sync> },
}

/// Placement for the pool node that initiates and certifies head reads.
#[async_trait::async_trait]
pub trait ReadIndexRouting: Send + Sync {
    /// Placement is an ingress decision. The writer can certify and count
    /// eligible demand even when its own membership view has no follower.
    fn has_read_followers(&self) -> bool;

    fn count_certified(&self, database: DatabaseId, now: bijection_effects::Tick) -> FollowerFanout;

    async fn certified_follower(
        &self, database: DatabaseId, fanout: FollowerFanout, origin: RequestOrigin,
    ) -> rtdb_value::error::Result<rtdb_identity::network_caps::CellChannel>;
}

#[derive(Clone, Copy)]
pub struct FollowerFanout {
    pub width: std::num::NonZeroU32,
    pub ticket: u64,
}

/// Where a bounded read runs.
pub enum ReaderTarget {
    /// On this member, from the followed replica of the database.
    /// Keep any local admission charge through delivery of the reply stream.
    Replica { attachment: Arc<HostedDatabase>, hold: Option<Box<dyn Send + Sync>> },
    /// On the follower the pool placed the database's reads on, over the peer relay.
    Peer(rtdb_identity::network_caps::CellChannel),
}

/// The parked head of a suspended database, which no writer certifies.
pub struct SuspendedReader {
    pub attachment: Arc<HostedDatabase>,
    pub read: ReplicaRead,
    pub hold: Box<dyn Send + Sync>,
}

pub enum WriterTarget {
    Local { catalog: String, hold: Box<dyn Send + Sync> },
    Peer(rtdb_identity::network_caps::CellChannel),
}

/// The database a read call is bound to.
#[derive(Clone)]
pub(crate) enum Reading {
    /// This node's catalog attachment, the database's writer here, which each delivered reply re-checks: it answers
    /// every read, a linearizable one at its confirmed head.
    Catalog(Arc<dyn ServingAttachment>),
    /// Through pool ingress, the followed replica of a database another node may write, bound to the one bounded read
    /// it may answer: at or above that read's cut, once the replica has applied it, never at the replica's own head.
    Replica { attachment: Arc<HostedDatabase>, read: ReplicaRead, name: String, signed_cut: Option<proto::SignedCut> },
}

impl Reading {
    fn name(&self) -> &str {
        match self {
            Self::Catalog(database) => database.name(),
            Self::Replica { name, .. } => name,
        }
    }

    /// The catalog attachment a read runs on, which each delivered reply re-checks; a replica has none.
    pub(crate) fn catalog(&self) -> Option<&Arc<dyn ServingAttachment>> {
        match self {
            Self::Catalog(database) => Some(database),
            Self::Replica { .. } => None,
        }
    }
}

/// What a call is bound to: the placed database whose ports it drives.
pub(crate) trait Serves: Send + Sync {
    fn database_name(&self) -> &str;
    fn serving(&self) -> &HostedDatabase;
}

impl Serves for Reading {
    fn database_name(&self) -> &str { self.name() }

    fn serving(&self) -> &HostedDatabase {
        match self {
            Self::Catalog(database) => database.placed(),
            Self::Replica { attachment, .. } => attachment.as_ref(),
        }
    }
}

impl Serves for Arc<dyn ServingAttachment> {
    fn database_name(&self) -> &str { self.as_ref().name() }

    fn serving(&self) -> &HostedDatabase { self.as_ref().placed() }
}

/// An admitted data call under its principal and writer epoch, bound to the database `D` once admitted on it.
pub(crate) struct Call<D> {
    pub(crate) monotonic: Arc<dyn bijection_effects::Monotonic>,
    wall: Arc<dyn WallClock>,
    database: D,
    capability_scope: Option<Authorized<DatabaseTarget>>,
    pub(crate) principal: Arc<Principal>,
    pub(crate) cancellation: CancellationToken,
    /// The writer epoch the call is bound to; `None` for a call under the database's own authority.
    pub(crate) writer_epoch: Option<u64>,
    pub(super) descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    /// Whether the verb table says that the verb of the call changes state ([`WriteCall::permit_change`]).
    changes: bool,

    /// Test only: where a race test holds a change poll between its captured page and its final scope check. Only
    /// [`Call::paused_after_capture`], itself test only, sets it.
    #[cfg(test)]
    captured: Option<Arc<Pause>>,
}

/// Test only: a point a call stops at until the test releases it, after telling the test it got there.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct Pause {
    pub(crate) ready: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

#[cfg(test)]
impl Pause {
    async fn hold(&self) {
        self.ready.notify_one();
        self.release.notified().await;
    }
}

/// The right that `call` opens its database with.
pub(super) fn right_of(grant: Grant) -> Right {
    match grant {
        Grant::Read => Right::Read,
        Grant::Write => Right::Write,
        Grant::HandoffWriter => Right::HandoffWriter,
        Grant::Erase => Right::Erase,
    }
}

/// A read call: bound to a catalog attachment or a pool reader.
pub(crate) type ReadCall = Call<Reading>;
/// A writer call: bound only to a catalog attachment, the one that serves the adapter's lifecycle verbs.
pub(crate) type WriteCall = Call<Arc<dyn ServingAttachment>>;

impl Call<()> {
    /// A call not yet bound to a database.
    pub(crate) fn unbound(
        monotonic: Arc<dyn bijection_effects::Monotonic>, wall: Arc<dyn WallClock>, principal: Arc<Principal>,
        cancellation: CancellationToken, writer_epoch: Option<u64>,
    ) -> Self {
        Self {
            monotonic, wall, database: (), capability_scope: None, principal, cancellation, writer_epoch,
            descendant_reader: None, changes: false,
            #[cfg(test)]
            captured: None,
        }
    }

    /// Test only: the call, holding each change poll at `pause` between its captured page and its final scope check.
    #[cfg(test)]
    pub(crate) fn paused_after_capture(self, pause: Arc<Pause>) -> Self {
        Self { captured: Some(pause), ..self }
    }

    /// A read call, under the right to read.
    pub(crate) fn bind_read(self, database: Reading) -> rtdb_value::error::Result<ReadCall> {
        self.bind(database, Right::Read)
    }

    /// A writer call, under the right that `call` needs.
    pub(super) fn bind_writer(self, database: Arc<dyn ServingAttachment>, call: WriterVerb) -> rtdb_value::error::Result<WriteCall> {
        let changes = verb_of(call).is_mutating();
        Ok(Call { changes, ..self.bind(database, right_of(needs(call).grant))? })
    }

    fn bind<D: Serves>(self, database: D, needed: Right) -> rtdb_value::error::Result<Call<D>> {
        let Self {
            monotonic, wall, database: (), capability_scope: _, principal, cancellation, writer_epoch, descendant_reader, changes,
            #[cfg(test)]
            captured,
        } = self;
        let capability_scope = capability_permit(&principal, database.serving(), RightSet::only(needed), wall.now())?;
        Ok(Call {
            monotonic, wall, database, capability_scope, principal, cancellation, writer_epoch, descendant_reader, changes,
            #[cfg(test)]
            captured,
        })
    }
}

fn held(principal: &Principal, name: &str) -> Held {
    let rights = principal.capability().map_or_else(|| principal.rights_on(name), |capability| capability.rights());
    Held {
        reads: rights.contains(Right::Read), writes: rights.contains(Right::Write), spans: rights.contains(Right::Span),
        hands_off: principal.may_handoff_writer(name), every_row: principal.reader_scope(name) == ScopeFilter::Unrestricted,
    }
}

/// What the capability of `principal` permits on the exact birth that `attachment` serves, in its pool. `None` for a configured
/// account, which has no capability. This is the one place where a data call compares a capability with its database.
fn capability_permit(
    principal: &Principal, attachment: &HostedDatabase, rights: RightSet, now: WallTime,
) -> rtdb_value::error::Result<Option<Authorized<DatabaseTarget>>> {
    let Some(capability) = principal.capability() else { return Ok(None) };
    let (pool, birth_key) = attachment.capability_scope().ok_or_else(|| {
        Anomaly::from_code(rtdb_principal::errors::CAPABILITY_TARGET, "The database birth and pool are unavailable")
    })?;
    capability.authorize_database(pool, attachment.database_id(), birth_key, attachment.explicit_ceilings(), rights, now).map(Some)
}

impl<D: Serves> Call<D> {
    /// Each interest uses its own bound authority. The delivery scope check confirms any named writer epoch.
    fn admit_every_place(&self, every: bool) -> Outcome<()> {
        if every && !reads_every_place(self.writer_epoch.is_some(), held(&self.principal, self.database.database_name())) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    /// Admits every one of `rights` on the database of the call, now, under the capability or the configured grant of the caller.
    /// A capability answers with its permit.
    fn authorize(&self, rights: RightSet) -> Outcome<Option<Authorized<DatabaseTarget>>> {
        let permit = capability_permit(&self.principal, self.attachment(), rights, self.wall.now()).map_err(|error| refusal_of(&error))?;
        if permit.is_none() {
            self.principal.authorize_scoped(self.database.database_name(), rights).map_err(|error| refusal_of(&error))?;
        }
        Ok(permit)
    }

    pub(crate) fn database_id(&self) -> DatabaseId { DatabaseId(self.attachment().database_id()) }

    /// The database the call is bound to.
    pub(crate) fn database(&self) -> &D { &self.database }

    /// The placed database the call drives.
    pub(super) fn attachment(&self) -> &HostedDatabase { self.database.serving() }

    pub(super) fn reader_scope(&self) -> ScopeFilter {
        match &self.capability_scope {
            Some(permit) => permit.reader_scope().clone(),
            None => self.principal.reader_scope(self.database.database_name()),
        }
    }

    /// Checks the current scope and reader authority (writer epoch lease and capability or configured credentials).
    pub(crate) async fn bound_scope(&self) -> Outcome<()> {
        self.scope_at(self.writer_epoch).await
    }

    async fn scope_at(&self, epoch: Option<u64>) -> Outcome<()> {
        if let Some(epoch) = epoch {
            self.attachment()
                .adapter_scope(epoch, self.principal.capability().map(|cap| cap.pool().as_str()))
                .await
                .map_err(|error| refusal_of(&error))?;
        }
        self.check_reader_authority().await
    }

    async fn check_reader_authority(&self) -> Outcome<()> {
        self.advance_reader_authority().await.map(drop)
    }

    async fn advance_reader_authority(&self) -> Outcome<Option<Authorized<DatabaseTarget>>> {
        let now = self.wall.now();
        self.principal
            .revalidate(rtdb_value::timestamp::Timestamp(now.as_micros()))
            .await
            .map_err(|error| refusal_of(&error))?;
        if let Some(capability) = self.principal.capability() {
            let unavailable = || Reason::Unauthorized(Default::default());
            let permit = self.capability_scope.as_ref().ok_or_else(unavailable)?;
            let attachment = self.attachment();
            let (pool, birth_key) = attachment.capability_scope().ok_or_else(unavailable)?;
            let advanced = permit.advance(capability, pool, attachment.database_id(), birth_key, self.wall.now())
                .map_err(|error| refusal_of(&error))?;
            return Ok(Some(advanced));
        }
        Ok(None)
    }

    pub(crate) async fn bound_scope_after_snapshot(&self, snapshot: bijection_effects::Tick) -> Outcome<()> {
        // The scope check can use a segment head lease. Its linearization point follows the captured data.
        assert!(snapshot <= self.monotonic.now(), "the data snapshot precedes the final scope check");
        self.bound_scope().await
    }

    /// Encodes (and seals under the capability's pool signer) the conservative X-7 keeper
    /// clock bounds (`policy_floor ∪ observed_clock_bounds`) governing `cut`'s database.
    /// Capability routes fail closed (`Unavailable`) if bounds or the pool signer are absent;
    /// configured-principal routes emit unsealed validated bounds.
    pub(crate) fn clock_bounds_evidence(&self, cut: &proto::Cut) -> Outcome<Option<proto::ClockBoundsEvidence>> {
        let Some(bounds) = self.database.serving().fleet_clock_bounds() else {
            return if self.principal.capability().is_some() {
                Err(Reason::Unavailable(proto::Empty {}))
            } else {
                Ok(None)
            };
        };
        if !bounds.is_valid() {
            return Err(Reason::Unavailable(proto::Empty {}));
        }
        let evidence = if let Some(capability) = self.principal.capability() {
            let signer = capability.pool_signer().ok_or(Reason::Unavailable(proto::Empty {}))?;
            rtdb_adapter_api::evidence::clock_bounds::seal(
                bounds, cut, capability.cell().as_str(), capability.pool().as_str(), &signer,
            ).map_err(|error| refusal_of(&error))?
        } else {
            rtdb_adapter_api::evidence::clock_bounds::encode_unsealed(bounds)
                .map_err(|error| refusal_of(&error))?
        };
        Ok(Some(evidence))
    }
}

/// A read's pages at one admitted cut, and the plaintext view that fences their delivery.
pub(crate) struct AdapterRead {
    pub(crate) chunks: ReadStream,
    pub(crate) delivery: Arc<dyn AdapterReadDelivery>,
}

/// Failure of a checked read, distinguishing pre-scan structural epoch refusals (which `DataService::read`
/// surfaces as gRPC statuses with typed refusal details) from in-stream `ReadReply::Refusal` reasons.
pub(crate) enum CheckedReadFailure {
    Reason(Reason),
    EpochMismatch(proto::refusal::EpochMismatch),
    EpochRefused { cut: proto::Cut, refusal: Anomaly },
}

impl From<Reason> for CheckedReadFailure {
    fn from(reason: Reason) -> Self { Self::Reason(reason) }
}

impl ReadCall {
    /// Claims the caller's current read authority for one page handed to transport: the exact capability, advanced
    /// now and bounded by its own window, or the configured account's current grant.
    pub(crate) async fn answer_release(&self) -> Outcome<AnswerRelease> {
        let Some(permit) = self.advance_reader_authority().await? else {
            let read = self.principal.configured_read(self.database.name()).map_err(|error| refusal_of(&error))?;
            return Ok(read.into_answer_release());
        };
        let capability = self.principal.capability().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
        permit.into_answer_release(capability, self.monotonic.now(), self.wall.now()).map_err(|error| refusal_of(&error))
    }

    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_value::coord::Cut> {
        self.check_reader_authority().await?;
        let scope = self.writer_epoch.map(|epoch| rtdb_typed::read::ReadIndexScope {
            epoch: WriterEpoch(epoch),
            pool: self.principal.capability().map(|capability| capability.pool().as_str().to_owned()),
        });
        self.attachment().adapter_read_index(scope).await.map_err(|error| refusal_of(&error))
    }

    pub(crate) async fn confirmed_fences(&self) -> Outcome<(
        rtdb_value::coord::TimedCut,
        rtdb_typed::fence::FenceIncarnation,
        rtdb_typed::fence::FenceRegister,
    )> {
        self.bound_scope().await?;
        let state = self.attachment().confirmed_fences().await.map_err(|error| refusal_of(&error))?;
        self.bound_scope().await?;
        Ok(state)
    }

    fn admit_describe(&self) -> Outcome<()> {
        if !describes(self.writer_epoch.is_some(), held(&self.principal, self.database.name())) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    pub(crate) async fn watch_index_coverage(
        &self, table: rtdb_typed::model::TableName, selected: &proto::IndexCoverageScope,
        after: Option<&proto::IndexCoverageCursor>, wait: Duration,
    ) -> Outcome<proto::WatchIndexCoverageReply> {
        use proto::watch_index_coverage_reply::State;
        use rtdb_database::feeds::AdapterReadEvidence;
        use rtdb_typed::{query::Answer, read::Read};

        self.admit_describe()?;
        self.bound_scope().await?;
        let until = self.monotonic.now().saturating_add(wait);
        let scope = self.reader_scope();
        let database = self.attachment();
        let mut applied = database.watch_applied().await;
        loop {
            // Subscribe before capture so a publication during the Describe is observed on the next turn.
            applied.mark_seen();
            let at = database.linearizable_head().await.map_err(|error| refusal_of(&error))?.cut().basis.position();
            let (read, delivery) = database.adapter_read(
                vec![Read::Describe { table: table.clone() }.into()], Some(at), AdapterReadEvidence::None,
                &scope, &self.cancellation, false,
            ).await.map_err(|error| read_cut_refusal(self.database_id(), Some(at), &error))?;
            let [answer] = read.answers.as_slice() else { return Err(Reason::Unavailable(proto::Empty {})); };
            let Answer::Described(description) = &answer.answer else { return Err(Reason::Unavailable(proto::Empty {})); };
            let staged = description.staged.iter().find(|stage| {
                stage.name == selected.index && stage.identity.as_slice() == selected.identity.as_ref()
                    && stage.owner.as_slice() == selected.lease_owner.as_ref()
            }).map(typed_wire::described_stage_to_wire);
            let revision = coverage_revision(at, read.incarnation, &read.coverage_publications, staged.as_ref());
            let cursor = proto::IndexCoverageCursor { scope: Some(selected.clone()), revision: revision.to_vec().into() };
            let state = match staged {
                None => Some(State::StageGone(proto::Empty {})),
                Some(stage) if after != Some(&cursor) => Some(State::Staged(stage)),
                Some(_) if self.monotonic.now() >= until => Some(State::Unchanged(proto::Empty {})),
                Some(_) => None,
            };
            if let Some(state) = state {
                let _grant = delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                self.bound_scope_after_snapshot(self.monotonic.now()).await?;
                return Ok(proto::WatchIndexCoverageReply { cursor: Some(cursor), state: Some(state) });
            }
            drop((read, delivery));
            tokio::select! {
                biased;
                changed = applied.local_changed() => changed.map_err(|error| refusal_of(&error))?,
                _ = self.monotonic.sleep_until(until) => {},
                _ = self.cancellation.cancelled() => return Err(Reason::Unavailable(proto::Empty {})),
            }
        }
    }

    pub(crate) async fn lookup_wakeup_layout(&self, id: uuid::Uuid) -> Result<rtdb_tx::transact::LayoutRead, Anomaly> {
        let scope = self.reader_scope();
        rtdb_typed::submit::wakeup_lane::require_read_scope(Some(&scope))?;
        self.attachment().lookup_wakeup_layout(id, submit_principal(&self.principal)).await
    }

    pub(crate) async fn wakeup_lane_for_firing(
        &self, firing: rtdb_typed::submit::wakeup_lane::WakeupFiring,
    ) -> Result<rtdb_typed::submit::wakeup_lane::WakeupLaneLookup<rtdb_typed::changes::WriterChangeCursor>, Anomaly> {
        let scope = self.reader_scope();
        rtdb_typed::submit::wakeup_lane::require_read_scope(Some(&scope))?;
        self.attachment().wakeup_lane_for_firing(firing, submit_principal(&self.principal)).await
    }

    pub(crate) async fn member_start(
        &self, wake: rtdb_typed::submit::wakeup_lane::MemberWake,
    ) -> Result<rtdb_typed::submit::wakeup_lane::MemberStart, Anomaly> {
        let scope = self.reader_scope();
        rtdb_typed::submit::wakeup_lane::require_read_scope(Some(&scope))?;
        self.attachment().member_start(wake, submit_principal(&self.principal)).await
    }

    pub(crate) async fn named_global_changes(
        &self, keys: &std::collections::BTreeSet<Vec<u8>>, after: Option<rtdb_typed::submit::global_changes::Cursor>,
    ) -> Result<(rtdb_typed::submit::global_changes::Page, rtdb_database::read_progress::AppliedProgress), Anomaly> {
        self.attachment().named_global_changes(keys, after, &self.reader_scope()).await
    }

    pub(crate) async fn observe_transitions(
        &self, body: proto::ObserveTransitionsRequest,
    ) -> Outcome<(Cleared<proto::ObserveTransitionsReply>, AnswerRelease)> {
        use rtdb_typed::replication::observation;
        use rtdb_value::error::BusyKind;
        let wire_error = |cause| match cause {
            rtdb_history::archive::Refusal::TooLarge => rtdb_adapter_api::status::busy_refusal(
                BusyKind::ResourceExhausted, Kind::Busy(BusyKind::ResourceExhausted).name(),
            ),
            _ => Reason::InvalidRequest(Default::default()),
        };
        self.bound_scope().await?;
        let rights = RightSet::only(Right::Read).with(Right::ReadProtected).with(Right::Export);
        let permit = self.authorize(rights)?.ok_or_else(|| Reason::Forbidden(Default::default()))?;
        if *permit.reader_scope() != ScopeFilter::Unrestricted {
            return Err(Reason::Forbidden(Default::default()));
        }
        let request: observation::Request = observation::from_wire(&body.selection).map_err(wire_error)?;
        let reading = self.attachment().observe_transitions(&request, permit.reader_scope(), &self.cancellation)
            .await.map_err(|error| refusal_of(&error))?;
        let answer = reading.render(|value| -> Outcome<_> {
            let bytes = observation::encode(&value).map_err(wire_error)?;
            let mut reply = proto::ObserveTransitionsReply { observation: bytes.into(), seal: Default::default() };
            pool_statement(&self.principal, |origin, signer| {
                rtdb_adapter_api::evidence::answer::seal_transitions(&mut reply, &body, origin, signer)
            })?;
            if reply.seal.is_empty() { return Err(Reason::Unavailable(Default::default())); }
            Ok(reply)
        })?;
        let cleared = answer.clear(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
        self.bound_scope_after_snapshot(self.monotonic.now()).await?;
        self.authorize(rights)?.ok_or_else(|| Reason::Forbidden(Default::default()))?;
        Ok((cleared, self.answer_release().await?))
    }

    pub(crate) async fn global_generations(
        &self, records: &[rtdb_typed::submit::GlobalRef], at: Option<u64>,
    ) -> Outcome<(Cleared<proto::ReadGlobalGenerationsReply>, AnswerRelease)> {
        self.bound_scope().await?;
        let database = self.database_id();
        let scope = self.reader_scope();
        let reading = self.attachment().adapter_read_global_generations(records, at, &scope, &self.cancellation)
            .await.map_err(|error| read_cut_refusal(database, at, &error))?;
        let answer = reading.render(|read| -> Outcome<_> {
            let cut = read_cut(database, &read)?;
            let answered = read.cut.basis.position();
            let sealed = if answered == 0 { None } else { Some(sealed_exactly(read.exact_seal.clone(), &cut)?) };
            let frame = read.frame.as_ref().map(crate::protocol::seal_evidence::frame_evidence).transpose()
                .map_err(|error| read_cut_refusal(database, Some(answered), &error))?;
            let evidence = proto::ReadCutEvidence { frame, ..crate::protocol::pages::cut_evidence(read.frame_digest, sealed) };
            let held = read.global_generations.ok_or_else(|| Reason::Unavailable(proto::Empty {}))?;
            let entries = held.entries.iter().map(|(record, generation)| {
                let record = typed_wire::global_ref_to_wire(record).map_err(|_| Reason::InvalidRequest(Default::default()))?;
                Ok(proto::read_global_generations_reply::Entry { record: Some(record), generation: generation.map(|at| at.0) })
            }).collect::<Outcome<_>>()?;
            let mut reply = proto::ReadGlobalGenerationsReply {
                cut: Some(cut), incarnation: held.incarnation.bytes().to_vec().into(),
                entries, evidence: Some(evidence), seal: Default::default(),
            };
            let asked = records.iter().map(typed_wire::global_ref_to_wire).collect::<Result<Vec<_>, _>>()
                .map_err(|_| Reason::InvalidRequest(Default::default()))?;
            pool_statement(&self.principal, |origin, signer| {
                rtdb_adapter_api::evidence::answer::seal_generations(&mut reply, &database.0, at, &asked, origin, signer)
            })?;
            Ok(reply)
        })?;
        let cleared = answer.clear(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
        self.bound_scope_after_snapshot(self.monotonic.now()).await?;
        Ok((cleared, self.answer_release().await?))
    }

    /// The writer's signature over a committed prefix that reaches `covers`. A replica answers with the one its read index
    /// carried; one bound to the caller's own cut holds none.
    pub(crate) async fn signed_cut(&self, covers: u64) -> Option<proto::SignedCut> {
        match &self.database {
            Reading::Catalog(_) => signed_cut(self.attachment(), covers, &self.cancellation).await,
            Reading::Replica { signed_cut, .. } => signed_cut.clone(),
        }
    }

    pub(crate) async fn place_census(
        &self, table: rtdb_typed::model::TableName, start: rtdb_typed::place_census::Start,
        limit: std::num::NonZeroUsize, pin_id: Option<u64>, report: &rtdb_typed::read::ReadReport,
    ) -> Outcome<(rtdb_typed::place_census::ObservedPage, Arc<dyn AdapterReadDelivery>)> {
        self.admit_census_footprint()?;
        self.admit_every_place(true)?;
        self.bound_scope().await?;
        let scope = self.reader_scope();
        let hold = pin_id.map(|id| principal_pin_name(&self.principal, id));
        let request = rtdb_typed::place_census::Request { table, start, limit, hold };
        let page = self.attachment().place_census(request, &scope, &self.cancellation, report).await
            .map_err(|error| refusal_of(&error))?;
        self.bound_scope().await?;
        Ok(page)
    }

    fn admit_census_footprint(&self) -> Outcome<()> {
        self.authorize(RightSet::only(Right::Read).with(Right::ReadFootprint)).map(drop)
    }

    /// Every query answered over its selected places at one admitted cut, with the plaintext view of the read as its
    /// delivery fence: on the writer's catalog attachment, the confirmed head, the admitted head at or above the min
    /// cut, or an exact position within the history window; on a replica, only the bounded read it was bound to. The
    /// lineage's erase ledgers apply as they do to every read. When the request carries a structural epoch expectation,
    /// it is checked at the selected cut before executing any query scan or page I/O. Unchecked: a read is served only
    /// through [`ReadCall::checked_read`] or [`ReadCall::checked_read_outcome`].
    async fn read(&self, request: DecodedRead) -> std::result::Result<AdapterRead, CheckedReadFailure> {
        use adapter_step::CutProof;
        use rtdb_database::feeds::AdapterReadEvidence;
        use rtdb_database::serving::CommittedReadOutcome;
        use rtdb_typed::filter::ValidSelect;

        let database = self.database_id();
        let at = request.at;
        // A whole-table series receipt requires a committed writer view,
        // even for a principal allowed to scan every place.
        if !adapter_step::all_place_series_admitted(
            request.records_all_place_series(), self.writer_epoch.is_some(),
            self.database.catalog().is_some(), at == typed_wire::ReadAt::Speculative,
        ) {
            return Err(Reason::Unauthorized(Default::default()).into());
        }
        let expect_epochs = request.epochs;
        let queries = request.queries?;
        if queries.iter().any(|query| query.query.is_describe()) {
            self.admit_describe()?;
        }
        self.admit_every_place(queries.iter().filter(|query| !query.query.is_describe()).flat_map(|query| query.query.predicates()).any(|predicate| predicate.every_place()))?;
        let tokens = self.attachment().read_tokens();
        let queries = crate::protocol::read_cursors::open_section_cursors(queries, &tokens).await?;
        let redeems_count = queries.iter().any(|query| matches!(query.shape, rtdb_typed::query::Shape::CountContributors(_)));
        let retained_refusal = |error: Anomaly| {
            if adapter_step::count_redemption_invalid_witness(
                redeems_count,
                error.is(&Kind::NotFound(NotFoundKind::CutRetired)),
                error.is(&Kind::Conflict(rtdb_value::error::ConflictKind::CutUndone)),
            ) {
                Reason::InvalidReadWitness(Default::default())
            } else {
                read_cut_refusal(database, at.exact(), &error)
            }
        };
        let fuse_queries: std::collections::BTreeMap<_, Vec<_>> = queries.iter().enumerate()
            .filter_map(|(index, query)| query.fuse_queries().map(|components| (index, components.collect())))
            .collect();
        let counts: Vec<bool> = queries.iter()
            .map(|query| matches!(query.shape, rtdb_typed::query::Shape::Count | rtdb_typed::query::Shape::CompleteCount)).collect();
        let complete_aggregates: Vec<_> = queries.iter()
            .map(|query| matches!(query.shape, rtdb_typed::query::Shape::CompleteGroups { .. } | rtdb_typed::query::Shape::LiveMin { .. })).collect();
        let selections: Vec<_> = queries.iter().map(|query| {
            (query.staged.is_empty() && !query.predicate.every_place())
                .then(|| (WitnessSelection::from(&query.predicate), query.predicate.exact_destinations().next().is_some()))
        }).collect();
        let read_evidence = if request.cut_evidence { AdapterReadEvidence::Exact } else { AdapterReadEvidence::None };
        let until = self.monotonic.now().saturating_add(request.wait);
        let scope = self.reader_scope();
        let record_answers = request.witness == AnswerWitness::Recorded;
        let unwitnessed = request.witness == AnswerWitness::Unasked;
        let (read, view, observed_epochs, speculative) = match (&self.database, at) {
            (Reading::Replica { .. }, typed_wire::ReadAt::Speculative) => return Err(Reason::NotSeat(proto::Empty {}).into()),
            (Reading::Catalog(_), typed_wire::ReadAt::Speculative) => {
                let (rows, view, generation, position) = self.attachment().adapter_read_speculative_columnar_bounded(
                    queries, self.writer_epoch, self.principal.capability().map(|capability| capability.pool().as_str()),
                    &scope, &self.cancellation, request.work.clone(), request.max_page_bytes,
                ).await.map_err(|error| read_cut_refusal(database, None, &error))?;
                (rows, view, None, Some(proto::SpeculativeReadHeader {
                    generation: Some(typed_wire::speculative_generation_to_wire(generation)), position,
                }))
            }
            (Reading::Replica { attachment, read, .. }, _) => {
                match attachment.adapter_read_replica_bounded(
                    queries, *read, until, read_evidence, &scope, &self.cancellation,
                    request.work.clone(), request.max_page_bytes, expect_epochs.as_ref(), record_answers,
                ).await.map_err(retained_refusal)? {
                    CommittedReadOutcome::Read(read) => (read.rows, read.delivery, read.observed_epochs, None),
                    CommittedReadOutcome::EpochMismatch { cut, mismatch, history_truncated, delivery } => {
                        delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                        let expected = expect_epochs.as_ref().ok_or(Reason::Internal(proto::Empty {}))?;
                        let wire_cut = crate::protocol::pages::timed_cut_to_wire(database, cut)?;
                        return Err(CheckedReadFailure::EpochMismatch(
                            rtdb_adapter_api::typed::epochs::epoch_mismatch_to_wire(
                                expected, &mismatch, Some(wire_cut), history_truncated,
                            ).ok_or(Reason::Internal(proto::Empty {}))?,
                        ));
                    }
                    CommittedReadOutcome::EpochRefused { cut, refusal, delivery } => {
                        delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                        let wire_cut = crate::protocol::pages::timed_cut_to_wire(database, cut)?;
                        return Err(CheckedReadFailure::EpochRefused { cut: wire_cut, refusal });
                    }
                }
            }
            (Reading::Catalog(_), typed_wire::ReadAt::AtLeast(position)) => {
                let min_cut = MinCut { position, until };
                match self.attachment().adapter_read_at_least_columnar_bounded(
                    queries, min_cut, read_evidence, &scope, &self.cancellation,
                    request.work.clone(), request.max_page_bytes, expect_epochs.as_ref(), record_answers,
                ).await.map_err(|error| read_cut_refusal(database, None, &error))? {
                    CommittedReadOutcome::Read(read) => (read.rows, read.delivery, read.observed_epochs, None),
                    CommittedReadOutcome::EpochMismatch { cut, mismatch, history_truncated, delivery } => {
                        delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                        let expected = expect_epochs.as_ref().ok_or(Reason::Internal(proto::Empty {}))?;
                        let wire_cut = crate::protocol::pages::timed_cut_to_wire(database, cut)?;
                        return Err(CheckedReadFailure::EpochMismatch(
                            rtdb_adapter_api::typed::epochs::epoch_mismatch_to_wire(
                                expected, &mismatch, Some(wire_cut), history_truncated,
                            ).ok_or(Reason::Internal(proto::Empty {}))?,
                        ));
                    }
                    CommittedReadOutcome::EpochRefused { cut, refusal, delivery } => {
                        delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                        let wire_cut = crate::protocol::pages::timed_cut_to_wire(database, cut)?;
                        return Err(CheckedReadFailure::EpochRefused { cut: wire_cut, refusal });
                    }
                }
            }
            (Reading::Catalog(_), typed_wire::ReadAt::Head | typed_wire::ReadAt::Exact(_)) => {
                match self.attachment().adapter_read_columnar_bounded(
                    queries, at.exact(), read_evidence, &scope, &self.cancellation,
                    request.work.clone(), request.max_page_bytes, expect_epochs.as_ref(), record_answers,
                ).await.map_err(retained_refusal)? {
                    CommittedReadOutcome::Read(read) => (read.rows, read.delivery, read.observed_epochs, None),
                    CommittedReadOutcome::EpochMismatch { cut, mismatch, history_truncated, delivery } => {
                        delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                        let expected = expect_epochs.as_ref().ok_or(Reason::Internal(proto::Empty {}))?;
                        let wire_cut = crate::protocol::pages::timed_cut_to_wire(database, cut)?;
                        return Err(CheckedReadFailure::EpochMismatch(
                            rtdb_adapter_api::typed::epochs::epoch_mismatch_to_wire(
                                expected, &mismatch, Some(wire_cut), history_truncated,
                            ).ok_or(Reason::Internal(proto::Empty {}))?,
                        ));
                    }
                    CommittedReadOutcome::EpochRefused { cut, refusal, delivery } => {
                        delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
                        let wire_cut = crate::protocol::pages::timed_cut_to_wire(database, cut)?;
                        return Err(CheckedReadFailure::EpochRefused { cut: wire_cut, refusal });
                    }
                }
            }
        };
        let mut read = read;
        let page = async {
            let cut = read_cut(database, &read)?;
            let answered = read.cut.basis.position();
            let (mut evidence, scan_opening) = if let Some(scan) = &read.scan {
                let (evidence, opening) = crate::protocol::pages::strict_scan_evidence(&read, scan)
                    .map_err(|error| read_cut_refusal(database, Some(answered), &error))?;
                (Some(evidence), opening)
            } else {
                let evidence = match adapter_step::cut_proof(matches!(read_evidence, AdapterReadEvidence::Exact), read.birth.is_some(), answered) {
                    CutProof::Omit => None,
                    CutProof::Birth => {
                        read.birth.as_deref().map(crate::protocol::pages::birth_cut_evidence).transpose()
                            .map_err(|error| read_cut_refusal(database, Some(answered), &error))?
                    }
                    CutProof::Frame { seal } => {
                        let exact = if seal { Some(sealed_exactly(read.exact_seal.clone(), &cut)?) } else { None };
                        let frame = read.frame.as_ref().map(crate::protocol::seal_evidence::frame_evidence).transpose()
                            .map_err(|error| read_cut_refusal(database, Some(answered), &error))?;
                        Some(proto::ReadCutEvidence { frame, ..crate::protocol::pages::cut_evidence(read.frame_digest, exact) })
                    }
                };
                (evidence, None)
            };
            if let Some(certificate) = evidence.as_mut().and_then(|evidence| evidence.certificate.as_mut())
                && !read.read_bindings.is_empty()
            {
                let required = || Reason::CertificateRequired(proto::refusal::CertificateRequired { cut: Some(cut.clone()) });
                let capability = self.principal.capability().ok_or_else(required)?;
                let signer = capability.pool_signer().ok_or_else(required)?;
                rtdb_adapter_api::evidence::read_selection::seal(
                    &cut, certificate, request.query_digest, &read.read_bindings,
                    capability.cell().as_str(), capability.pool().as_str(), &signer,
                ).map_err(|_| required())?;
            }
            if let Some(opening) = scan_opening
                && let Some(certificate) = evidence.as_ref().and_then(|evidence| evidence.certificate.as_ref())
                && let [rtdb_typed::read::TypedAnswer { answer: rtdb_typed::query::Answer::SectionRows { resume, .. }, .. }] =
                    read.answers.as_mut_slice()
                && let rtdb_typed::query::SectionPosition::StrictScan { predecessor, .. } = &mut resume.position
            {
                *predecessor = Some(rtdb_adapter_api::evidence::certificate::scan_predecessor(certificate, opening));
            }
            let mut witnesses = Vec::new();
            if adapter_step::should_collect_read_witnesses(unwitnessed, redeems_count, read.local_sections, speculative.is_some()) {
                let now = rtdb_value::timestamp::Timestamp(self.wall.now().as_micros());
                let expected = selections.into_iter().zip(counts).zip(complete_aggregates);
                for (number, (((selection, counted), complete), answer)) in expected.zip(&read.answers).enumerate() {
                    let recordable = read.recorded_answers.get(number).is_some_and(Option::is_some);
                    let uses_text = matches!(&answer.answer, rtdb_typed::query::Answer::Ranked(_) | rtdb_typed::query::Answer::Fused { .. });
                    let indexed_members = answer.read_footprint().and_then(|footprint| footprint.derived.as_ref())
                        .is_some_and(|footprint| footprint.memberships().next().is_some());
                    // A summary of named places uses the same pinned witness judgment across owners as an indexed selection. One that names
                    // dynamic place families pins their window together with any membership groups (R86).
                    let aggregate = answer.read_footprint().is_some_and(|footprint| footprint.aggregate_contributor_digest.is_some());
                    let placed_summary = adapter_step::placed_summary(
                        read.local_sections, speculative.is_some(), counted, aggregate,
                        selection.as_ref().is_some_and(|(selection, _)| !selection.every_place()),
                    );
                    if !adapter_step::complete_aggregate_witness_admitted(
                        complete, read.local_sections, indexed_members,
                        selection.as_ref().is_some_and(|(_, exact)| *exact), placed_summary,
                    ) {
                        return Err(Reason::InvalidReadWitness(Default::default()));
                    }
                    let witness = match (selection, answer.read_footprint().and_then(|footprint| footprint.derived.clone())) {
                        (Some((selection, exact_destinations)), Some(footprint))
                            if adapter_step::seal_selection(
                                read.local_sections, speculative.is_some(), indexed_members, exact_destinations, placed_summary,
                                (uses_text, answer.def.valid_time(), matches!(selection.valid, ValidSelect::At(_))),
                            ) =>
                        {
                            let evidence = WitnessEvidence::new(read.cut, read.incarnation, &scope, selection, footprint, now);
                            tokens.seal_witness(&evidence).await.map_err(|error| refusal_of(&error))?.map(|token| token.encode())
                        }
                        _ => None,
                    };
                    // A footprint above the inline token's cap is held, never dropped: the placed answer's held handle retains it
                    // across the owners, and a requested summary witness requires one of those two forms.
                    if adapter_step::missing_carrier(indexed_members, placed_summary, complete, witness.is_some(), recordable) {
                        return Err(Reason::InvalidReadWitness(Default::default()));
                    }
                    if adapter_step::empty_range_witness_refused(
                        matches!(answer.answer, rtdb_typed::query::Answer::EmptyRange { first_occupied: None }),
                        witness.is_some(),
                    ) {
                        return Err(Reason::InvalidReadWitness(Default::default()));
                    }
                    witnesses.push(witness);
                }
            }
            if adapter_step::speculative_cursor_refused(speculative.is_some(), read.answers.iter().any(answer_has_retained_cursor)) {
                return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "typed.speculative-retained-cursor".into() }));
            }
            let mut page = typed_read_page(cut, &read, evidence, (!unwitnessed).then_some(witnesses.as_slice()), &tokens).await?;
            if adapter_step::confirm_records(speculative.is_some(), unwitnessed, read.recorded_answers.len(), page.answers.len())
                .map_err(|_| Reason::InvalidReadWitness(Default::default()))?
            {
                let mut fuse_records = std::mem::take(&mut read.fuse_records);
                let records = std::mem::take(&mut read.recorded_answers);
                for (index, wire) in page.answers.iter_mut().enumerate() {
                    let Some(queries) = fuse_queries.get(&index) else { continue };
                    let Some(proto::answer::Answer::Fused(fused)) = &mut wire.answer else {
                        return Err(Reason::Internal(proto::Empty {}));
                    };
                    // record_pages issues one observation for a shared selection.
                    // It already binds every rank input and the combined membership.
                    let shared = records.get(index).is_some_and(Option::is_some);
                    let components = fuse_records.remove(&index);
                    if !adapter_step::fused_records(
                        fused.components.len(), queries.len(), shared, components.as_ref().map(|records| records.len()),
                        queries.iter().any(|query| query.predicate.has_membership()),
                    ) {
                        return Err(Reason::InvalidReadWitness(Default::default()));
                    }
                    if let Some(records) = components {
                        for ((component, record), query) in fused.components.iter_mut().zip(&records).zip(queries) {
                            if let Some(record) = record {
                                let observation = read.hold_answer(&tokens, record).await.map_err(|error| refusal_of(&error))?;
                                component.recorded_answer = observation.sealed.into();
                                component.answer_recipe = observation.recipe.into();
                            } else if query.predicate.has_membership() {
                                return Err(Reason::InvalidReadWitness(Default::default()));
                            }
                        }
                    }
                }
                if !fuse_records.is_empty() { return Err(Reason::InvalidReadWitness(Default::default())); }
                for (recorded, wire) in records.iter().zip(&mut page.answers) {
                    if let Some(recorded) = recorded {
                        let observation = read.hold_answer(&tokens, recorded).await.map_err(|error| refusal_of(&error))?;
                        wire.recorded_answer = observation.sealed.into();
                        wire.answer_recipe = observation.recipe.into();
                    }
                }
                read.confirm_answers(&tokens).await.map_err(|error| refusal_of(&error))?;
                for ((answer, wire), witness) in read.answers.iter().zip(&page.answers).zip(&witnesses) {
                    let has_memberships = answer.read_footprint().and_then(|footprint| footprint.derived.as_ref())
                        .is_some_and(|footprint| footprint.memberships().next().is_some());
                    if adapter_step::post_confirm_witness_missing(redeems_count, witness.is_some(), wire.recorded_answer.is_empty(), has_memberships) {
                        return Err(Reason::InvalidReadWitness(Default::default()));
                    }
                }
            }
            // Stamp only completed query work, before validation and delivery.
            // A relay forwards this page without substituting its own route.
            for work in &mut page.work {
                work.served_by_replica = Some(matches!(&self.database, Reading::Replica { .. }));
            }
            if let Some(cut) = page.cut.as_ref() {
                page.clock_bounds = self.clock_bounds_evidence(cut)?;
                if let Some(held) = request.signed_cut {
                    let at = cut.told().map_err(|_| Reason::Internal(proto::Empty {}))?.position;
                    page.signed_cut = self.signed_cut(at).await.map(|signed| held.without_held(signed));
                }
            }
            page.epochs = expect_epochs
                .as_ref()
                .zip(observed_epochs.as_ref())
                .map(|(expected, observed)| crate::protocol::epochs::epochs_to_wire(expected, observed))
                .transpose()?;
            page.speculative = speculative;
            Ok(page)
        }.await;
        if page.is_err() && request.work.enabled()
            && let Err(error) = view.grant(&self.cancellation).await
        {
            request.work.discard();
            return Err(refusal_of(&error).into());
        }
        let chunks: ReadStream = Box::pin(futures::stream::iter([Ok(page?)]));
        Ok(AdapterRead { chunks, delivery: view })
    }

    async fn check_read_scope(&self, speculative: bool, snapshot: Option<bijection_effects::Tick>) -> Outcome<()> {
        use authority_step::ReadScope;
        match authority_step::read_scope(speculative, snapshot) {
            ReadScope::Reader => self.check_reader_authority().await,
            ReadScope::Bound => self.bound_scope().await,
            ReadScope::Captured(at) => self.bound_scope_after_snapshot(at).await,
        }
    }

    /// The read's pages, checked against the call's scope before the read and, for each captured page, again after
    /// its snapshot: a page whose scope a successor fenced or a suspension narrowed after its capture is refused, never
    /// delivered. Preserves pre-scan structural epoch refusal kinds for `DataService::read`.
    pub(crate) async fn checked_read_outcome(
        self: Arc<Self>, request: DecodedRead,
    ) -> std::result::Result<AdapterRead, CheckedReadFailure> {
        let reading = self;
        let speculative = request.at == typed_wire::ReadAt::Speculative;
        reading.check_read_scope(speculative, None).await?;
        let work = request.work.clone();
        let read = match reading.read(request).await {
            Ok(read) => read,
            Err(failure) => {
                let scope = reading.check_read_scope(speculative, None).await;
                return Err(match authority_step::after_scope(failure, scope) {
                    Ok(failure) => failure,
                    Err(refusal) => {
                        work.discard();
                        CheckedReadFailure::Reason(refusal)
                    }
                });
            }
        };
        let chunks = read.chunks.then(move |chunk| {
            let reading = Arc::clone(&reading);
            let work = work.clone();
            async move {
                let snapshot = reading.monotonic.now();
                let scope = reading.check_read_scope(speculative, Some(snapshot)).await;
                match authority_step::after_scope(chunk, scope) {
                    Ok(chunk) => chunk,
                    Err(refusal) => {
                        work.discard();
                        Err(refusal)
                    }
                }
            }
        });
        Ok(AdapterRead { chunks: Box::pin(chunks), delivery: read.delivery })
    }

    /// The read's pages, checked against the call's scope before the read and, for each captured page, again after
    /// its snapshot.
    #[cfg(test)]
    pub(crate) async fn checked_read(self: Arc<Self>, request: DecodedRead) -> Outcome<AdapterRead> {
        self.checked_read_outcome(request).await.map_err(|failure| match failure {
            CheckedReadFailure::Reason(reason) => reason,
            CheckedReadFailure::EpochMismatch(mismatch) => Reason::EpochMismatch(mismatch),
            CheckedReadFailure::EpochRefused { cut, refusal } => {
                if refusal.is(&Kind::NotFound(NotFoundKind::CutRetired)) {
                    Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut) })
                } else {
                    refusal_of(&refusal)
                }
            }
        })
    }

    async fn execute_join_order_plan(
        &self,
        request: &DecodedPlanJoinOrder,
        scope: &ScopeFilter,
        report: &rtdb_typed::read::ReadReport,
    ) -> Outcome<rtdb_database::serving::PlannedJoinOrder> {
        let database = self.database_id();
        let until = self.monotonic.now().saturating_add(request.wait);
        match (&self.database, request.at) {
            (Reading::Replica { attachment, read, .. }, _) => attachment
                .plan_join_order_replica(*read, until, &request.plan_request, scope, &self.cancellation, report)
                .await
                .map_err(|error| read_cut_refusal(database, request.at.exact(), &error)),
            (Reading::Catalog(_), typed_wire::planning::PlanSelector::AtLeast(position)) => {
                let min_cut = MinCut { position, until };
                self.attachment()
                    .plan_join_order_at_least(min_cut, &request.plan_request, scope, &self.cancellation, report)
                    .await
                    .map_err(|error| read_cut_refusal(database, None, &error))
            }
            (
                Reading::Catalog(_),
                typed_wire::planning::PlanSelector::Head | typed_wire::planning::PlanSelector::Exact(_),
            ) => self
                .attachment()
                .plan_join_order(request.at.exact(), &request.plan_request, scope, &self.cancellation, report)
                .await
                .map_err(|error| read_cut_refusal(database, request.at.exact(), &error)),
        }
    }

    /// Plans a bounded multiway join order at the admitted cut under the same authority,
    /// replica suitability, cancellation, and post-snapshot scope recheck as typed reads.
    pub(crate) async fn plan_join_order(
        &self,
        request: &DecodedPlanJoinOrder,
        report: &rtdb_typed::read::ReadReport,
    ) -> Outcome<rtdb_database::serving::PlannedJoinOrder> {
        self.bound_scope().await?;
        let scope = self.reader_scope();
        if scope != ScopeFilter::Unrestricted {
            return Err(Reason::Unsupported(proto::refusal::Unsupported {
                feature: rtdb_principal::ROW_VISIBILITY.into(),
            }));
        }
        let planned = match self.execute_join_order_plan(request, &scope, report).await {
            Ok(planned) => planned,
            Err(reason) => {
                if let Err(refusal) = self.bound_scope().await {
                    report.discard();
                    return Err(refusal);
                }
                return Err(reason);
            }
        };
        let snapshot = self.monotonic.now();
        if let Err(refusal) = self.bound_scope_after_snapshot(snapshot).await {
            report.discard();
            return Err(refusal);
        }
        Ok(planned)
    }

    /// The row changes after the feed's position of each table its interests read, read at the head under the
    /// table's definition there, each interest's as its own scope reads them, matched through the feed's interest
    /// index and paged by batch, or the marker of the restore the position sits in.
    async fn poll_changes(
        &self, request: FeedRead<'_, ReadCall>, witness_head: Option<&rtdb_database::serving::AdapterWitnessHead>,
    ) -> Outcome<RowChangeResponse> {
        let database = self.database_id();
        let cut_evidence = request.open.cut_evidence;
        let mut cap = request.open.through;
        if cut_evidence {
            let head = self.attachment().admitted_feed_head().await.map_err(|error| refusal_of(&error))?;
            let inherited = HostedDatabase::inherited_page_end(&head, request.after, request.after_event.is_some());
            cap = cap.into_iter().chain(inherited).min();
        }
        let touched_rows = request.interests.tables().next().is_some() || request.interests.keyed().next().is_some();
        let source = AttachedChanges {
            attachment: self.attachment(), database, cancellation: &self.cancellation, cut_evidence,
        };
        let polled = if !touched_rows {
            use rtdb_database::feeds::AdapterChanges;
            let head = witness_head.ok_or(Reason::IncompleteHistory(proto::Empty {}))?;
            let progress = self.attachment().adapter_changes_progress(head, request.after, request.after_event.is_some(), cap,
                &request.interests.read_scopes()).await
                .map_err(|error| refusal_of(&error))?;
            match progress {
                AdapterChanges::Restored { past, cap_time } =>
                    RowChangeResponse::Restored { cap: past.cap(), at: past.at(), cap_time_micros: cap_time.map(|time| time.0) },
                AdapterChanges::Expired { end, time, restores } =>
                    return Err(crate::protocol::pages::cursor_expired(to_wire(database), end, time, restores)),
                AdapterChanges::Touches { through, times, owner_evidence, .. } => RowChangeResponse::Page(proto::RowChangePage {
                    edep_evidence: edep::encode(
                        owner_evidence.edep_at(Version(through)).map_err(|error| refusal_of(&error))?,
                        edep::Opening::SingleLog, through,
                    ).map_err(|error| refusal_of(&error))?,
                    certificate: None, frame: None, owner_complete_through: None, inherited: None,
                    after: request.after,
                    through: Some(proto::Cut {
                        database_id: to_wire(database), position: Some(through),
                        time_micros: times.get(&through).filter(|_| through > 0).map(|time| time.0),
                    }),
                    groups: Vec::new(), rows: Vec::new(), sealed: None,
                    after_event: request.after_event.cloned(), through_event: None,
                    range_completeness: Vec::new(),
                    // It answers no interest in rows, so it leaves none of their changes out.
                    left_out: Some(rtdb_adapter_api::typed::changes::left_out_to_wire(rtdb_typed::changes::LeftOut::Nothing)),
                }),
            }
        } else {
            let read = TypedChangesRead {
                interests: request.interests, after: request.after, through: cap, limit_groups: request.open.limit_groups,
                after_event: request.after_event, event_pages: request.open.event_limits, holds_nothing_at: request.holds_nothing_at,
            };
            project_typed_changes(&source, database, read).await?
        };
        #[cfg(test)]
        if let Some(pause) = &self.captured {
            pause.hold().await;
        }
        let RowChangeResponse::Page(mut page) = polled else { return Ok(polled) };
        // A partial row cursor can lag the last witness judgment. A replacement
        // head between them cannot attest a quiet interval for the latter.
        if let (Some(head), Some(after)) = (witness_head, request.witness_after)
            && head.cut().basis.position() < after
        {
            return Err(Reason::IncompleteHistory(proto::Empty {}));
        }
        if !touched_rows || request.open.event_limits.is_none() {
            source.seal_positioned_page(&mut page).await?;
        }
        Ok(RowChangeResponse::Page(page))
    }


}


impl WriteCall {
    /// The adapter's lifecycle verbs: only a catalog write call obtains them.
    fn lifecycle(&self) -> Lifecycle<'_> { Lifecycle::of(self.database.placed()) }

    pub(crate) async fn place_row(
        &self, table: &rtdb_typed::model::TableName, key: &[u8],
    ) -> Outcome<rtdb_value::cell::Cell> {
        self.bound_scope().await?;
        let head = self.attachment().linearizable_head().await.map_err(|error| refusal_of(&error))?;
        let cell = head.place_row(table, key).map_err(|error| refusal_of(&error))?;
        self.bound_scope().await?;
        Ok(cell)
    }

    /// Locates the serving writer and checks a scope when the caller supplied one for the binding itself.
    async fn bind_writer(&self, scope_epoch: Option<u64>) -> Outcome<WriterBinding> {
        let database = self.database_id();
        self.scope_at(scope_epoch).await?;
        let writer = self.attachment().adapter_writer(&self.cancellation).await;
        self.scope_at(scope_epoch).await?;
        let writer = writer.map_err(|error| refusal_of(&error))?;
        Ok(WriterBinding { database, db_log: writer.db_log, epoch: WriterEpoch(writer.epoch) })
    }

    pub(crate) async fn bind_submit_writer(&self) -> rtdb_value::error::Result<WriterBinding> {
        let database = self.database_id();
        let writer = self.attachment().adapter_submit_writer().await?;
        Ok(WriterBinding { database, db_log: writer.db_log, epoch: WriterEpoch(writer.epoch) })
    }

    fn span_for_guard(&self, every: bool) -> Outcome<bool> {
        match guard(every, self.writer_epoch.is_some(), held(&self.principal, self.database.name())) {
            Guard::Plain => Ok(false),
            Guard::Spanned => Ok(true),
            Guard::Refused => Err(Reason::Unauthorized(Default::default())),
        }
    }

    fn admit_writer_guard(&self, every: bool) -> Outcome<()> {
        if !part_guards(every, self.writer_epoch.is_some()) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    /// A submission's answer, with its definite error refusals settled in the pin register. This is where the adapter
    /// fixes an error refusal of a Submit as definitely not applied ([`WriteRefused::effect`]), so it is
    /// where the pins armed on the submission settle as its refusal settles them, and its key is fenced
    /// ([`Self::key_applied`]). An ambiguous error (`MayHaveApplied`) settles nothing: the pins wait for a definite
    /// answer to a retry under the same key, or for their fence. A refusal raised before the writer compares the key's
    /// receipt is ambiguous, whatever its reason.
    async fn submit_bound(
        &self, change: Change, writer: WriterBinding, order: SubmitOrder,
        decided: tokio::sync::oneshot::Sender<rtdb_typed::submit::Decided>,
        work: Option<SubmitWork>, fence_actor: Option<rtdb_typed::fence::FenceActor>,
    ) -> WriteOutcome<SubmitResult> {
        use crate::protocol::status::unsettled_submit;

        // A submit over the inline envelope has no transaction and settles nothing: Publish may still order its key.
        let retry_key = order.transaction.as_ref().ok().map(|transaction| transaction.retry_key().clone());
        let append = rtdb_tx::adapter::AppendMark::default();
        let outcome = self.submit_decided(&change, writer, order, decided, work, fence_actor, append.clone()).await;
        // A cancelled call leaves its work with the writer, which can still order it.
        let nothing_appended = !self.cancellation.is_cancelled() && !append.is_decided();
        match (outcome, retry_key) {
            (Err(refused), Some(retry_key)) => {
                let key = rtdb_typed::submit::receipt_key(&self.receipt_principal(), &retry_key);
                if refused.leaves_open(crate::protocol::Verb::Submit) || self.key_applied(&change, &key).await {
                    Ok(unsettled_submit(refused.into_reason(), nothing_appended))
                } else {
                    Err(refused)
                }
            }
            (outcome, _) => outcome.map(|result| result.of_exchange(nothing_appended)),
        }
    }

    /// Whether `key` applied after all, asked of the writer for a Submit or Publish that it refused for good. Such a refusal
    /// settles in the pin register (RTDB.Core.PinSettlement `refuse`): the writer logs `HistoryPinRequestRefused` for the
    /// key when a pin is armed on it, which frees the placements, keeps the recorded pins it would have released and fences the key, so no later retry under it applies and
    /// records a freed placement. If a receipt of the key recorded its placements first, the key applied after all and
    /// the answer becomes `MayHaveApplied`, which a retry under the key settles. If the writer cannot be reached the
    /// refusal stays as it was and the pins wait, armed, for a definite answer or their fence.
    async fn key_applied(&self, change: &Change, key: &rtdb_value::retry_identity::RetryIdentity) -> bool {
        matches!(self.lifecycle().change(change).refuse_pin_request(key.as_bytes().to_vec(), &self.cancellation).await, Ok(false))
    }

    /// One submission, resolved as one adapter operation in the database's ordered transaction pipeline under the
    /// authenticated principal, refused `Fenced` once `writer`'s epoch no longer holds the writer epoch. A typed submit
    /// carries erases by unit, so only a catalog write call submits.
    async fn submit_decided(
        &self, _change: &Change, writer: WriterBinding, order: SubmitOrder,
        decided: tokio::sync::oneshot::Sender<rtdb_typed::submit::Decided>,
        work: Option<SubmitWork>, fence_actor: Option<rtdb_typed::fence::FenceActor>, append: rtdb_tx::adapter::AppendMark,
    ) -> WriteOutcome<SubmitResult> {
        use crate::protocol::status::indeterminate_submit;
        use authority_step::SubmitFailure;

        let basis_generation = order.basis;
        let expected_epochs = order.epochs;
        let admit = || -> Outcome<_> {
            let mut transaction = order.transaction.map_err(DataSubmitError::reason)?;
            let (visibility, write_admission) = self.submit_admission(transaction.required_rights(), order.client_admission_tag)?;
            let fences = std::mem::take(&mut transaction.fences);
            let mut submit = transaction.bind(writer.db_log);
            submit.resolve_literal_unions();
            let turn = order.turn?;
            let writes = visibility.bound_authority() == rtdb_value::scope::BoundAuthority::Write;
            if !submits(writes, rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref())) {
                return Err(Reason::Unauthorized(Default::default()));
            }
            // A fence lineage and an owner counter belong to a stable actor; a principal without one writes neither.
            let fence_actor = authority_step::submit_actor(submit.needs_actor(), fence_actor)
                .map_err(|_| Reason::NoStableActor(proto::Empty {}))?;
            let every = submit.all_guards().filter_map(|guard| guard.predicate()).any(|predicate| predicate.every_place());
            let span = self.span_for_guard(every)?;
            Ok((visibility, write_admission, fences, submit, turn, fence_actor, span))
        };
        // The writer has not compared the key's receipt, so these refusals settle neither the key nor its armed pins.
        let (visibility, write_admission, fences, submit, turn, fence_actor, span) = match admit() {
            Ok(admitted) => admitted,
            Err(reason) => return Ok(indeterminate_submit(reason)),
        };
        let (epoch, serving) = authority_step::submission_epochs(self.writer_epoch, writer.epoch.0, basis_generation.is_some());
        let grant = submit_grant(&self.principal);
        let within = submit.within;
        let reserve_dedicated_turn_before = order.reserve_dedicated_turn_before;
        let options = rtdb_tx::adapter::AdapterSubmitOptions {
            is_writer_bound: self.writer_epoch.is_some(),
            serving_scope: serving.map(|current| rtdb_tx::adapter::SubmitScope {
                epoch: current,
                pool: self.principal.capability().map(|capability| capability.pool().as_str().to_owned()),
            }),
            require_dedicated_turn: super::publication_step::requires_turn(turn.attempt.is_some(), reserve_dedicated_turn_before.is_some()),
            basis_generation,
            generation_lease: order.generation_lease,
            fence_actor,
            decided: Some(decided),
            span,
            request: Some(order.request),
            commit_requirement: order.commit_requirement,
            epochs: expected_epochs.clone(),
            append,
        };
        let principal = self.receipt_principal();
        let retry_key = submit.retry_key.clone();
        let result = self.attachment()
            .adapter_submit_ordered(
                epoch, principal, submit, grant,
                visibility, turn, work, options, fences, order.custody_edep, write_admission, self.descendant_reader.clone(), &self.cancellation,
            ).await;
        let (receipt, exact) = match result {
            Ok(answer) => answer,
            Err(error) => {
                match authority_step::submit_failure(rtdb_database::errors::erase_acknowledged_late(&error), error.prior_use_unknown()) {
                    SubmitFailure::RecoverErase => {
                        return Ok(self.erased_late(writer.database, &principal, &retry_key, &error, order.commit_requirement).await);
                    }
                    SubmitFailure::Unsettled => return Ok(indeterminate_submit(unsettled_write_reason(writer.database, &error))),
                    SubmitFailure::Refusal => {}
                }
                if let Some((expected, mismatch)) = expected_epochs.as_ref()
                    .zip(rtdb_tx::adapter::EpochMismatch::of_anomaly(&error))
                {
                    return Err(WriteRefused::of(crate::protocol::epochs::mismatch_reason(expected, &mismatch, None, false), &error));
                }
                return Err(write_refused(&error));
            }
        };
        // Failure to disclose an ordered receipt cannot justify refusing a pin
        // or stamping a new refusal at the current head.
        let mut reply = match self.submit_receipt(writer.database, &receipt, exact, order.commit_requirement).await {
            Ok(reply) => reply,
            Err(reason) => return Ok(indeterminate_submit(reason)),
        };
        // It asks for a turn only after an assertion refused the submit unrecorded.
        self.add_conflict_reservation(epoch, principal, &retry_key, &receipt, within, reserve_dedicated_turn_before, &mut reply).await
            .map_err(WriteRefused::settled)?;
        Ok(reply)
    }

    /// The answer to a submit whose erase the writer found applied and could not acknowledge in time (`late`): the recorded
    /// decision under its own outcome. The writer compared the request with the receipt before it said so. While the
    /// decision cannot be read back the submit stays unsettled, and a retry under the key asks again.
    async fn erased_late(
        &self, database: DatabaseId, principal: &[u8; 32], retry_key: &rtdb_value::retry_identity::RetryIdentity, late: &Anomaly,
        requirement: rtdb_history::commit_proof::CommitRequirement,
    ) -> SubmitResult {
        use crate::protocol::status::indeterminate_submit;

        let recorded = match self.attachment().recorded_adapter_answer(principal, retry_key, requirement, &self.cancellation).await {
            Ok((receipt, exact)) => self.submit_receipt(database, &receipt, exact, requirement).await,
            Err(error) => match error.kind {
                // The erase withheld its own answer, which would tell of the rows it erased. Every retry hears the same.
                Kind::Conflict(rtdb_value::error::ConflictKind::RetryUnverifiable { position }) =>
                    Ok(SubmitResult::AnswerErased(proto::AnswerErased {
                        cut: Some(proto::Cut { database_id: to_wire(database), position: Some(position), time_micros: None }), ..Default::default()
                    })),
                _ => Err(unsettled_write_reason(database, &error)),
            },
        };
        match recorded {
            Ok(SubmitResult::Applied(applied)) => SubmitResult::ErasedLate(proto::ErasedLate {
                applied: Some(applied),
                acknowledge_by_micros: late.context.get("acknowledge-by").and_then(|value| value.as_i64()),
            }),
            // This erase or a later one removed the answer.
            Ok(answer @ SubmitResult::AnswerErased(_)) => answer,
            Ok(_) => indeterminate_submit(unsettled_write_reason(database, late)),
            Err(reason) => indeterminate_submit(reason),
        }
    }

    async fn add_conflict_reservation(
        &self, epoch: u64, principal: [u8; 32], retry_key: &rtdb_value::retry_identity::RetryIdentity, receipt: &rtdb_typed::submit::AdapterReceipt,
        within: Option<rtdb_typed::submit::HistoryWindow>, reserve_dedicated_turn_before: Option<Timestamp>, reply: &mut SubmitResult,
    ) -> Outcome<()> {
        let (Some(requested), SubmitResult::Refused { recorded_at: None, reason: Reason::AssertFailed(failed), .. }) =
            (reserve_dedicated_turn_before, reply)
        else {
            return Ok(());
        };
        let (conflict, incarnation) = self.seal_failed_guard(principal, retry_key, receipt).await
            .ok_or(Reason::IncompleteHistory(proto::Empty {}))?;
        let position = receipt.basis.position();
        let attachment = self.attachment();
        let scope = self.reader_scope();
        let evidence = attachment.read_tokens().open_reservation_conflict(
            &conflict, principal, &scope, incarnation, position..=position,
        ).await.map_err(|error| refusal_of(&error))?;
        let deadline = match within {
            Some(rtdb_typed::submit::HistoryWindow::Before(before) | rtdb_typed::submit::HistoryWindow::Between { before, .. }) =>
                requested.min(before),
            _ => requested,
        };
        let deadline = submit_grant(&self.principal).map_or(deadline, |grant| deadline.min(grant.expiry));
        let turn = attachment.redeem_adapter_conflict(epoch, evidence, deadline, &self.cancellation)
            .await.map_err(|error| refusal_of(&error))?;
        failed.dedicated_turn = Some(proto::DedicatedTurnGrant {
            ticket: Some(typed_wire::dedicated_turn_to_wire(&turn.ticket)),
            lease_micros: turn.lease_micros,
        });
        Ok(())
    }

    async fn seal_failed_guard(
        &self, principal: [u8; 32], retry_key: &rtdb_value::retry_identity::RetryIdentity, receipt: &rtdb_typed::submit::AdapterReceipt,
    ) -> Option<(Vec<u8>, u64)> {
        use rtdb_typed::{reservation::DecidingConflict, submit::{Evidence, Refusal}};
        use sha2::{Digest, Sha256};

        let Some(Evidence::Unrecorded(Refusal::AssertFailed { guard, .. })) = &receipt.adapter else { return None; };
        let failed = receipt.reservation_guard.as_ref()?;
        let attachment = self.attachment();
        let head = attachment.adapter_witness_head().await.ok()?;
        let incarnation = head.reservation_incarnation(receipt.basis)?;
        let scope = self.reader_scope();
        let attempt = Sha256::new_with_prefix(b"rtdb.reservation/conflicting-attempt/v1\0").chain_update(principal).chain_update(retry_key.as_bytes()).finalize().into();
        let evidence = DecidingConflict {
            database: receipt.basis.database_id(), principal, scope: scope.read_fingerprint(), incarnation,
            position: receipt.basis.position(), attempt, guard: *guard,
        };
        let sealed = attachment.read_tokens().seal_reservation_conflict(evidence, failed, &scope, |erasure, at| head.check_answer_erasure(erasure, at)).await.ok()?;
        Some((sealed, incarnation))
    }

    fn receipt_principal(&self) -> [u8; 32] {
        submit_principal(&self.principal)
    }

    /// The reply to `receipt`, with its own frame under that frame's Exact seal. It proves an applied batch and a recorded
    /// refusal alike: a caller that cannot check a refusal could not tell a lost write from a refused one.
    async fn submit_receipt(
        &self, database: DatabaseId, receipt: &rtdb_typed::submit::AdapterReceipt,
        exact: Option<rtdb_log::sealed_frame::SealedFrame>,
        requirement: rtdb_history::commit_proof::CommitRequirement,
    ) -> Outcome<SubmitResult> {
        let result = receipt_submit(database, receipt)?;
        if requirement == rtdb_history::commit_proof::CommitRequirement::KeeperQuorum
            && matches!(result, SubmitResult::Applied(_) | SubmitResult::Refused { recorded_at: Some(_), .. })
            && (receipt.decision.is_none() || exact.as_ref().is_none_or(|frame| frame.commit.held.is_none()))
        {
            return Err(Reason::Unavailable(proto::Empty {}));
        }
        match result {
            SubmitResult::Applied(applied) => {
                let cut = applied.cut.clone().ok_or(Reason::Unavailable(proto::Empty {}))?;
                let (sealed, frame, commit) = frame_sealed_exactly(exact, &cut)?;
                Ok(SubmitResult::Applied(proto::Applied { sealed: Some(sealed), frame: Some(frame), commit, ..applied }))
            }
            // The position is the answer. A frame that cannot be read or shown leaves it as RTDB's word and takes nothing back.
            SubmitResult::AnswerErased(answer) => Ok(SubmitResult::AnswerErased(
                exact.and_then(|exact| erased_evidence(database, &answer, exact)).unwrap_or(answer),
            )),
            SubmitResult::Refused { recorded_at: Some(cut), reason, site, effect, evidence: _, appended_nothing: _ } => {
                // A decision of an in-process caller signed no commitment, and its refusal stays unproved.
                let evidence = match receipt.decision {
                    Some(binding) => {
                        let (sealed, frame, commit) = frame_sealed_exactly(exact, &cut)?;
                        Some(proto::RecordedRefusalEvidence {
                            sealed: Some(sealed), frame: Some(frame), commit, replayed: receipt.replayed,
                            decision: Some(proto::DecisionEvidence { salt: Bytes::copy_from_slice(&binding.salt) }),
                        })
                    }
                    None => None,
                };
                Ok(SubmitResult::Refused { recorded_at: Some(cut), reason, site, effect, evidence, appended_nothing: false })
            }
            answered => Ok(answered),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn erase_pending_to_wire(
        &self,
        database: DatabaseId,
        erasure: [u8; 16],
        read_at: rtdb_value::coord::TimedCut,
        erased: proto::Cut,
        requested_at: Option<Timestamp>,
        target: Timestamp,
        erase_by: Timestamp,
        family_masked: bool,
        replica_unavailable_regions: std::collections::BTreeMap<String, Timestamp>,
    ) -> Outcome<EraseStatus> {
        let replica_unavailable = (!replica_unavailable_regions.is_empty()).then(|| proto::erase_pending::ReplicaUnavailable {
            regions: replica_unavailable_regions.into_iter().map(|(region, since)| proto::erase_pending::UnavailableRegion {
                region, since_micros: Some(since.0),
            }).collect(),
        });
        let mut pending = proto::ErasePending {
            erased: Some(erased), target_micros: target.0, erase_by_micros: erase_by.0, family_masked, replica_unavailable,
            requested_micros: requested_at.map(|at| at.0),
            evidence: Some(self.answer_evidence(read_at).await?),
        };
        pool_statement(&self.principal, |origin, signer| {
            rtdb_adapter_api::evidence::answer::seal_pending(&mut pending, &database.0, &erasure, origin, signer)
        })?;
        Ok(EraseStatus::Pending(pending))
    }

    #[allow(clippy::too_many_arguments)]
    async fn erase_unproven_to_wire(
        &self,
        database: DatabaseId,
        erasure: [u8; 16],
        read_at: rtdb_value::coord::TimedCut,
        erased: proto::Cut,
        requested_at: Option<Timestamp>,
        target: Timestamp,
        erase_by: Timestamp,
        held: u64,
        missing: std::collections::BTreeSet<rtdb_typed::purge::MissingLine>,
        may_remain: std::collections::BTreeMap<DatabaseId, Timestamp>,
    ) -> Outcome<EraseStatus> {
        let mut unproven = proto::EraseUnproven {
            erased: Some(erased), target_micros: target.0, erase_by_micros: erase_by.0,
            missing: missing.into_iter().map(missing_line_to_wire).collect(), held: Some(held),
            may_remain: may_remain.into_iter().map(|(database, since)| proto::erase_unproven::MayRemain {
                database_id: to_wire(database), since_micros: since.0,
            }).collect(),
            requested_micros: requested_at.map(|at| at.0),
            evidence: Some(self.answer_evidence(read_at).await?),
            listed: None,
        }.counted();
        pool_statement(&self.principal, |origin, signer| {
            rtdb_adapter_api::evidence::answer::seal_unproven(&mut unproven, &database.0, &erasure, origin, signer)
        })?;
        Ok(EraseStatus::Unproven(unproven))
    }

    fn seal_purged_outcome(&self, outcome: rtdb_typed::purge::PurgeOutcome) -> Outcome<EraseStatus> {
        let mut receipt = typed_wire::purge::to_wire(&outcome);
        self.seal_receipt(&mut receipt)?;
        if receipt.retired.is_some() { Ok(EraseStatus::Retired(receipt)) } else { Ok(EraseStatus::Purged(receipt)) }
    }

    /// The erasure id names the batch that recorded the erase, and the lifecycle port reads whether its erase job
    /// covered it.
    async fn erase_status_bound(&self, request: DecodedEraseStatus) -> Outcome<EraseAnswer> {
        let (position, ordinal) = request.operation.ok_or(Reason::InvalidRequest(Default::default()))?;
        let answered = self.lifecycle()
            .erase_status(position.0, ordinal, &self.cancellation).await
            .map_err(|error| {
                // Only this code says that no erase is recorded. A missing object or a retired cut says nothing of it.
                if error.code == rtdb_database::errors::UNKNOWN_ERASURE { Reason::NoDecision(proto::Empty {}) } else { refusal_of(&error) }
            })?;
        use rtdb_database::serving::{EraseStatusAnswer, EraseStatusRead};
        let EraseStatusRead { state, held_losses, holds, read_at, births } = match answered {
            EraseStatusAnswer::Recorded(read) => read,
            EraseStatusAnswer::IssuedByAncestor(issuer) => return Err(Reason::ErasureIssuedByAncestor(proto::refusal::ErasureIssuedByAncestor {
                issuer_database_id: issuer.map(to_wire),
            })),
        };
        let issuer_lineage = births.iter().map(crate::protocol::pages::birth_cut_evidence).collect::<Result<Vec<_>, _>>()
            .map_err(|error| refusal_of(&error))?;
        let cut_wire = |erased: rtdb_value::coord::TimedCut| proto::Cut {
            database_id: to_wire(rtdb_value::coord::DatabaseId(erased.basis.database_id())),
            position: Some(erased.basis.position()), time_micros: Some(erased.system_time.0),
        };
        let erasure = rtdb_typed::submit::erasure_id(position, ordinal);
        let status = match state {
            rtdb_typed::purge::ErasureState::Pending { erased, requested_at, target, erase_by, family_masked, replica_unavailable_regions } =>
                self.erase_pending_to_wire(request.database, erasure, read_at, cut_wire(erased), requested_at, target, erase_by, family_masked, replica_unavailable_regions).await?,
            rtdb_typed::purge::ErasureState::Unproven { erased, requested_at, target, erase_by, held, missing, may_remain } =>
                self.erase_unproven_to_wire(request.database, erasure, read_at, cut_wire(erased), requested_at, target, erase_by, held, missing, may_remain).await?,
            rtdb_typed::purge::ErasureState::Purged { erased, requested_at, observed, target, erase_by, evidence } =>
                self.seal_purged_outcome(rtdb_typed::purge::PurgeOutcome {
                    erasure: rtdb_typed::submit::erasure_id(position, ordinal), erased, requested_at, observed, target, erase_by, evidence,
                })?,
        };
        let held_losses = held_losses.map(held_losses_to_wire);
        let holds = holds.map(|holds| standing_holds_to_wire(holds, self.may_learn_names()));
        Ok(EraseAnswer { status, held_losses, holds, issuer_lineage })
    }

    /// The evidence of an answer read at `cut`, before its pool statement. The writer signed a tip at or past the cut after
    /// the answer was read, so its absence means only that this node could not obtain that signature.
    async fn answer_evidence(&self, cut: rtdb_value::coord::TimedCut) -> Outcome<proto::AnswerEvidence> {
        let at = cut.basis.position();
        let cut = crate::protocol::pages::timed_cut_to_wire(self.database_id(), cut)?;
        let signed_cut = signed_cut(self.attachment(), at, &self.cancellation).await;
        Ok(proto::AnswerEvidence { cut: Some(cut), signed_cut, seal: bytes::Bytes::new() })
    }

    /// Whether the caller may learn the names of what others hold here: wakeups, the census and pins. They belong to whoever
    /// may read the whole database.
    fn may_learn_names(&self) -> bool {
        held(&self.principal, self.database.database_name()).reads && self.reader_scope() == ScopeFilter::Unrestricted
    }

    /// Raises the database's history floor to the batch at `request.floor` and answers the raise sealed: where it went,
    /// the restorable floor in force after it, and what clamped it.
    async fn raise_floor_bound(&self, change: Change, requested: Version) -> WriteOutcome<proto::RaisedFloor> {
        let raise = self.lifecycle().change(&change)
            .raise_floor(requested.0, &self.cancellation).await
            .map_err(|error| write_refused(&error))?;
        let database = to_wire(self.database_id());
        let mut raised = proto::RaisedFloor {
            requested: raise.requested,
            raised_to: raise.raised_to,
            floor: Some(proto::Cut {
                database_id: database.clone(),
                position: Some(raise.floor.position),
                time_micros: raise.floor.time_micros,
            }),
            clamp: raise.clamp.map(|clamp| proto::FloorClamp {
                holder: floor_holder_to_wire(clamp.holder) as i32, at: clamp.at,
                pins: raise.pins.filter(|_| self.may_learn_names()).map(proto::HoldingPins::from),
            }),
            seal: bytes::Bytes::new(),
        };
        if let Some(capability) = self.principal.capability() {
            let signer = capability.pool_signer().ok_or_else(|| WriteRefused::open(Reason::Unavailable(proto::Empty {})))?;
            rtdb_adapter_api::evidence::floors::seal_raise(
                &mut raised, &database, capability.cell().as_str(), capability.pool().as_str(), &signer,
            ).map_err(|error| WriteRefused::open(refusal_of(&error)))?;
        }
        Ok(raised)
    }

    /// Seals `receipt` with the pool signer of the capability the call was admitted under, as row-due tickets are
    /// attested. A call under a configured principal, whose deployment has no pool signer, is answered unsealed; a
    /// capability call whose pool signer is not open here is refused Unavailable, to retry.
    fn seal_receipt(&self, receipt: &mut proto::PurgeReceipt) -> Outcome<()> {
        let Some(capability) = self.principal.capability() else { return Ok(()) };
        let signer = capability.pool_signer().ok_or(Reason::Unavailable(proto::Empty {}))?;
        rtdb_adapter_api::evidence::purge::seal(receipt, capability.cell().as_str(), capability.pool().as_str(), &signer)
            .map_err(|error| refusal_of(&error))
    }

    /// The departing epoch flushes and publishes its head, fences its segment and stops appending, so a submission
    /// still bound to it refuses `Fenced`. The reply names the departing writer's key and the successor's epoch, the
    /// head version the claim's seal installs. With `successor`, the deployment places that claim before the reply:
    /// the adapter client never chooses placement. The handoff stands whatever the claim's fate: a database whose
    /// successor never claims is woken again by the deployment's own timers.
    async fn handoff_bound(&self, _change: Change, predecessor: Option<WriterEpoch>, successor: Option<&HandToSuccessor>) -> WriteOutcome<(WriterEpoch, proto::Handoff)> {
        let handed = self.attachment()
            .adapter_handoff(predecessor.map(|epoch| epoch.0), &self.cancellation).await
            .map_err(|error| write_refused(&error))?;
        let next = handed.version.checked_add(1).ok_or_else(|| WriteRefused::open(Reason::EpochExhausted(proto::Empty {})))?;
        if let Some(successor) = successor {
            successor.handed_off(self.database_id().0, handed.version, handed.last_writer, &handed.schemas).await;
        }
        Ok((WriterEpoch(handed.epoch), proto::Handoff {
            cut: Some(proto::Cut {
                database_id: to_wire(self.database_id()),
                position: Some(handed.cut.basis.position()),
                time_micros: (handed.cut.basis.position() > 0).then_some(handed.cut.system_time.0),
            }),
            epoch: next,
            last_writer: Some(bytes::Bytes::copy_from_slice(&handed.last_writer)),
        }))
    }
}

/// The data ports of a writer call: each checks the call's scope before it drives the catalog attachment.
impl WriteCall {
    /// The status of an erase a typed submit recorded.
    pub(crate) async fn erase_status(&self, request: DecodedEraseStatus) -> Outcome<EraseAnswer> {
        self.authorize_submit(RightSet::only(Right::Erase))?;
        self.bound_scope().await?;
        self.erase_status_bound(request).await
    }

    /// Refuses a change under a verb that the verb table calls a read ([`authority_step::change`]).
    pub(super) fn permit_change(&self) -> Outcome<Change> {
        authority_step::change(self.changes).ok_or(Reason::Internal(proto::Empty {}))
    }

    /// Admits the change of an unkeyed verb: [`Self::permit_change`], then the call's scope. Nothing is ordered before it, so its
    /// refusal is settled.
    async fn admit_change(&self) -> WriteOutcome<Change> {
        let change = self.permit_change().map_err(WriteRefused::settled)?;
        self.bound_scope().await.map_err(WriteRefused::settled)?;
        Ok(change)
    }

    /// Refuses a swap of a fence lineage whose next ledger is this database, unless the caller writes every label of it.
    pub(super) fn permit_lineage_swap(&self, change: Change) -> Outcome<LineageSwap> {
        let every_label = self.principal.decision_visibility(self.database.name()).writes_every_label();
        authority_step::lineage_swap(change, every_label).ok_or(Reason::Forbidden(proto::Empty {}))
    }

    /// A raise of the database's history floor (spec/history.allium `RaiseFloor`).
    pub(crate) async fn raise_floor(&self, requested: Version) -> WriteOutcome<proto::RaisedFloor> {
        let change = self.admit_change().await?;
        self.raise_floor_bound(change, requested).await
    }

    /// One submission of the call's submit session, bound to `writer`.
    /// `fence_actor` is the authenticated stable actor that owns the principal's fence lineages, never a request field.
    pub(crate) async fn submit(
        &self, writer: WriterBinding, order: SubmitOrder, decided: tokio::sync::oneshot::Sender<rtdb_typed::submit::Decided>,
        fence_actor: Option<rtdb_typed::fence::FenceActor>,
    ) -> SubmitAnswer {
        // An unauthorized caller learns its reason and that the key is unsettled, never whether a receipt exists.
        let unsettled = |reason| SubmitAnswer {
            outcome: Ok(crate::protocol::status::unsettled_submit(reason, true)),
            work: None,
        };
        if let Err(reason) = self.check_reader_authority().await {
            return unsettled(reason);
        }
        let change = match self.permit_change() {
            Ok(change) => change,
            Err(reason) => return unsettled(reason),
        };
        if let Ok(transaction) = &order.transaction
            && let Err(reason) = self.authorize_submit(transaction.required_rights())
        {
            return unsettled(reason);
        }
        let basis = if order.report_work {
            self.attachment().admitted_feed_head().await.ok().map(|head| InflightBasis::of(&head))
        } else {
            None
        };
        let work = basis.as_ref().map(|_| SubmitWork::default());
        let outcome = self.submit_bound(change, writer, order, decided, work.clone(), fence_actor).await;
        let refusal = match &outcome {
            Err(refused) => Some(refused.reason()),
            Ok(SubmitResult::Refused { reason, .. }) => Some(reason),
            _ => None,
        };
        let refusal = refusal.map(|reason| match reason {
            Reason::ProtectedRowUnreadable(_) => authority_step::WorkRefusal::Protected,
            Reason::Unauthorized(_) => authority_step::WorkRefusal::Unauthorized,
            _ => authority_step::WorkRefusal::Other,
        });
        let work = match authority_step::refusal_work(basis, work, refusal) {
            Some((basis, work)) => {
                let attachment = self.attachment();
                let pool = self.principal.capability().map(|capability| capability.pool().as_str());
                if attachment.check_erased_since(&basis, &self.cancellation).await.is_ok()
                    && attachment.adapter_scope(writer.epoch.0, pool).await.is_ok()
                    && self.check_reader_authority().await.is_ok()
                {
                    Some(work.report())
                } else {
                    None
                }
            }
            None => None,
        };
        SubmitAnswer { outcome, work }
    }

    fn authorize_submit(&self, rights: RightSet) -> Outcome<Option<Authorized<DatabaseTarget>>> {
        if rights.contains(Right::Erase) {
            self.principal.require_erasure(self.database.name()).map_err(|error| refusal_of(&error))?;
        }
        self.authorize(rights)
    }

    /// The decision's row scope and the evidence the writer commits with its events. A capability Permit records
    /// its chain member, and a configured grant its grant id at the cell's recorded configured-policy revision, each
    /// with the client's tag. Only a node outside any cell records none, and it refuses a tag before any effect rather
    /// than commit the tag alone.
    fn submit_admission(
        &self, rights: RightSet, client_tag: Option<ClientAdmissionTag>,
    ) -> Outcome<(rtdb_value::scope::DecisionScope, Option<WriteAdmission>)> {
        let (visibility, provenance) = match self.authorize_submit(rights)? {
            Some(permit) => {
                let actor = self.principal.capability_actor().ok_or_else(|| Reason::Unauthorized(Default::default()))?;
                let (visibility, provenance) = permit.into_write_admission(actor).map_err(|error| refusal_of(&error))?;
                (visibility, Some(provenance))
            }
            None => {
                let provenance = self.principal.configured_provenance(self.database.name()).map_err(|error| refusal_of(&error))?;
                (self.principal.decision_visibility(self.database.name()), provenance)
            }
        };
        match attributed(provenance, client_tag) {
            Ok(held) => Ok((visibility, held.map(|(provenance, client_tag)| WriteAdmission { provenance, client_tag }))),
            Err(TagWithoutGrant) => Err(Reason::Unavailable(proto::Empty {})),
        }
    }

    /// The writer handoff, and the deployment's placement of the successor's claim, if it places one.
    pub(crate) async fn handoff(&self, predecessor: Option<WriterEpoch>, successor: Option<&HandToSuccessor>) -> WriteOutcome<(WriterEpoch, proto::Handoff)> {
        let change = self.admit_change().await?;
        self.handoff_bound(change, predecessor, successor).await
    }

    /// The history pin runs from the feed cursor's batch until `until`, named by the authenticated
    /// principal and the client's pin id, so that a retry names the same pin. A settlement names its submission by
    /// the key that submission's receipt is recorded under, scoped to the same principal, so the register settles the
    /// pin from that receipt. An account is scoped to the principal the same way, so holders never share a quota.
    pub(crate) async fn pin_feed(
        &self, request: FeedPinRequest, terms: rtdb_adapter_api::typed::FeedPinTerms,
    ) -> WriteOutcome<proto::Cut> {
        let change = self.admit_change().await?;
        let name = principal_pin_name(&self.principal, request.client_id);
        let principal = crate::protocol::principal::submit_principal(&self.principal);
        let terms = rtdb_history::history_pin::PinTerms {
            settling: terms.settlement.map(|settlement| {
                let key = rtdb_typed::submit::receipt_key(&principal, &settlement.retry_key);
                rtdb_history::history_pin::PinSettling {
                    request: rtdb_history::history_pin::settling_key(key.as_bytes()), on: settlement.on, fence: settlement.fence,
                }
            }),
            account: terms.account.map(|account| scoped_pin_account(&principal, &account)),
        };
        let recorded = self.lifecycle().change(&change)
            .pin_feed(name, request.after.0, request.until, request.class, terms, &self.cancellation).await
            .map_err(|error| write_refused(&error))?;
        Ok(proto::Cut {
            database_id: to_wire(request.database),
            position: Some(recorded.basis.position()),
            time_micros: Some(recorded.system_time.0),
        })
    }

    /// The bound database's pin register: each class's budget and its live members at a fresh keeper witness, and each
    /// quota account the caller names, scoped to its principal as its pins' accounts are, so it reads only its own.
    /// It names no other holder but the pin that keeps the oldest history, and that one only to a caller who may learn it.
    /// `named` are `accounts` as the caller sent them, which the pool statement binds.
    pub(crate) async fn pin_register(
        &self, accounts: Vec<rtdb_adapter_api::typed::FeedPinAccount>, named: &[proto::PinAccount],
    ) -> Outcome<(proto::PinRegister, proto::AnswerEvidence)> {
        self.bound_scope().await?;
        let principal = crate::protocol::principal::submit_principal(&self.principal);
        let asked: Vec<_> = accounts.into_iter().map(|account| rtdb_history::history_pin::PinAccountAsked {
            account: scoped_pin_account(&principal, &account),
            holder: account.holder,
        }).collect();
        let (mut register, read_at) = self.lifecycle().pin_register(&asked, &self.cancellation).await.map_err(|error| refusal_of(&error))?;
        if !self.may_learn_names() { register.holding = None; }
        let register = proto::PinRegister::from(register);
        let mut evidence = self.answer_evidence(read_at).await?;
        pool_statement(&self.principal, |origin, signer| {
            rtdb_adapter_api::evidence::answer::seal_register(&mut evidence, &register, &self.database_id().0, named, origin, signer)
        })?;
        Ok((register, evidence))
    }

    /// Releases the caller's feed pin. An absent pin succeeds.
    pub(crate) async fn release_feed_pin(&self, pin_id: u64) -> WriteOutcome<()> {
        let change = self.admit_change().await?;
        let name = principal_pin_name(&self.principal, pin_id);
        self.lifecycle().change(&change).release_pin(name, &self.cancellation).await.map_err(|error| write_refused(&error))
    }
}

/// A quota account as its holder names it, scoped to the authenticated principal: a pin request and a register read of
/// the same holder name the same account, and holders of different principals never share one.
fn scoped_pin_account(
    principal: &[u8; 32], account: &rtdb_adapter_api::typed::FeedPinAccount,
) -> rtdb_history::history_pin::PinAccount {
    rtdb_history::history_pin::PinAccount::of(&[principal.as_slice(), &account.holder].concat(), account.quota)
}

fn refusal_of(error: &Anomaly) -> Reason {
    anomaly_refusal(error).unwrap_or(Reason::Unavailable(proto::Empty {}))
}

/// The refusal of a write that the writer answered with `error`.
fn write_refused(error: &Anomaly) -> WriteRefused { WriteRefused::of(refusal_of(error), error) }

/// The holds as one caller may see them. Without `named` each kind stands once and says neither an enrollment nor a name.
fn standing_holds_to_wire(standing: rtdb_database::standing_holds::StandingHolds, named: bool) -> proto::EraseHolds {
    use proto::erase_holds::{CensusName, Hold, Wake, census_name::Name, hold::Held};
    use rtdb_database::standing_holds::{CensusEntry, StandingHold};
    let mut holds: Vec<_> = standing.holds.into_iter().map(|hold| Hold { held: Some(match hold {
        StandingHold::Wake { enrollment } => Held::Wake(Wake {
            enrollment: named.then(|| bytes::Bytes::copy_from_slice(enrollment.as_bytes())),
        }),
        StandingHold::Census(entry) => Held::Census(CensusName {
            name: named.then(|| match entry {
                CensusEntry::Counter(counter) => Name::Counter(counter),
                CensusEntry::Group(group) => Name::Group(group),
            }),
        }),
    }) }).collect();
    holds.dedup();
    proto::EraseHolds { holds, more: Some(standing.more) }
}

fn answer_has_retained_cursor(answer: &rtdb_typed::read::TypedAnswer) -> bool {
    use rtdb_typed::query::Answer;
    match &answer.answer {
        Answer::SectionRows { .. } | Answer::SectionAggregate { resume: Some(_), .. } => true,
        Answer::Ranked(page) | Answer::Nearest { page, .. } => page.resume.is_some(),
        Answer::Fused { page, .. } => page.resume.is_some(),
        Answer::Joined { resume, .. } => resume.is_some(),
        _ => false,
    }
}

fn floor_holder_to_wire(holder: rtdb_history::history_pin::FloorHolder) -> proto::FloorHolder {
    use rtdb_history::history_pin::FloorHolder;
    match holder {
        FloorHolder::Hold => proto::FloorHolder::Hold,
        FloorHolder::ScopedHold => proto::FloorHolder::ScopedHold,
        FloorHolder::PinnedCut => proto::FloorHolder::PinnedCut,
        FloorHolder::ForkBirth => proto::FloorHolder::ForkBirth,
        FloorHolder::TieGroup => proto::FloorHolder::TieGroup,
    }
}

fn missing_db_line(line: &rtdb_typed::purge::MissingLine) -> Option<(proto::erase_unproven::line::Kind, DatabaseId)> {
    use proto::erase_unproven::line::Kind;
    use rtdb_typed::purge::MissingLine;
    match *line {
        MissingLine::Files { database } => Some((Kind::Files, database)),
        MissingLine::Root { database } => Some((Kind::Root, database)),
        MissingLine::Search { database } => Some((Kind::Search, database)),
        MissingLine::Rewrite { database } => Some((Kind::Rewrite, database)),
        MissingLine::Disposal { database } => Some((Kind::Disposal, database)),
        MissingLine::Log { database } => Some((Kind::Log, database)),
        MissingLine::Images { database } => Some((Kind::Images, database)),
        _ => None,
    }
}

fn missing_line_to_wire(line: rtdb_typed::purge::MissingLine) -> proto::erase_unproven::Line {
    use proto::erase_unproven::{Line, line::Kind};
    use rtdb_typed::purge::MissingLine;
    if let Some((kind, database)) = missing_db_line(&line) {
        return Line { kind: kind as i32, database_id: Some(to_wire(database)), region: None };
    }
    let whole = |kind: Kind| Line { kind: kind as i32, database_id: None, region: None };
    match line {
        MissingLine::Audit => whole(Kind::Audit),
        MissingLine::Routers => whole(Kind::Routers),
        MissingLine::Recovery => whole(Kind::Recovery),
        MissingLine::Resolutions => whole(Kind::Resolutions),
        MissingLine::LostRegion { region } => Line { kind: Kind::LostRegion as i32, database_id: None, region: Some(region) },
        _ => whole(Kind::Undated),
    }
}

fn held_losses_to_wire(losses: rtdb_typed::held_losses::HeldLosses) -> proto::HeldLosses {
    use rtdb_typed::held_losses::LossKind;
    let kind = |kind: LossKind| match kind {
        LossKind::NotCopied => proto::held_losses::Kind::NotCopied as i32,
        LossKind::Removed => proto::held_losses::Kind::Removed as i32,
    };
    proto::HeldLosses {
        counted: losses.counted().iter().copied().map(kind).collect(),
        losses: losses.lines().iter().map(|line| proto::held_losses::Loss {
            hold: bytes::Bytes::copy_from_slice(line.hold.as_bytes()), kind: kind(line.kind), versions: Some(line.versions),
        }).collect(),
        omitted: Some(losses.omitted()), copies: Some(losses.copies()), outside: Some(losses.outside()),
        unfound: losses.unfound().to_vec(), unfound_omitted: Some(losses.unfound_omitted()), holds_digested: Some(losses.holds_digested()),
    }
}

/// A capability's expiry and independently granted erasure authority for writer order.
fn submit_grant(principal: &Principal) -> Option<rtdb_typed::submit::SubmitGrant> {
    principal.capability().map(|cap| rtdb_typed::submit::SubmitGrant {
        expiry: rtdb_value::timestamp::Timestamp(cap.expires_at().as_micros()),
        erases: cap.rights().contains(Right::Erase),
    })
}


/// Has the pool signer of the capability the call was admitted under state an answer. A call under a configured principal,
/// and one to a pool that has no signer, is answered without a statement; a capability call whose pool signer is not open
/// here is refused Unavailable, to retry.
fn pool_statement(
    principal: &Principal,
    state: impl FnOnce(rtdb_adapter_api::evidence::answer::Origin<'_>, &rtdb_trust::capability::PoolSigner) -> Result<(), Anomaly>,
) -> Outcome<()> {
    let Some(capability) = principal.capability() else { return Ok(()) };
    let Some(signer) = capability.stating_signer().map_err(|error| refusal_of(&error))? else { return Ok(()) };
    let origin = rtdb_adapter_api::evidence::answer::Origin { cell: capability.cell().as_str(), pool: capability.pool().as_str() };
    state(origin, &signer).map_err(|error| refusal_of(&error))
}

/// The writer's signature over a committed tip at or past `covers`. None where the attachment does not write the database or
/// could not seal its tip: the caller that asked for it decides whether to use the answer without it.
async fn signed_cut(attachment: &HostedDatabase, covers: u64, cancellation: &CancellationToken) -> Option<proto::SignedCut> {
    let tip = attachment.adapter_signed_tip(covers, cancellation).await.ok()??;
    crate::protocol::seal_evidence::signed_cut(&tip).ok()
}

fn unsealable_cut(cut: proto::Cut, inherited_through: Option<u64>) -> Reason {
    Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut), inherited_through })
}

fn coverage_revision(
    position: u64, incarnation: u64,
    publications: &[(u32, rtdb_value::coord::Version)],
    staged: Option<&proto::described::PreparedIndex>,
) -> [u8; 32] {
    use prost::Message as _;
    use sha2::{Digest as _, Sha256};

    let mut digest = Sha256::new();
    digest.update(b"rtdb.data.v1/index-coverage/v1\0");
    digest.update(position.to_be_bytes());
    digest.update(incarnation.to_be_bytes());
    digest.update((publications.len() as u64).to_be_bytes());
    for (shard, version) in publications {
        digest.update(shard.to_be_bytes());
        digest.update(version.0.to_be_bytes());
    }
    if let Some(staged) = staged {
        digest.update(staged.encode_length_delimited_to_vec());
    }
    digest.finalize().into()
}

#[cfg(test)]
#[test]
fn index_coverage_cursor_advances_with_a_catalog_publication_at_the_same_commit() {
    use rtdb_value::coord::Version;

    let stage = proto::described::PreparedIndex::default();
    let revision = |published| coverage_revision(5, 1, &[(rtdb_value::coord::HOME_OWNER, Version(published))], Some(&stage));
    assert_ne!(revision(7), revision(8));
    assert_eq!(revision(8), revision(8));
}

fn erased_frame_time(
    database: DatabaseId,
    position: u64,
    exact: &rtdb_log::sealed_frame::SealedFrame,
) -> std::result::Result<Timestamp, ()> {
    use rtdb_history::frame_facts::{AlignedFacts, FrameClock, FrameFacts};
    let exact_pos = exact.position().map_err(|_| ())?;
    let opening = exact.require_home_cut(rtdb_value::coord::Cut::new(database.0, position), exact_pos, &AlignedFacts).map_err(|_| ())?;
    match AlignedFacts.clock(&opening).map_err(|_| ())? {
        FrameClock::Batch(time) => Ok(time),
        _ => Err(()),
    }
}

/// Why a write whose key may hold a decision got no answer. A retained receipt whose cut the history floor has passed
/// names that cut, the one its decision committed at.
/// `answer` with the frame at its position, whose header signs the cut's time.
fn erased_evidence(
    database: DatabaseId, answer: &proto::AnswerErased, exact: rtdb_log::sealed_frame::SealedFrame,
) -> Option<proto::AnswerErased> {
    let base_cut = answer.cut.as_ref()?;
    let Ok(told) = base_cut.told() else { return None };
    let Ok(time) = erased_frame_time(database, told.position, &exact) else { return None };
    let cut = proto::Cut { time_micros: Some(time.0), ..base_cut.clone() };
    let Ok((sealed, frame, commit)) = frame_sealed_exactly(Some(exact), &cut) else { return None };
    Some(proto::AnswerErased { cut: Some(cut), sealed: Some(sealed), frame: Some(frame), commit })
}

fn unsettled_write_reason(database: DatabaseId, error: &Anomaly) -> Reason {
    if let Some(lost) = rtdb_typed::changes::LostHistory::of_anomaly(error) {
        return Reason::HistoryLost(typed_wire::changes::keyed::lost_history_to_wire(lost));
    }
    if rtdb_database::errors::nothing_lost(error) { return Reason::NothingLost(proto::Empty {}); }
    if error.is(&Kind::NotFound(NotFoundKind::CutRetired))
        && let Some(position) = error.context.get("position").and_then(|value| value.as_u64())
    {
        let time_micros = error.context.get("system-time").and_then(|value| value.as_i64());
        return Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(proto::Cut { database_id: to_wire(database), position: Some(position), time_micros }),
        });
    }
    crate::protocol::status::reason_for_anomaly(error)
}

fn cut_refusal_for_kind(
    database: DatabaseId,
    at: Option<u64>,
    refused: Option<u64>,
    seal_pos: Option<u64>,
    error: &Anomaly,
    kind: ReadCutRefusalKind,
) -> Reason {
    let cut = |position| proto::Cut { database_id: to_wire(database), position: Some(position), time_micros: None };
    match kind {
        ReadCutRefusalKind::CertificateRequired => {
            let position = error.context.get("cut").and_then(|value| value.as_u64()).or(at);
            Reason::CertificateRequired(proto::refusal::CertificateRequired { cut: position.map(cut) })
        }
        ReadCutRefusalKind::SealUnavailable => {
            Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: seal_pos.map(cut) })
        }
        ReadCutRefusalKind::CutRetired => match refused.or(at) {
            Some(position) => Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut(position)) }),
            None => refusal_of(error),
        },
        ReadCutRefusalKind::CutUnsealable => match at.or(refused) {
            Some(position) => {
                let inherited = error.context.get(rtdb_database::serving::INHERITED_THROUGH).and_then(|value| value.as_u64());
                unsealable_cut(cut(position), inherited)
            }
            None => refusal_of(error),
        },
        ReadCutRefusalKind::Other => refusal_of(error),
    }
}

fn read_cut_refusal(database: DatabaseId, at: Option<u64>, error: &Anomaly) -> Reason {
    let refused = error.context.get("position").and_then(|value| value.as_u64());
    let seal_pos = at.or(refused);
    let kind = adapter_step::read_cut_refusal_kind(
        rtdb_database::errors::needs_cut_certificate(error),
        rtdb_database::errors::seal_unavailable(error),
        seal_pos.is_some(),
        matches!(error.kind, Kind::NotFound(NotFoundKind::CutRetired)),
        matches!(error.kind, Kind::NotFound(NotFoundKind::CutUnsealable)),
    );
    cut_refusal_for_kind(database, at, refused, seal_pos, error, kind)
}

#[cfg(test)]
mod tests {
    use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, RightSet};
    use rtdb_budget::memory::MemoryBudget;

    use super::*;


    #[test]
    fn a_read_keeps_its_snapshot_and_only_a_current_scope_can_reveal_its_outcome() {
        use authority_step::{ReadScope, after_scope, read_scope};
        assert_eq!(read_scope(false, None::<u8>), ReadScope::Bound);
        assert_eq!(read_scope(false, Some(7)), ReadScope::Captured(7));
        assert_eq!(read_scope(true, Some(7)), ReadScope::Reader);
        assert_eq!(after_scope(Err::<(), _>(3), Err(5)), Err(5));
        assert_eq!(after_scope(Err::<(), _>(3), Ok::<_, u8>(())), Ok(Err(3)));
    }

    #[test]
    fn a_placed_summary_needs_committed_evidence_and_ranked_valid_time_needs_an_instant() {
        use adapter_step::{CutProof, cut_proof, missing_carrier, placed_summary, seal_selection};
        assert_eq!(cut_proof(true, false, 0), CutProof::Frame { seal: false });
        assert_eq!(cut_proof(true, false, 1), CutProof::Frame { seal: true });
        assert_eq!(cut_proof(true, true, 1), CutProof::Birth);
        assert_eq!(cut_proof(false, true, 1), CutProof::Omit);
        let summary = placed_summary(false, false, true, false, true);
        assert!(summary);
        assert!(!placed_summary(false, true, true, false, true));
        assert!(!seal_selection(false, false, false, false, summary, (true, true, false)));
        assert!(seal_selection(false, false, false, false, summary, (true, true, true)));
        assert!(missing_carrier(false, summary, false, false, false));
        assert!(!missing_carrier(false, summary, false, false, true));
    }

    #[test]
    fn a_fused_membership_uses_one_shared_or_one_per_component_record_list() {
        use adapter_step::{InvalidRecords, confirm_records, fused_records};
        assert_eq!(confirm_records(true, false, 1, 2), Ok(false));
        assert_eq!(confirm_records(false, false, 1, 2), Err(InvalidRecords));
        assert_eq!(confirm_records(false, false, 0, 2), Ok(true));
        assert!(fused_records(2, 2, true, None, true));
        assert!(fused_records(2, 2, false, Some(2), true));
        assert!(!fused_records(2, 2, true, Some(2), true));
        assert!(!fused_records(2, 2, false, Some(1), true));
        assert!(!fused_records(2, 2, false, None, true));
    }

    #[test]
    fn a_submit_orders_at_the_requested_epoch_and_checks_the_current_writer() {
        use authority_step::{MissingActor, SubmitFailure, submission_epochs, submit_actor, submit_failure};
        assert_eq!(submission_epochs(Some(7), 11, false), (7, Some(11)));
        assert_eq!(submission_epochs(None, 11, true), (11, Some(11)));
        assert_eq!(submission_epochs(None, 11, false), (11, None));
        assert_eq!(submit_actor(true, None::<u8>), Err(MissingActor));
        assert_eq!(submit_actor(true, Some(12)), Ok(Some(12)));
        assert_eq!(submit_actor(false, Some(12)), Ok(None));
        assert_eq!(submit_failure(true, true), SubmitFailure::RecoverErase);
        assert_eq!(submit_failure(false, true), SubmitFailure::Unsettled);
        assert_eq!(submit_failure(false, false), SubmitFailure::Refusal);
    }

    #[test]
    fn protected_refusals_never_return_work_even_with_an_admitted_basis() {
        use authority_step::{WorkRefusal, refusal_work};
        for refusal in [None, Some(WorkRefusal::Unauthorized), Some(WorkRefusal::Protected)] {
            assert_eq!(refusal_work(Some(1), Some(2), refusal), None);
        }
        assert_eq!(refusal_work(None::<u8>, Some(2), Some(WorkRefusal::Other)), None);
        assert_eq!(refusal_work(Some(1), Some(2), Some(WorkRefusal::Other)), Some((1, 2)));
    }

    #[test]
    fn a_caller_who_may_not_read_learns_the_kind_of_each_hold_and_no_name() {
        use proto::erase_holds::{CensusName, Hold, Wake, hold::Held};
        use rtdb_database::standing_holds::{CensusEntry, StandingHold, StandingHolds};

        let standing = StandingHolds {
            holds: [
                StandingHold::Wake { enrollment: uuid::Uuid::from_u128(1) }, StandingHold::Wake { enrollment: uuid::Uuid::from_u128(2) },
                StandingHold::Census(CensusEntry::Counter("rows".into())), StandingHold::Census(CensusEntry::Group("rows".into())),
            ].into(),
            more: true,
        };
        let kinds = vec![
            Hold { held: Some(Held::Wake(Wake { enrollment: None })) }, Hold { held: Some(Held::Census(CensusName { name: None })) },
        ];
        assert_eq!(standing_holds_to_wire(standing.clone(), false), proto::EraseHolds { holds: kinds, more: Some(true) });
        let named = standing_holds_to_wire(standing, true);
        assert_eq!(named.holds.len(), 4);
        assert!(named.holds.iter().all(|hold| match hold.held.as_ref().unwrap() {
            Held::Wake(wake) => wake.enrollment.is_some(),
            Held::Census(census) => census.name.is_some(),
        }));
    }

    #[test]
    fn a_submit_decodes_a_dedicated_turn_ticket() {
        use prost::Message as _;
        use rtdb_typed::reservation::Ticket;

        assert_eq!(dedicated_turn(None).unwrap(), Default::default());
        for (sequence, lapse) in [(1, i64::MIN), (2, 0), (u64::MAX, i64::MAX)] {
            let issued = Ticket::new(*b"0123456789abcdef", sequence, Timestamp(lapse));
            let bytes = typed_wire::dedicated_turn_to_wire(&issued).encode_to_vec();
            let wire = proto::DedicatedTurnTicket::decode(bytes.as_slice()).unwrap();
            let received = dedicated_turn(Some(&wire)).unwrap().attempt.unwrap();
            assert_eq!(received, issued);
            assert_eq!(typed_wire::dedicated_turn_to_wire(&received), wire);
        }
        let ticket = Ticket::new([1; 16], 4, Timestamp(30));
        let wire = typed_wire::dedicated_turn_to_wire(&ticket);
        assert_eq!(dedicated_turn(Some(&wire)).unwrap().attempt, Some(ticket));
        for malformed in [
            proto::DedicatedTurnTicket { sequence: 0, ..wire.clone() },
            proto::DedicatedTurnTicket { lapse_micros: None, ..wire.clone() },
            proto::DedicatedTurnTicket { database_id: bytes::Bytes::from_static(&[1; 17]), ..wire.clone() },
            proto::DedicatedTurnTicket { database_id: bytes::Bytes::from_static(&[1; 15]), ..wire },
        ] {
            assert!(matches!(dedicated_turn(Some(&malformed)), Err(Reason::InvalidRequest(_))));
        }
    }

    #[test]
    fn a_retired_min_cut_is_named_in_the_read_refusal() {
        let database = DatabaseId([2; 16]);
        let refused = Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The requested cut is retired")
            .with_context("position", 7u64.into());
        assert_eq!(read_cut_refusal(database, None, &refused), Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(proto::Cut { database_id: to_wire(database), position: Some(7), time_micros: None }),
        }));
    }

    #[test]
    fn a_write_whose_receipt_outlived_its_cut_names_that_cut() {
        let database = DatabaseId([2; 16]);
        let retired = Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The cut is below the history floor")
            .with_context("position", 7u64.into()).with_context("system-time", 9i64.into()).with_prior_use_unknown();
        assert_eq!(unsettled_write_reason(database, &retired), Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(proto::Cut { database_id: to_wire(database), position: Some(7), time_micros: Some(9) }),
        }));
        for reason in [rtdb_typed::changes::LossReason::BelowFloor, rtdb_typed::changes::LossReason::Inherited] {
            let lost = rtdb_typed::changes::LostHistory { through: rtdb_value::coord::Version(6), reason };
            let Reason::HistoryLost(wire) = unsettled_write_reason(database, &lost.named_in(retired.clone())) else {
                panic!("a firing that has to give up history learns what");
            };
            assert_eq!(typed_wire::changes::keyed::lost_history(&wire).unwrap(), lost);
        }
        let kept = Anomaly::from_code(rtdb_writer::errors::NOTHING_LOST, "not lost");
        assert_eq!(unsettled_write_reason(database, &kept), Reason::NothingLost(proto::Empty {}));
        let other = Anomaly::from_code(rtdb_database::errors::UNAVAILABLE, "stopped").with_prior_use_unknown();
        assert_eq!(unsettled_write_reason(database, &other), crate::protocol::status::reason_for_anomaly(&other));
    }

    async fn call(writer_epoch: Option<u64>) -> Call<()> {
        let auth = Authenticator::open(
            AuthConfig::Disabled, MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None,
        ).await.unwrap();
        Call::unbound(
            rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
            auth.configured_named(rtdb_auth::UserName::new("client").unwrap()).unwrap(),
            CancellationToken::new(), writer_epoch,
        )
    }

    async fn configured_for_orders(user: &str, rights: RightSet, memory: &Arc<MemoryBudget>) -> Arc<Principal> {
        granted_on_orders(user, PolicyGrant::rights(rights), memory).await
    }

    async fn granted_on_orders(user: &str, grant: PolicyGrant, memory: &Arc<MemoryBudget>) -> Arc<Principal> {
        let auth = Authenticator::open(AuthConfig::UserList {
            users: [(user.to_owned(), rtdb_auth::LocalAccount::new(PasswordHash::BCrypt("$2y$04$bZE2x3EFl5/PyaiWqtN86.5/DQFsDWoUnWAyEPpiT6oJDUpWxzhq.".into()), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [(user.to_owned(), [
                ("*".to_owned(), PolicyGrant::rights(RightSet::NONE)),
                ("orders".to_owned(), grant),
            ].into())].into(),
        }, Arc::clone(memory), rtdb_effects::system::monotonic(), None).await.unwrap();
        auth.verify_password(user, "fixture-password").await.unwrap()
    }

    #[tokio::test]
    async fn every_place_reads_admit_unrestricted_read_and_the_writer_epoch() {
        let read = RightSet::only(Right::Read);
        let memory = MemoryBudget::new(1 << 20);
        let principal = |rights| configured_for_orders("reader", rights, &memory);
        let scoped = principal(read).await;
        let unrestricted = principal(read.with(Right::ReadProtected)).await;
        let protected_only = principal(RightSet::only(Right::ReadProtected)).await;
        assert!(reads_every_place(true, held(&scoped, "orders")));
        assert!(!reads_every_place(false, held(&scoped, "orders")));
        assert!(reads_every_place(false, held(&unrestricted, "orders")));
        assert!(!reads_every_place(false, held(&unrestricted, "other")));
        assert!(!reads_every_place(false, held(&protected_only, "orders")));
        let every = proto::Selection { table: Some(proto::Table { schema: "app".into(), name: "rows".into() }), ..Default::default() };
        let follows_every_place = |selection: &proto::Selection| typed_wire::selection(selection).unwrap().every_place();
        assert!(follows_every_place(&every));
        assert!(!follows_every_place(&proto::Selection { places: vec![bytes::Bytes::from_static(b"home")], ..every.clone() }));
        assert!(!follows_every_place(&proto::Selection { families: vec![bytes::Bytes::from_static(b"tenant")], ..every }));
    }

    #[tokio::test]
    async fn epoch_free_every_place_guards_require_write_span_and_unrestricted_read() {
        let rights = RightSet::DATABASE_ALL.with(Right::Span);
        for (effective, admitted) in [
            (rights, true),
            (RightSet::DATABASE_ALL, false),
            (RightSet::only(Right::Span).with(Right::Read).with(Right::ReadProtected), false),
            (RightSet::only(Right::Span).with(Right::Write).with(Right::Read), false),
            (RightSet::only(Right::Span).with(Right::Write).with(Right::ReadProtected), false),
        ] {
            let principal = configured_for_orders("background", effective, &MemoryBudget::new(1 << 20)).await;
            assert_eq!(guard(true, false, held(&principal, "orders")), if admitted { Guard::Spanned } else { Guard::Refused });
            assert_eq!(guard(true, false, held(&principal, "other")), Guard::Refused);
        }
    }

    /// The scope races of a data call over a real placed database: a page captured before a successor fences its
    /// writer epoch, or before a suspension narrows its writer, is checked again after its snapshot and refused.
    mod races {
        use std::time::Duration;

        use prost::Message as _;
        use crate::protocol::proto::refusal::WriterEpochStale;
        use rtdb_cell_due::due_store::DueStore;
        use rtdb_cell::seat::Seat;
        use rtdb_typed::submit::AdapterReceipt;
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;

        use super::*;
        use crate::cell::test_support::{hosted_cell::HostedCell, suspension};

        const TENANT: DatabaseId = DatabaseId([17; 16]);
        const DATABASE: Uuid = Uuid::from_bytes(TENANT.0);

        /// The cell's writer of `DATABASE` at node 1, reading its suspension records from `registers`, and its epoch.
        async fn writer(cell: &HostedCell, registers: &DueStore) -> (Arc<HostedDatabase>, u64, Seat) {
            cell.create(DATABASE).await;
            let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
                ports.row_deadline_store = Some(registers.deadlines().clone());
                ports.census_fence_reader = Some(Arc::new(registers.control_records()));
            }));
            let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
            let writer = Arc::new(HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let epoch = writer.local_writer_epoch().await.unwrap();
            (writer, epoch, seat)
        }

        /// The bounded read a request names: a replica is bound only to one.
        fn bounded(request: &ReadRequest) -> ReplicaRead {
            let at = typed_wire::ReadAt::from_wire(request.selector.as_ref());
            match rtdb_database::ReadConsistency::of(request.writer_epoch, at.exact(), at.at_least()) {
                rtdb_database::ReadConsistency::Bounded(read) => read,
                rtdb_database::ReadConsistency::Linearizable => panic!("{request:?} is not a bounded read"),
            }
        }

        /// `attachment` bound to the bounded read `request` names.
        fn replica(attachment: Arc<HostedDatabase>, request: &ReadRequest) -> Reading {
            Reading::Replica { attachment, read: bounded(request), name: request.database.clone(), signed_cut: None }
        }

        /// `writer`'s own attachment, answering at or above the empty prefix: the scope races drive a bound call's
        /// checks over it.
        fn writer_reading(writer: &Arc<HostedDatabase>) -> Reading {
            replica(Arc::clone(writer), &ReadRequest {
                database: "orders".into(),
                selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)),
                ..read()
            })
        }

        #[tokio::test]
        async fn data_binding_rejects_a_verified_chain_for_another_birth_or_pool() {
            use rtdb_trust::{capability::{PoolRoots, PoolSigner, RootSet}, trust_roots::TrustRootFreshness};
            use rtdb_domain::names::{CellName, PoolName};

            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (_, _, seat) = writer(&cell, &registers).await;
            let signer = PoolSigner::new(1, &[19; 32]);
            let cell_name = CellName::try_from("cell".to_owned()).unwrap();
            let signed_pool = PoolName::try_from("pool".to_owned()).unwrap();
            let monotonic = rtdb_effects::system::monotonic();
            let wall = rtdb_effects::system::wall();
            let roots = Arc::new(TrustRootFreshness::new(monotonic.clone()));
            roots.install(PoolRoots::new(cell_name.clone(), signed_pool.clone(), RootSet::genesis(), Some(signer.slot())).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));
            let now = wall.now();
            let chain = signer.issue(&cell_name, &signed_pool, TENANT.0, vec![1], [9; 32], Timestamp(now.as_micros())).unwrap();
            let capability = roots.admit(&chain, [9; 32], now).unwrap();
            let principal = Principal::keyed(capability, &cell.memory).unwrap();
            for (pool, birth_key, expected) in [("pool", 1, true), ("pool", 2, false), ("other", 1, false)] {
                let target = Arc::new(HostedDatabase::new(Arc::clone(seat.handle()), cell.memory.clone())
                    .with_capability_scope(pool.to_owned(), vec![birth_key]));
                let call = Call::unbound(monotonic.clone(), wall.clone(), principal.clone(), CancellationToken::new(), None);
                assert_eq!(call.bind_read(writer_reading(&target)).is_ok(), expected);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn an_exact_read_permit_bounds_the_frames_of_its_stream() {
            use rtdb_database::delivery::egress::{EgressGate, StreamEgress};
            use bijection_effects::WallTime;
            use rtdb_trust::{
                capability::{DUE_TICKET_MICROS, PoolRoots, PoolSigner, RootSet},
                trust_roots::TrustRootFreshness,
            };
            use rtdb_database::delivery::AnswerRead;
            use rtdb_unit_store::{HeldView, ReadLease};
            use rtdb_domain::names::{CellName, PoolName};

            struct FixedWall;
            impl WallClock for FixedWall {
                fn now(&self) -> WallTime { WallTime::from_micros(DUE_TICKET_MICROS) }
            }

            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (_, _, seat) = writer(&cell, &registers).await;
            let signer = PoolSigner::new(1, &[19; 32]);
            let cell_name = CellName::try_from("cell".to_owned()).unwrap();
            let pool = PoolName::try_from("pool".to_owned()).unwrap();
            let monotonic = rtdb_effects::system::monotonic();
            let wall: Arc<dyn WallClock> = Arc::new(FixedWall);
            let roots = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
            roots.install(PoolRoots::new(cell_name.clone(), pool.clone(), RootSet::genesis(), Some(signer.slot())).in_stream(rtdb_trust::capability::RootStream::new([9; 32], [9; 16]).unwrap()), rtdb_effects::HeldSince::now(&monotonic));
            let chain = signer.issue(&cell_name, &pool, TENANT.0, vec![1], [9; 32], Timestamp(1_000)).unwrap();
            let capability = roots.admit(&chain, [9; 32], wall.now()).unwrap();
            let principal = Principal::keyed(capability, &cell.memory).unwrap();
            let target = Arc::new(HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
                .with_capability_scope(pool.as_str().to_owned(), vec![1]));
            let call = Call::unbound(Arc::clone(&monotonic), Arc::clone(&wall), principal, CancellationToken::new(), None)
                .bind_read(writer_reading(&target)).unwrap();

            let view = AnswerRead::new(Arc::clone(&cell.memory), Arc::clone(&monotonic), Arc::clone(&wall));
            view.track_protected_cut(HeldView::new(Arc::new(())),
                Arc::new(ReadLease::until(monotonic.now() + Duration::from_secs(5), Arc::clone(&monotonic)))).unwrap();
            let custody = view.unjudged_fixture().await.unwrap();
            let release = call.answer_release().await.unwrap();
            let [window, _] = release.windows() else { panic!("an exact read permit carries its own window and its root freshness") };
            let authority = rtdb_database::delivery::DeliveryCutoff::from_sample(
                window.sampled, window.clock, window.allowance, Arc::clone(&monotonic), &wall,
            ).unwrap();
            let custody_end = custody.transport_deadline().unwrap();
            assert!(custody_end.covers(&authority) && !authority.covers(&custody_end));

            // A grant that ends before the authority hands off only under a cutoff that both cover.
            let brief = AnswerRead::new(Arc::clone(&cell.memory), Arc::clone(&monotonic), Arc::clone(&wall));
            brief.track_protected_cut(HeldView::new(Arc::new(())), Arc::new(ReadLease::until(
                monotonic.now() + authority.instant().duration_since(monotonic.now()) / 2, Arc::clone(&monotonic),
            ))).unwrap();
            let custody_ends = || async { brief.unjudged_fixture().await.unwrap() };
            assert!(StreamEgress::default().admit(custody_ends().await, call.answer_release().await.unwrap(), None).is_err());
            let release = call.answer_release().await.unwrap();
            let first = custody_ends().await;
            let cutoff = crate::data::service::page_release::authority_cutoff(&release, first.transport_deadline(), &monotonic, &wall).unwrap();
            StreamEgress::default().admit(first, release, cutoff).unwrap();

            let release = call.answer_release().await.unwrap();
            let egress = Arc::new(StreamEgress::default());
            egress.admit(custody, release, None).unwrap();
            let mut gate = EgressGate::new(egress);
            let mut check = || gate.check(&mut std::task::Context::from_waker(futures::task::noop_waker_ref()));
            check().unwrap();
            tokio::time::advance(authority.instant().duration_since(monotonic.now())).await;
            assert!(!authority.is_live());
            assert!(call.answer_release().await.is_err());
            assert_eq!(check().unwrap_err().kind(), std::io::ErrorKind::TimedOut);
        }

        /// A read call starting at the writer's confirmed cut under `epoch`.
        async fn reading(writer: &Arc<HostedDatabase>, epoch: u64) -> Arc<ReadCall> {
            let position = writer.linearizable_head().await.unwrap().cut().basis.position();
            let request = ReadRequest { selector: Some(proto::read_request::Selector::MinCut(position)), ..read() };
            Arc::new(call(Some(epoch)).await.bind_read(replica(Arc::clone(writer), &request)).unwrap())
        }

        async fn protected_reading(writer: &Arc<HostedDatabase>, epoch: Option<u64>) -> ReadCall {
            let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
            let principal = configured_for_orders("client", rights, writer.memory()).await;
            let position = if epoch.is_some() {
                writer.linearizable_head().await.unwrap().cut().basis.position()
            } else {
                0
            };
            let request = ReadRequest {
                database: "orders".into(), selector: Some(proto::read_request::Selector::MinCut(position)), ..read()
            };
            Call::unbound(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
                principal, CancellationToken::new(), epoch).bind_read(replica(Arc::clone(writer), &request)).unwrap()
        }

        fn table() -> proto::Table {
            proto::Table { schema: "app".into(), name: "rows".into() }
        }

        /// Defines the typed table `app.rows` through the writer's own typed submit.
        async fn define(writer: &HostedDatabase) {
            let cancellation = CancellationToken::new();
            let bound = writer.adapter_writer(&cancellation).await.unwrap();
            let binding = WriterBinding { database: TENANT, db_log: bound.db_log, epoch: WriterEpoch(bound.epoch) };
            let request = SubmitRequest {
                database_id: to_wire(TENANT),
                retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![3; 16].into())) }),
                mutations: vec![proto::Mutation {
                    bound_debits: Vec::new(),
                    op: Some(proto::mutation::Op::Define(proto::TableDef {
                        table: Some(table()), valid_mode: Some(proto::ValidMode::None as i32), expires: Some(false),
                        visible_by: Some(proto::table_def::VisibleBy::NoneNamed(proto::Empty {})),
                        placement: Some(proto::table_def::Placement::Home(proto::Empty {})), ..Default::default()
                    })),
                }],
                within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
            };
            let submit = lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
            writer.adapter_submit(bound.epoch, [0; 32], submit, None, rtdb_value::scope::DecisionScope::unrestricted(), &cancellation)
                .await.unwrap();
        }

        fn read() -> ReadRequest {
            ReadRequest { identity: Some(read_request::Identity::DatabaseId(to_wire(TENANT))), record_answers: true, ..Default::default() }
        }

        /// A typed read: one count query over `app.rows`.
        fn typed_read() -> ReadRequest {
            let count = proto::Query {
                predicate: Some(proto::Predicate { table: Some(table()), places: vec![bytes::Bytes::from_static(b"public")], ..Default::default() }),
                shape: Some(proto::query::Shape::Count(proto::Empty {})),
                staged: None,
                section_after: None,
            };
            ReadRequest { queries: vec![count], ..read() }
        }

        fn basis_ahead_refusal() -> Option<Reason> {
            Some(Reason::Busy(proto::refusal::Busy {
                code: rtdb_value::errors::BASIS_AHEAD.name.into(), class: proto::refusal::StorageRefusal::BasisAhead.into(),
            }))
        }

        fn typed_changes() -> crate::protocol::decode::data::DecodedChangesOpen {
            crate::protocol::decode::data::DecodedChangesOpen::try_from(&proto::ChangesOpen {
                database_id: to_wire(TENANT), until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
            }).unwrap()
        }

        #[tokio::test]
        async fn fused_observations_open_at_the_reply_cut_with_their_own_table_selections() {
            use proto::query::{Fuse, Shape, Text, fuse::Component, fuse::component::Rank};
            use rtdb_typed::{model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName}, submit as typed};

            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
            let (writer, epoch, _seat) = writer(&cell, &registers).await;
            let definition = |name| typed::Mutation::Define(TableDef {
                table: TableName::new("app", name).unwrap(),
                columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
                indexes: vec![IndexDef { name: "words".into(), kind: IndexKind::Text {
                    column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new(),
                } }],
                valid_mode: false.into(), expires: false, place_by: None,
                domain: None,
            });
            let submit = typed::Submit {
                fence_lineage: None, blinding: None,
                database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(),
                guards: Vec::new(), alternative: None, within: None, ops: vec![definition("docs"), definition("notes")],
            };
            writer.adapter_submit(
                epoch, [7; 32], submit, None,
                ScopeFilter::Unrestricted.for_decision(), &CancellationToken::new(),
            ).await.unwrap();

            let component = |name: &str| Component {
                table: Some(proto::Table { schema: "app".into(), name: name.into() }),
                places: vec![bytes::Bytes::from_static(b"public")],
                weight: Some(1.0),
                project: Some(proto::Projection {
                    projection: Some(proto::projection::Projection::All(proto::Empty {})),
                }),
                rank: Some(Rank::Text(Text { index: "words".into(), query: "fox".into(), ..Default::default() })),
                ..Default::default()
            };
            let fusion = |second: &str| proto::Query {
                shape: Some(Shape::Fuse(Fuse { components: vec![component("docs"), component(second)], limit: 1, ..Default::default() })),
                ..Default::default()
            };
            let request = ReadRequest { queries: vec![fusion("docs"), fusion("notes")], ..read() };
            let bound = reading(&writer, epoch).await;
            let scope = bound.principal.reader_scope(bound.database.name());
            let mut chunks = bound.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let page = chunks.next().await.unwrap().unwrap();
            let position = page.cut.as_ref().unwrap().position.unwrap();
            let shared = &page.answers[0];
            let independent = &page.answers[1];
            assert!(independent.recorded_answer.is_empty());
            let Some(proto::answer::Answer::Fused(separate)) = &independent.answer else { unreachable!() };
            assert_eq!(separate.components.len(), 2);

            let tokens = writer.read_tokens();
            let head = writer.adapter_witness_head().await.unwrap();
            let mut charge = cell.memory.try_reserve(0).unwrap();
            for (sealed, recipe, table) in [
                (&shared.recorded_answer, &shared.answer_recipe, "docs"),
                (&separate.components[0].recorded_answer, &separate.components[0].answer_recipe, "docs"),
                (&separate.components[1].recorded_answer, &separate.components[1].answer_recipe, "notes"),
            ] {
                let (witness, _) = tokens.open_held_answer_witness(
                    sealed, Some(recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap(),
                ).await.unwrap();
                assert_eq!(witness.cut().basis.position(), position);
                assert_eq!(witness.selection().table, TableName::new("app", table).unwrap());
            }
        }



        #[tokio::test]
        async fn unsharded_held_membership_interest_wakes_and_checks_scoped_erasure() {
            use crate::protocol::{ChangeFeedPort, interests::Target};
            use rtdb_database::DatabaseHandle;
            use rtdb_typed::{
                filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion, Predicate, ValidSelect},
                model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, Value},
                query::{FuseComponent, FuseRank, Projection, Query, Shape},
                submit as typed,
            };

            let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
            cell.create(DATABASE).await;
            let raw = Arc::new(cell.logs().writer(DATABASE, 1).await.unwrap());
            let epoch = raw.adapter_writer().await.unwrap().epoch;
            let send = |retry: u8, ops, guards| raw.adapter_submit(
                epoch, [7; 32],
                typed::Submit { fence_lineage: None, blinding: None, database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(),
                    guards, ops, alternative: None, within: None },
                None, ScopeFilter::Unrestricted.for_decision(),
            );
            let table = TableName::new("app", "rows").unwrap();
            let registry = TableName::new("app", "grants").unwrap();
            let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: false, backfill: None };
            send(1, vec![typed::Mutation::Define(TableDef {
                table: table.clone(),
                columns: vec![column("category", ColumnType::Utf8)],
                indexes: vec![IndexDef {
                    name: "by_category".into(),
                    kind: IndexKind::Total { group_by: vec!["category".into()], sums: Vec::new(), keeps_erased: false,
                        overflow: Default::default(), on_expire: Default::default(), bound: None },
                }, IndexDef { name: "words".into(), kind: IndexKind::Text {
                    column: "category".into(), analyzer: Default::default(), filter_fields: Vec::new(),
                } }],
                valid_mode: false.into(), expires: false, place_by: Some(PlaceBy::place()),
                domain: None,
            }), typed::Mutation::Define(TableDef {
                table: registry.clone(),
                columns: vec![column("member", ColumnType::Binary)],
                indexes: vec![IndexDef { name: "by_member".into(), kind: IndexKind::Ordered { columns: vec!["member".into()] } }],
                valid_mode: false.into(), expires: false, place_by: Some(PlaceBy::place()),
                domain: None,
            })], Vec::new()).await.unwrap();
            let membership = |member: &[u8]| IndexedMembership {
                registry: MembershipRegistry {
                    table: registry.clone(), index: "by_member".into(), place: b"registry-0".to_vec(),
                    valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Group(vec![Value::Binary(member.to_vec())]),
            };
            let home = membership(b"other\0empty");
            let remote = membership(b"team\0empty");
            let base = Query {
                predicate: Predicate {
                    table: table.clone(), places: Default::default(), families: [b"other".to_vec()].into(), valid: ValidSelect::All,
                    filter: Some(Filter::PlaceSet { membership: home.clone(), residual: None }),
                },
                shape: Shape::Total { frame: None, index: "by_category".into(), group: vec![Value::Utf8("chosen".into())] },
                staged: Default::default(), section_after: None,
            };
            let placed = remote.registry.place.clone();
            let union = Query {
                predicate: Predicate {
                    families: Default::default(),
                    filter: Some(Filter::PlaceSetUnion {
                        union: PlaceSetUnion::new([
                            PlaceSetSelector::Indexed { family: b"other".to_vec(), membership: home },
                            PlaceSetSelector::Indexed { family: b"team".to_vec(), membership: remote },
                            PlaceSetSelector::ExactDestination(b"direct\0compound".to_vec()),
                        ]).unwrap(),
                        residual: None,
                    }),
                    ..base.predicate.clone()
                },
                shape: Shape::Rows { project: rtdb_typed::query::Projection::All, order: Vec::new(), limit: 10, after: None },
                ..base.clone()
            };
            let leg = FuseComponent {
                predicate: union.predicate.clone(), project: Projection::All,
                rank: FuseRank::Text { index: "words".into(), query: "fox".into() },
                weight: rtdb_typed::model::F64(1.0), staged: Default::default(),
            };
            let fused = Query {
                shape: Shape::Fuse { components: vec![leg.clone(), leg], limit: 1, after: None },
                ..union.clone()
            };
            let request = ReadRequest {
                queries: [base, union.clone(), fused].iter().map(|query| typed_wire::query_to_wire(query, None).unwrap()).collect(),
                report_work: true,
                ..read()
            };
            let writer = Arc::new(HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&raw))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let read = Arc::new(protected_reading(&writer, Some(epoch)).await);
            let mut replies = Arc::clone(&read).checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let page = replies.next().await.unwrap().unwrap();
            let shared = &page.answers[2];
            assert!(!shared.recorded_answer.is_empty() && !shared.answer_recipe.is_empty());
            let Some(proto::answer::Answer::Fused(inputs)) = &shared.answer else { unreachable!() };
            assert_eq!(inputs.components.len(), 2);
            assert!(inputs.components.iter().all(|leg| leg.recorded_answer.is_empty() && leg.answer_recipe.is_empty()));
            let without_handles = ReadRequest { record_answers: false, queries: vec![request.queries[2].clone()], ..request.clone() };
            assert!(matches!(Arc::clone(&read).checked_read(DecodedRead::try_from(&without_handles).unwrap()).await.err(),
                Some(Reason::InvalidReadWitness(_))), "the fused window has no witness but its record");
            let unwitnessed = ReadRequest { record_answers: false, unwitnessed: true, ..request.clone() };
            let mut replies = Arc::clone(&read).checked_read(DecodedRead::try_from(&unwitnessed).unwrap()).await.unwrap().chunks;
            let bare = replies.next().await.unwrap().unwrap();
            assert_eq!(bare.answers.len(), page.answers.len());
            assert_eq!(bare.answers[0].answer, page.answers[0].answer);
            for answer in &bare.answers {
                assert!(answer.recorded_answer.is_empty() && answer.answer_recipe.is_empty());
                let footprints: Vec<_> = match &answer.answer {
                    Some(proto::answer::Answer::Rows(rows)) => rows.footprint.iter().collect(),
                    Some(proto::answer::Answer::Fused(fused)) => {
                        assert!(fused.components.iter().all(|leg| leg.recorded_answer.is_empty() && leg.answer_recipe.is_empty()));
                        fused.footprint.iter().chain(fused.components.iter().filter_map(|leg| leg.footprint.as_ref())).collect()
                    }
                    _ => answer.summary_footprint.iter().collect(),
                };
                assert!(!footprints.is_empty() && footprints.iter().all(|footprint|
                    matches!(footprint.dependency, Some(proto::read_footprint::Dependency::Unwitnessed(_)))));
            }
            let seal = |number: usize| {
                let Some(proto::read_footprint::Dependency::Derived(sealed)) =
                    page.answers[number].summary_footprint.as_ref().or_else(|| {
                        let Some(proto::answer::Answer::Rows(rows)) = &page.answers[number].answer else { return None; };
                        rows.footprint.as_ref()
                    }).and_then(|footprint| footprint.dependency.clone())
                else { panic!("expected an authenticated membership footprint"); };
                sealed
            };
            let home_seal = seal(0);
            let sealed = seal(1);
            let held_answer = page.answers[1].recorded_answer.clone();
            let recipe = &page.answers[1].answer_recipe;
            let before = page.cut.unwrap().position.unwrap();
            let port = feed(&writer).await;
            let admission = port.admit_authority(&proto::InterestAuthority::default()).await.unwrap();
            let mut interests = InterestIndex::default();
            assert!(interests.register_authority(1, admission, None));
            let admission = interests.admission(1).unwrap();
            let witness = port.admit_witness(admission, &sealed, true, &Default::default()).await.unwrap();
            interests.register_target(10, Target::Witnessed(witness), 1, None).unwrap();
            let witness = port.admit_witness(interests.admission(1).unwrap(), &home_seal, true, &Default::default()).await.unwrap();
            interests.register_target(9, Target::Witnessed(witness), 1, None).unwrap();
            let mut charge = cell.memory.try_reserve(0).unwrap();
            let witness = port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(recipe), true, Arc::get_mut(&mut charge).unwrap(), &Default::default(),
            ).await.unwrap();
            assert!(charge.bytes() > held_answer.len());
            interests.register_target(11, Target::Witnessed(witness), 1, Some(charge)).unwrap();
            let selection = IndexedSelection::new(rtdb_typed::interest::Selection {
                table: table.clone(), places: Default::default(), families: Default::default(),
                filter: union.predicate.filter, projection: rtdb_typed::interest::ChangeProjection::Ids,
            }).unwrap();
            let mut capture_charge = cell.memory.try_reserve(0).unwrap();
            let witness = port.admit_indexed_selection(
                interests.admission(1).unwrap(), selection, before, true, Arc::get_mut(&mut capture_charge).unwrap(), &Default::default(),
            ).await.unwrap();
            assert!(capture_charge.bytes() > 0);
            assert!(witness.interest.rows().unwrap().projection == rtdb_typed::interest::ChangeProjection::Ids);
            interests.register_target(12, Target::Witnessed(witness), 1, Some(capture_charge)).unwrap();
            let mut mismatch = cell.memory.try_reserve(0).unwrap();
            assert!(matches!(port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(&page.answers[0].answer_recipe), true,
                Arc::get_mut(&mut mismatch).unwrap(), &Default::default(),
            ).await, Err(Reason::InvalidReadWitness(_))));
            let mut exhausted = rtdb_budget::memory::MemoryBudget::new(0).try_reserve(0).unwrap();
            assert_eq!(port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(recipe), true, Arc::get_mut(&mut exhausted).unwrap(), &Default::default(),
            ).await.err().unwrap(), crate::protocol::change_feed::change_feed_bytes_refusal());
            let grant = typed::Mutation::Put {
                table: registry,
                row: typed::PutRow {
                    bound_debits: Default::default(),
                    id: b"grant".to_vec(), place: placed, units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("member".into(), typed::Term::Value(Value::Binary(b"team\0empty".to_vec())))].into(),
                },
            };
            let (grant, _) = send(2, vec![grant], Vec::new()).await.unwrap();
            assert!(grant.basis.position() > before);
            let open = crate::protocol::decode::data::DecodedChangesOpen::try_from(&proto::ChangesOpen {
                database_id: to_wire(DatabaseId(raw.database_id())), after: before,
                event_pages: Some(proto::ChangePageOptions {
                    after: Some(proto::ChangeEventPosition { event_key: vec![7; 32].into(), interest: 8 }),
                    limit_events: 1, limit_bytes: 4096,
                }),
                until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
            }).unwrap();
            port.advanced(
                FeedRead { interests: &interests, after: before, after_event: None, open: &open, witness_after: None, holds_nothing_at: None, drain_through: None },
                Some(before),
            ).await.unwrap();
            assert!(matches!(port.change_page(FeedRead {
                interests: &interests, after: before, after_event: open.starting.event.as_ref(),
                open: &open, witness_after: Some(u64::MAX), holds_nothing_at: None, drain_through: None,
            }).await, Err(Reason::IncompleteHistory(_))));
            let FeedPage::Read(answer, advances, _) = port.change_page(
                FeedRead { interests: &interests, after: before, after_event: open.starting.event.as_ref(), open: &open, witness_after: None, holds_nothing_at: None, drain_through: None },
            ).await.unwrap() else { panic!("expected witnessed progress"); };
            let RowChangeResponse::Page(progress) = answer.split().0 else { panic!("expected a page of rows") };
            assert!(progress.groups.is_empty());
            assert_eq!(progress.after_event, open.starting.event);
            assert!(progress.through_event.is_none());
            assert_eq!(advances.invalidated.iter().map(|event| event.id).collect::<Vec<_>>(), vec![10, 11, 12]);
            assert!(advances.invalidated.iter().all(|event| event.observed.as_ref().unwrap().position.unwrap() >= grant.basis.position()));
            let (guarded, _) = send(3, Vec::new(), vec![typed::Guard::Witnessed { sealed: sealed.to_vec() }]).await.unwrap();
            assert!(matches!(guarded.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
            let unit_id = |id| {
                let mut bytes = rtdb_value::key_id::HOME_UNIT_PREFIX.to_be_bytes().to_vec();
                bytes.push(id);
                bytes
            };
            let put = |id: u8, place: &[u8]| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    bound_debits: Default::default(),
                    id: vec![id], place: place.to_vec(), units: [unit_id(id)].into(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("category".into(), typed::Term::Value(Value::Utf8("chosen".into())))].into(),
                },
            };
            let (rows, _) = send(4, vec![put(1, b"direct\0compound"), put(2, b"team\0empty")], Vec::new()).await.unwrap();
            let after = grant.basis.position();
            let FeedPage::Read(answer, _, _) = port.change_page(
                FeedRead { interests: &interests, after, after_event: None, open: &open, witness_after: None, holds_nothing_at: None, drain_through: None },
            ).await.unwrap() else { panic!("expected the first witnessed event"); };
            let RowChangeResponse::Page(first) = answer.split().0 else { panic!("expected a page of rows") };
            assert_eq!(first.through.as_ref().unwrap().position.unwrap(), rows.basis.position());
            assert_eq!(first.groups[0].events.len(), 1);
            assert_eq!(first.groups[0].events[0].interest, Some(10));
            assert_eq!(first.groups[0].events[0].id.as_ref(), &[1]);
            assert!(first.through_event.is_some());
            let FeedPage::Read(answer, _, _) = port.change_page(
                FeedRead { interests: &interests, after: rows.basis.position(), after_event: first.through_event.as_ref(), open: &open, witness_after: None, holds_nothing_at: None, drain_through: None },
            ).await.unwrap() else { panic!("expected the resumed witnessed event"); };
            let RowChangeResponse::Page(second) = answer.split().0 else { panic!("expected a page of rows") };
            assert_eq!(second.groups[0].events.len(), 1);
            assert_eq!(second.groups[0].events[0].interest, Some(11));
            assert_eq!(second.groups[0].events[0].id.as_ref(), &[1]);
            // SHARD-v2 R52: placed answers redeem under the same dependency-scoped premise as answers one log served.
            send(5, vec![put(3, b"outside")], Vec::new()).await.unwrap();
            let mut replies = read.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let current = replies.next().await.unwrap().unwrap();
            let current_handle = &current.answers[1].recorded_answer;
            let current_recipe = &current.answers[1].answer_recipe;
            let guard = || typed::Guard::Answer { sealed: current_handle.to_vec(), recipe: current_recipe.to_vec() };
            let erase = |unit| typed::Mutation::Erase(typed::EraseUnits {
                units: [unit_id(unit)].into(), permit: [7; 32], hold: None,
                requested_at: None,
            });
            cell.pass_writes();
            let (outside, _) = send(6, vec![erase(3)], Vec::new()).await.unwrap();
            assert!(matches!(outside.adapter, Some(typed::Evidence::Applied { .. })));
            let (admitted, _) = send(7, Vec::new(), vec![guard()]).await.unwrap();
            assert!(matches!(admitted.adapter, Some(typed::Evidence::Validated { .. })));
            let mut memory = cell.memory.try_reserve(0).unwrap();
            port.admit_held_witness(
                interests.admission(1).unwrap(), current_handle, Some(current_recipe), true, Arc::get_mut(&mut memory).unwrap(), &Default::default(),
            ).await.unwrap();

            cell.pass_writes();
            let (inside, _) = send(8, vec![erase(1)], Vec::new()).await.unwrap();
            assert!(matches!(inside.adapter, Some(typed::Evidence::Applied { .. })));
            let (lapsed, _) = send(9, Vec::new(), vec![guard()]).await.unwrap();
            assert!(matches!(lapsed.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::InvalidReadWitness { guard: 0, .. }))));
            assert!(matches!(port.admit_held_witness(
                interests.admission(1).unwrap(), current_handle, Some(current_recipe), true, Arc::get_mut(&mut memory).unwrap(), &Default::default(),
            ).await, Err(Reason::InvalidReadWitness(_))));
            rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
                cell.store().ephemeral_custody(), DATABASE, cell.logs().storage().object_names(DATABASE).await.unwrap(),
            )
                .purge_matching(cell.store(), &cell.object_retirement(), |_, _| Ok(true)).await.unwrap();
            assert!(matches!(port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(recipe), true, Arc::get_mut(&mut exhausted).unwrap(), &Default::default(),
            ).await, Err(Reason::InvalidReadWitness(_))));
        }

        #[tokio::test]
        async fn a_sealed_total_guard_ignores_another_group_and_rejects_tampering() {
            use crate::protocol::{ChangeFeedPort, interests::Target};
            use rtdb_typed::{submit as typed, model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value}};
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &DueStore::in_memory()).await;
            let table = TableName::new("app", "totals").unwrap();
            let decide = |retry: u8, op: Option<typed::Mutation>, guard: Option<typed::Guard>| {
                let writer = Arc::clone(&writer);
                async move {
                    let request = typed::Submit {
                        fence_lineage: None, blinding: None,
                        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(), guards: guard.into_iter().collect(), ops: op.into_iter().collect(),
                        alternative: None, within: None,
                    };
                    writer.adapter_submit(
                        epoch, [7; 32], request, None,
                        ScopeFilter::Unrestricted.for_decision(), &CancellationToken::new(),
                    ).await.unwrap().0
                }
            };
            decide(1, Some(typed::Mutation::Define(TableDef {
                table: table.clone(),
                columns: vec![ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
                indexes: vec![IndexDef {
                    name: "by_group".into(),
                    kind: IndexKind::Total { group_by: vec!["group".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
                }],
                valid_mode: false.into(), expires: false,
                place_by: None,
                domain: None,
            })), None::<typed::Guard>).await;
            let query = proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(typed_wire::table_to_wire(&table)), places: vec![bytes::Bytes::from_static(b"home")],
                    ..Default::default()
                }),
                shape: Some(proto::query::Shape::Total(proto::query::Total {
                    index: "by_group".into(), group: vec![proto::TypedValue {
                        value: Some(proto::typed_value::Value::Utf8("chosen".into())),
                    }],
                    frame: None,
                })),
                staged: None,
                section_after: None,
            };
            let mut family_query = query.clone();
            let selection = family_query.predicate.as_mut().unwrap();
            selection.places.clear();
            selection.families = vec![bytes::Bytes::from_static(b"tenant")];
            let mut answer = Arc::new(protected_reading(&writer, Some(epoch)).await)
                .checked_read(DecodedRead::try_from(&ReadRequest { queries: vec![query, family_query], ..read() }).unwrap())
                .await.unwrap().chunks;
            let page = answer.next().await.unwrap().unwrap();
            let Some(proto::read_footprint::Dependency::Derived(sealed)) =
                page.answers[0].summary_footprint.as_ref().and_then(|footprint| footprint.dependency.clone())
            else { panic!("expected an authenticated total footprint"); };
            let Some(proto::read_footprint::Dependency::Derived(family_seal)) =
                page.answers[1].summary_footprint.as_ref().and_then(|footprint| footprint.dependency.clone())
            else { panic!("expected an authenticated footprint for the empty family"); };
            let port = feed(&writer).await;
            let admission = port.admit_authority(&proto::InterestAuthority::default()).await.unwrap();
            let mut interests = InterestIndex::default();
            assert!(interests.register_authority(1, admission, None));
            let witness = port.admit_witness(interests.admission(1).unwrap(), &sealed, false, &Default::default()).await.unwrap();
            interests.register_target(10, Target::Witnessed(witness), 1, None).unwrap();
            let open = typed_changes();
            let read_feed = FeedRead { interests: &interests, after: page.cut.as_ref().unwrap().position.unwrap(), after_event: None, open: &open, witness_after: None, holds_nothing_at: None, drain_through: None };

            let put = |name: &str| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    bound_debits: Default::default(),
                    id: name.as_bytes().to_vec(), place: b"home".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("group".into(), typed::Term::Value(Value::Utf8(name.into())))].into(),
                },
            };
            let guard = || Some(typed::Guard::Witnessed { sealed: sealed.to_vec() });
            decide(2, Some(put("other")), None).await;
            let FeedPage::Read(answer, advances, _) = port.change_page(read_feed).await.unwrap()
                else { panic!("expected witness-only progress"); };
            let RowChangeResponse::Page(progress) = answer.split().0 else { panic!("expected a page of rows") };
            assert!(progress.groups.is_empty());
            assert!(advances.invalidated.is_empty());
            let stable = decide(3, None, guard()).await;
            assert!(matches!(stable.adapter, Some(typed::Evidence::Validated { .. })));
            decide(4, Some(put("chosen")), None).await;
            let FeedPage::Read(answer, advances, _) = port.change_page(read_feed).await.unwrap()
                else { panic!("expected a live witness invalidation"); };
            let RowChangeResponse::Page(progress) = answer.split().0 else { panic!("expected a page of rows") };
            assert!(progress.groups.is_empty());
            assert_eq!(advances.invalidated, [proto::WitnessInvalidated {
                drains_rows: None,
                edep_evidence: edep::encode(None, edep::Opening::SingleLog, progress.through.as_ref().unwrap().position.unwrap()).unwrap(),
                id: 10, observed: progress.through,
            }]);
            let stale = decide(5, None, guard()).await;
            assert!(matches!(stale.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
            let mut tampered = sealed.to_vec();
            *tampered.last_mut().unwrap() ^= 1;
            assert!(matches!(port.admit_witness(interests.admission(1).unwrap(), &tampered, true, &Default::default()).await, Err(Reason::InvalidReadWitness(_))));
            let invalid = decide(6, None, Some(typed::Guard::Witnessed { sealed: tampered })).await;
            assert_eq!(invalid.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::InvalidReadWitness { guard: 0, answer_floor: None })));
            let family_guard = || Some(typed::Guard::Witnessed { sealed: family_seal.to_vec() });
            let untouched = decide(7, None, family_guard()).await;
            assert!(matches!(untouched.adapter, Some(typed::Evidence::Validated { .. })));
            let mut new_member = put("chosen");
            let typed::Mutation::Put { row, .. } = &mut new_member else { unreachable!() };
            row.place = b"tenant\0new".to_vec();
            decide(8, Some(new_member), None).await;
            let family_changed = decide(9, None, family_guard()).await;
            assert!(matches!(family_changed.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
        }

        #[tokio::test]
        async fn a_witness_invalidation_is_stamped_with_its_causing_commit_past_which_the_head_moved() {
            use crate::protocol::{ChangeFeedPort, interests::Target};
            use rtdb_typed::{submit as typed, model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value}};
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &DueStore::in_memory()).await;
            let table = TableName::new("app", "totals").unwrap();
            let decide = |retry: u8, op: typed::Mutation| {
                let writer = Arc::clone(&writer);
                async move {
                    let request = typed::Submit {
                        fence_lineage: None, blinding: None,
                        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(), guards: Vec::new(), ops: vec![op], alternative: None, within: None,
                    };
                    writer.adapter_submit(
                        epoch, [7; 32], request, None,
                        ScopeFilter::Unrestricted.for_decision(), &CancellationToken::new(),
                    ).await.unwrap().0
                }
            };
            let define = |added: Option<&str>| typed::Mutation::Define(TableDef {
                table: table.clone(),
                columns: [ColumnDef { name: "group".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }].into_iter()
                    .chain(added.map(|name| ColumnDef { name: name.into(), ty: ColumnType::Utf8, nullable: true, backfill: None }))
                    .collect(),
                indexes: vec![IndexDef {
                    name: "by_group".into(),
                    kind: IndexKind::Total { group_by: vec!["group".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
                }],
                valid_mode: false.into(), expires: false,
                place_by: None,
                domain: None,
            });
            decide(1, define(None)).await;
            let query = proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(typed_wire::table_to_wire(&table)), places: vec![bytes::Bytes::from_static(b"home")],
                    ..Default::default()
                }),
                shape: Some(proto::query::Shape::Total(proto::query::Total {
                    index: "by_group".into(), group: vec![proto::TypedValue {
                        value: Some(proto::typed_value::Value::Utf8("chosen".into())),
                    }],
                    frame: None,
                })),
                staged: None,
                section_after: None,
            };
            let witnessed = async || {
                let mut answer = Arc::new(protected_reading(&writer, Some(epoch)).await)
                    .checked_read(DecodedRead::try_from(&ReadRequest { queries: vec![query.clone()], ..read() }).unwrap())
                    .await.unwrap().chunks;
                let page = answer.next().await.unwrap().unwrap();
                let Some(proto::read_footprint::Dependency::Derived(sealed)) =
                    page.answers[0].summary_footprint.as_ref().and_then(|footprint| footprint.dependency.clone())
                else { panic!("expected an authenticated total footprint"); };
                (sealed, page.cut.as_ref().unwrap().position.unwrap())
            };
            let (sealed, after) = witnessed().await;
            let port = feed(&writer).await;
            let admission = port.admit_authority(&proto::InterestAuthority::default()).await.unwrap();
            let mut interests = InterestIndex::default();
            assert!(interests.register_authority(1, admission, None));
            let witness = port.admit_witness(interests.admission(1).unwrap(), &sealed, false, &Default::default()).await.unwrap();
            interests.register_target(10, Target::Witnessed(witness), 1, None).unwrap();

            let put = |name: &str| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    bound_debits: Default::default(),
                    id: name.as_bytes().to_vec(), place: b"home".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("group".into(), typed::Term::Value(Value::Utf8(name.into())))].into(),
                },
            };
            let cause = decide(2, put("chosen")).await.basis.position();
            let head = decide(3, put("other")).await.basis.position();
            assert!(head > cause);
            let invalidated = async |interests: &InterestIndex<crate::data::adapter::ReadCall>, after: u64, through: Option<u64>, head: u64| {
                let open = crate::protocol::decode::data::DecodedChangesOpen::try_from(&proto::ChangesOpen {
                    database_id: to_wire(TENANT), until: Some(proto::changes_open::Until::of(through)), ..Default::default()
                }).unwrap();
                let read_feed = FeedRead { interests, after, after_event: None, open: &open, witness_after: None, holds_nothing_at: None, drain_through: None };
                let FeedPage::Read(answer, advances, _) = port.change_page(read_feed).await.unwrap()
                    else { panic!("expected a live witness invalidation"); };
                let RowChangeResponse::Page(progress) = answer.split().0 else { panic!("expected a page of rows") };
                assert_eq!(progress.through.as_ref().unwrap().position.unwrap(), through.unwrap_or(head));
                advances.invalidated.iter().map(|invalidated| (invalidated.id, invalidated.observed.as_ref().unwrap().position.unwrap())).collect::<Vec<_>>()
            };
            for through in [None, Some(cause)] {
                assert_eq!(invalidated(&interests, after, through, head).await, [(10, cause)], "the invalidation names its causing commit, not the head");
            }

            let (sealed, later) = witnessed().await;
            let witness = port.admit_witness(interests.admission(1).unwrap(), &sealed, false, &Default::default()).await.unwrap();
            interests.register_target(11, Target::Witnessed(witness), 1, None).unwrap();
            decide(4, put("another")).await;
            let defined = decide(5, define(Some("note"))).await.basis.position();
            let head = decide(6, put("chosen")).await.basis.position();
            assert!(head > defined);
            for through in [None, Some(defined)] {
                assert_eq!(invalidated(&interests, later, through, head).await, [(10, cause), (11, defined)],
                    "a definition is named by its own commit, and hides no earlier change");
            }

            let typed::Mutation::Put { table: named, mut row } = put("chosen") else { unreachable!() };
            row.units = [b"unit/subject".to_vec()].into();
            decide(7, typed::Mutation::Put { table: named, row }).await;
            let (sealed, later) = witnessed().await;
            let mut interests = InterestIndex::default();
            assert!(interests.register_authority(1, port.admit_authority(&proto::InterestAuthority::default()).await.unwrap(), None));
            let witness = port.admit_witness(interests.admission(1).unwrap(), &sealed, false, &Default::default()).await.unwrap();
            interests.register_target(12, Target::Witnessed(witness), 1, None).unwrap();
            decide(8, put("other")).await;
            cell.pass_writes();
            let erased = decide(9, typed::Mutation::Erase(typed::EraseUnits {
                units: [b"unit/subject".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None,
            })).await;
            assert!(matches!(erased.adapter, Some(typed::Evidence::Applied { .. })));
            let erased = erased.basis.position();
            let head = decide(10, put("another")).await.basis.position();
            assert!(head > erased);
            for through in [None, Some(erased)] {
                assert_eq!(invalidated(&interests, later, through, head).await, [(12, erased)], "an erase is named by its own commit");
            }
        }

        /// A selection of every place of `app.rows`.
        fn every_row() -> rtdb_typed::interest::Selection {
            typed_wire::selection(&proto::Selection { table: Some(table()), ..Default::default() }).unwrap()
        }

        /// A feed of `writer`'s database opened by a call bound to no writer epoch, under configured credentials.
        async fn feed(writer: &Arc<HostedDatabase>) -> FeedPort {
            let opened = protected_reading(writer, None).await;
            FeedPort::new(opened, None, RequestOrigin::default(), None, None)
        }

        /// The one interest a lapsed page names, and the refusal it met.
        fn lapsed(polled: Outcome<FeedPage>) -> (InterestId, Reason) {
            match polled {
                Ok(FeedPage::AuthorityLapsed(mut lapsed)) if lapsed.len() == 1 => lapsed.remove(0),
                Ok(_) => panic!("expected one lapsed interest"),
                Err(reason) => panic!("expected one lapsed interest, the feed was refused {reason:?}"),
            }
        }

        /// Whether `reason` refuses as stale against the successor's writer epoch `successor_epoch`.
        fn fenced_by(reason: &Reason, successor_epoch: u64) -> bool {
            matches!(reason, Reason::WriterEpochStale(WriterEpochStale { current_scope: Some(scope) })
                if scope.r#ref.as_ref().is_some_and(|reference| reference.writer_epoch == successor_epoch))
        }

        fn deterministic() -> rtdb_effects::deterministic::DeterministicEffects {
            rtdb_effects::deterministic::DeterministicEffects::new(
                rtdb_effects::deterministic::Seed(0),
                rtdb_effects::deterministic::FaultPlan::empty(),
            ).unwrap()
        }

        #[tokio::test]
        async fn a_hosted_count_redeems_its_held_recipe_at_the_exact_cut() {
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &DueStore::in_memory()).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            define(&writer).await;
            let original = typed_read();
            let initial = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&original).unwrap()).await.unwrap()
                .chunks.next().await.unwrap().unwrap();
            let answer = &initial.answers[0];
            assert!(!answer.recorded_answer.is_empty());
            assert!(answer.count_contributors.is_none());
            let mut query = original.queries[0].clone();
            query.shape = Some(proto::query::Shape::CountContributors(proto::query::CountContributors {
                handle: answer.recorded_answer.clone(), answer_recipe: answer.answer_recipe.clone(),
                columns: Vec::new(), after: None,
            }));
            let request = ReadRequest {
                queries: vec![query],
                selector: Some(proto::read_request::Selector::At(initial.cut.unwrap().position.unwrap())),
                ..original
            };
            let bound = call(Some(epoch)).await.bind_read(replica(Arc::clone(&writer), &request)).unwrap();
            let redeemed = Arc::new(bound).checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap()
                .chunks.next().await.unwrap().unwrap();
            let answer = &redeemed.answers[0];
            assert!(matches!(answer.answer, Some(proto::answer::Answer::Count(0))));
            assert_eq!(answer.count_contributors, Some(proto::CountContributorPage::default()));
        }

        #[tokio::test]
        async fn report_work_adds_only_per_query_work_to_a_live_page() {
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &DueStore::in_memory()).await;
            define(&writer).await;
            let read = reading(&writer, epoch).await;
            let plain = Arc::clone(&read).checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await.unwrap().chunks.next().await.unwrap().unwrap();
            let request = ReadRequest { report_work: true, ..typed_read() };
            let mut profiled = read.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks.next().await.unwrap().unwrap();
            let work = std::mem::take(&mut profiled.work);
            assert_eq!(profiled, plain);
            let [work] = work.as_slice() else { panic!("expected one query work report") };
            assert_eq!(work.served_by_replica, Some(false));
            assert_eq!(work.access, proto::query_work::AccessPath::PlaceSeek as i32);
            assert_eq!((work.rows_examined, work.rows_returned), (0, 0));
            let decoded_plan = rtdb_adapter_api::typed::work::plan_receipt_from_wire(
                work.plan.as_ref().expect("live read carries plan receipt"),
            ).unwrap();
            assert_eq!(
                decoded_plan,
                rtdb_typed::planning::PlanReceipt::with_rejected(
                    rtdb_typed::planning::PlanDomain::Scan,
                    rtdb_typed::planning::PhysicalStrategy::PlaceScan,
                    rtdb_typed::planning::SelectionBasis::DeterministicFallback,
                    [rtdb_typed::planning::RejectedCandidate::new(
                        rtdb_typed::planning::PhysicalStrategy::GroupIndexOnly,
                        rtdb_typed::planning::RejectionReason::MissingIndex,
                    )],
                )
            );
        }

        #[tokio::test]
        async fn a_successor_fencing_before_the_final_scope_check_refuses_the_captured_read() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            let request = ReadRequest { report_work: true, ..typed_read() };
            let decoded = DecodedRead::try_from(&request).unwrap();
            let work = decoded.work.clone();
            let read = reading(&writer, epoch).await.checked_read(decoded).await.unwrap();
            tokio::time::sleep(Duration::from_millis(log.limits.quiet_ms())).await;
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = log.head().await.unwrap().version.0;
            let mut chunks = read.chunks;
            let delivered = chunks.next().await.expect("the captured page is answered");
            assert!(matches!(&delivered, Err(reason) if fenced_by(reason, successor_epoch)), "{:?}", delivered.err());
            assert!(work.refused().is_empty());
            drop(successor);
        }

        #[tokio::test]
        async fn a_read_valid_at_its_final_scope_check_hands_off_after_a_successor_fence() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            let read = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await.unwrap();
            let mut chunks = read.chunks;
            let page = chunks.next().await.expect("the captured page is answered").expect("its scope is current");
            assert_eq!(page.answers.len(), 1);
            tokio::time::sleep(Duration::from_millis(log.limits.quiet_ms())).await;
            let successor = cell.writer(DATABASE, 2).await;
            assert!(log.head().await.unwrap().version.0 > epoch);
            assert!(writer.handle().adapter_scope(epoch, None).await.is_err(), "the successor fenced the read's epoch");
            let grant = read.delivery.grant(&CancellationToken::new()).await.expect("the checked page's delivery is granted");
            assert!(grant.is_bounded());
            drop(successor);
        }

        #[tokio::test]
        async fn a_read_captured_before_its_writer_retires_is_refused_without_a_page() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _seat) = writer(&cell, &registers).await;
            let read = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&read()).unwrap()).await.unwrap();
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = cell.logs().head(DATABASE).await.unwrap().version.0;
            assert!(successor_epoch > epoch);
            let mut chunks = read.chunks;
            let refusal = chunks.next().await.expect("the captured page is answered").unwrap_err();
            assert!(fenced_by(&refusal, successor_epoch), "{refusal:?}");
            drop(successor);
        }

        #[tokio::test]
        async fn narrowing_refuses_speculative_selection_and_release_of_an_earlier_capture() {
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &DueStore::in_memory()).await;
            let cancellation = CancellationToken::new();
            let capture = || writer.adapter_read_speculative(
                vec![], Some(epoch), None, &ScopeFilter::Unrestricted, &cancellation, false,
            );
            let (_, held, _, _) = capture().await.unwrap();
            suspension::restrict_to_erasure(seat.maintenance()).await;
            assert!(capture().await.is_err());
            assert!(held.grant(&cancellation).await.is_err());
        }

        /// A deposed writer's head lacks what its successor committed, so it cannot say that no erase is recorded there.
        #[tokio::test]
        async fn a_deposed_writer_does_not_deny_an_erase_above_its_head() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _seat) = writer(&cell, &registers).await;
            define(&writer).await;
            let cancellation = CancellationToken::new();
            let above = writer.handle().applied_head().await.unwrap().cut().basis.position() + 1;
            let status = || writer.adapter_lifecycle();
            assert_eq!(status().erase_status(above, 0, &cancellation).await.err().unwrap().code, rtdb_database::errors::UNKNOWN_ERASURE);

            let successor = Seat::new(cell.logs().writer(DATABASE, 2).await.unwrap());
            successor.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            assert_eq!(status().erase_status(above, 0, &cancellation).await.err().unwrap().code, rtdb_database::errors::DATABASE_NOT_HELD);
        }

        /// What a deposed writer replayed answers for its own cut. It says nothing about the present.
        #[tokio::test]
        async fn a_deposed_writer_claims_nothing_about_the_present() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _seat) = writer(&cell, &registers).await;
            define(&writer).await;
            let cancellation = CancellationToken::new();
            let table = rtdb_typed::model::TableName::new("app", "undefined").unwrap();
            let undefined = writer.adapter_definition(&table, &cancellation).await.unwrap_err();
            assert_eq!(undefined.code, rtdb_typed::errors::UNKNOWN_TABLE);
            let held = writer.handle().applied_head().await.unwrap().cut();

            let successor = Seat::new(cell.logs().writer(DATABASE, 2).await.unwrap());
            successor.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let not_held = rtdb_database::errors::DATABASE_NOT_HELD;
            assert_eq!(writer.adapter_definition(&table, &cancellation).await.unwrap_err().code, not_held);
            assert_eq!(writer.require_keyed_history().await.unwrap_err().code, not_held);
            assert_eq!(writer.handle().feed_head().await.unwrap_err().code, not_held);
            assert_eq!(writer.handle().applied_head().await.unwrap().cut().basis, held.basis);
        }

        #[tokio::test]
        async fn a_suspend_after_a_scoped_read_captures_its_page_refuses_delivery() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            let read = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await.unwrap();
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            suspension::restrict_to_erasure(seat.maintenance()).await;
            let mut chunks = read.chunks;
            let delivered = chunks.next().await.expect("the captured page is answered");
            assert!(matches!(delivered, Err(Reason::Suspended(_))), "{:?}", delivered.err());
        }

        /// A typed change page read of `writer`'s database by a feed opened under no writer epoch, whose one interest
        /// (id 1) follows every place of `app.rows` under its own call bound to the writer epoch `epoch`, held at
        /// `pause` once its page is captured.
        async fn paused_poll(writer: &Arc<HostedDatabase>, epoch: u64, pause: &Arc<Pause>) -> tokio::task::JoinHandle<Outcome<FeedPage>> {
            use rtdb_typed::{model::TableName, submit as typed};

            let after = writer.handle().applied_head().await.unwrap().cut().basis.position();
            let change = typed::Submit {
                fence_lineage: None, blinding: None,
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([8; 16]).unwrap(),
                guards: vec![],
                ops: vec![typed::Mutation::Put {
                    table: TableName::new("app", "rows").unwrap(),
                    row: typed::PutRow {
                        bound_debits: Default::default(),
                        id: b"captured".to_vec(), place: b"public".to_vec(), units: Default::default(),
                        valid_from: None, valid_to: None, expires: None, columns: Default::default(),
                    },
                }],
                alternative: None,
                within: None,
            };
            let receipt = writer.adapter_submit(
                epoch, [0; 32], change, None,
                rtdb_value::scope::DecisionScope::unrestricted(), &CancellationToken::new(),
            ).await.unwrap().0;
            assert!(matches!(receipt.adapter, Some(typed::Evidence::Applied { branch: typed::Branch::Primary, .. })));
            let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
            let principal = configured_for_orders("reader", rights, writer.memory()).await;
            let call = |epoch| Call::unbound(
                rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
                Arc::clone(&principal), CancellationToken::new(), epoch,
            );
            let opened = call(None).paused_after_capture(Arc::clone(pause));
            let opened = opened.bind_read(writer_reading(writer)).unwrap();
            let interest = call(Some(epoch)).bind_read(writer_reading(writer)).unwrap();
            let port = FeedPort::new(opened, None, RequestOrigin::default(), None, None);
            let mut pending = tokio::spawn(async move {
                let mut interests = InterestIndex::default();
                assert!(interests.register_authority(1, Admission { authority: interest, scope: ScopeFilter::Unrestricted, lapses_at: None }, None));
                interests.register(1, every_row(), 1, None).unwrap();
                let open = typed_changes();
                port.change_page(FeedRead { interests: &interests, after, after_event: None, open: &open, witness_after: None, holds_nothing_at: None, drain_through: None }).await
            });
            tokio::select! {
                () = pause.ready.notified() => pending,
                result = &mut pending => panic!("the feed finished before its capture: {:?}", result.map(|reply| reply.err())),
                () = tokio::time::sleep(Duration::from_secs(5)) => {
                    pending.abort();
                    panic!("the feed did not capture a page")
                }
            }
        }

        #[tokio::test]
        async fn an_applied_write_outside_the_watched_table_or_place_does_not_open_a_page() {
            use crate::protocol::ChangeFeedPort;
            use rtdb_typed::{model::{TableDef, TableName}, submit as typed};

            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &registers).await;
            let watched = TableName::new("app", "rows").unwrap();
            let other = TableName::new("app", "other").unwrap();
            let order = |key: u8, ops| {
                let writer = Arc::clone(&writer);
                async move {
                    let change = typed::Submit {
                        fence_lineage: None, blinding: None,
                        database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
                        ops, guards: vec![], alternative: None, within: None,
                    };
                    let (receipt, _) = writer.adapter_submit(
                        epoch, [0; 32], change, None,
                        rtdb_value::scope::DecisionScope::unrestricted(), &CancellationToken::new(),
                    ).await.unwrap();
                    assert!(matches!(receipt.adapter, Some(typed::Evidence::Applied { .. })));
                    receipt.basis.position()
                }
            };
            let define = |table| typed::Mutation::Define(TableDef {
                table, columns: vec![], indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
                domain: None,
            });
            let after = order(1, vec![define(watched.clone()), define(other.clone())]).await;
            let port = feed(&writer).await;
            let admission = port.admit_authority(&proto::InterestAuthority::default()).await.unwrap();
            let mut interests = InterestIndex::default();
            assert!(interests.register_authority(1, admission, None));
            let selection = rtdb_typed::interest::Selection { places: [b"home".to_vec()].into(), ..every_row() };
            interests.register(1, selection, 1, None).unwrap();
            let open = typed_changes();
            let read = FeedRead { interests: &interests, after, after_event: None, open: &open, witness_after: None, holds_nothing_at: None, drain_through: None };
            assert!(matches!(port.page(read).await.unwrap(), FeedPage::Read(answer, _, _) if matches!(answer.value(), RowChangeResponse::Page(_))));

            let put = |table, place: &[u8]| typed::Mutation::Put {
                table,
                row: typed::PutRow {
                    bound_debits: Default::default(),
                    id: b"one".to_vec(), place: place.to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None, columns: Default::default(),
                },
            };
            order(2, vec![put(other, b"home")]).await;
            assert!(tokio::time::timeout(Duration::from_millis(100), port.advanced(read, None)).await.is_err());
            order(3, vec![put(watched.clone(), b"away")]).await;
            assert!(tokio::time::timeout(Duration::from_millis(100), port.advanced(read, None)).await.is_err());
            let through = order(4, vec![put(watched, b"home")]).await;
            assert!(tokio::time::timeout(Duration::from_secs(5), port.advanced(read, None)).await.unwrap().is_ok());
            let FeedPage::Read(answer, _, _) = port.page(read).await.unwrap() else { panic!("a watched page") };
            let RowChangeResponse::Page(page) = answer.split().0 else { panic!("expected a page of rows") };
            assert_eq!(page.through.unwrap().position.unwrap(), through);
            assert_eq!(page.groups.iter().flat_map(|group| &group.events).count(), 1);
        }

        #[tokio::test]
        async fn a_protected_feed_admits_every_place_and_checks_the_interests_writer_epoch() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let port = feed(&writer).await;
            let unbound = proto::InterestAuthority::default();
            let unbound = port.admit_authority(&unbound).await.unwrap();
            port.admit(&unbound, &every_row()).await.unwrap();
            assert_eq!(unbound.authority.writer_epoch, None);
            let bound = proto::InterestAuthority { writer_epoch: Some(epoch), ..Default::default() };
            let admitted = port.admit_authority(&bound).await.unwrap();
            port.admit(&admitted, &every_row()).await.unwrap();
            assert_eq!(admitted.authority.writer_epoch, Some(epoch));
            assert_eq!(admitted.lapses_at, None, "configured credentials do not lapse");
            let stale = proto::InterestAuthority { writer_epoch: Some(epoch + 1), ..Default::default() };
            assert!(matches!(port.admit_authority(&stale).await.err(), Some(Reason::WriterEpochStale(_))));
        }

        #[tokio::test]
        async fn a_chain_an_interest_presents_on_a_listener_admitting_no_chain_is_unauthorized() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let chained = proto::InterestAuthority { capability_chain: bytes::Bytes::from_static(b"chain"), writer_epoch: None };
            assert!(matches!(feed(&writer).await.admit_authority(&chained).await.err(), Some(Reason::Unauthorized(_))));
        }

        /// A swap seals the ledger before it, so a writer of some labels is refused by the typed reason for a missing right.
        #[tokio::test]
        async fn a_lineage_swap_needs_write_over_every_label_of_its_next_ledger() {
            use rtdb_database::{attached::{AttachmentGeneration, LocalAttachment}, serving::AttachmentAccess};
            use rtdb_value::scope::ScopeGrant;

            struct Orders {
                generation: Arc<AttachmentGeneration>,
                placed: HostedDatabase,
            }
            impl LocalAttachment for Orders {
                fn name(&self) -> &str { "orders" }
                fn attachment_generation(&self) -> &Arc<AttachmentGeneration> { &self.generation }
                fn cancel(&self) {}
            }
            impl ServingAttachment for Orders {
                fn placed(&self) -> &HostedDatabase { &self.placed }
            }

            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (_, epoch, seat) = writer(&cell, &registers).await;
            let orders: Arc<dyn ServingAttachment> = Arc::new(Orders {
                generation: Arc::new(AttachmentGeneration { database: DATABASE.into(), writer_epoch: epoch }),
                placed: HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory))
                    .with_attachment_access(AttachmentAccess::Open),
            });
            let write = RightSet::only(Right::Write);
            let every_read = write.with(Right::Read).with(Right::ReadProtected);
            let team = || ScopeGrant { read: [b"team".to_vec()].into(), write: [b"team".to_vec()].into() };
            for (grant, admitted) in [
                (PolicyGrant::rights(write), true),
                (PolicyGrant::rights(every_read), true),
                (PolicyGrant::scoped(write, team()), false),
                (PolicyGrant::scoped(every_read, team()), false),
            ] {
                let principal = granted_on_orders("swapper", grant, &cell.memory).await;
                let call = Call::unbound(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(),
                    principal, CancellationToken::new(), None)
                    .bind_writer(Arc::clone(&orders), WriterVerb::SwapFenceLineage).unwrap();
                let Ok(change) = call.permit_change() else { panic!("the verb table calls a swap a change") };
                let expected = if admitted { Ok(()) } else { Err(Reason::Forbidden(proto::Empty {})) };
                assert_eq!(call.permit_lineage_swap(change).map(drop), expected);
            }
        }

        #[tokio::test]
        async fn a_suspend_during_a_scoped_typed_change_poll_delivers_no_page() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            suspension::restrict_to_erasure(seat.maintenance()).await;
            pause.release.notify_one();
            let (id, reason) = lapsed(pending.await.unwrap());
            assert_eq!(id, 1);
            assert!(matches!(reason, Reason::Suspended(_)), "{reason:?}");
        }

        #[tokio::test]
        async fn a_successor_fencing_after_a_captured_typed_change_page_refuses_it() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            tokio::time::sleep(Duration::from_millis(log.limits.quiet_ms())).await;
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = log.head().await.unwrap().version.0;
            pause.release.notify_one();
            let (id, reason) = lapsed(pending.await.unwrap());
            assert_eq!(id, 1);
            assert!(fenced_by(&reason, successor_epoch), "{reason:?}");
            drop(successor);
        }

        #[tokio::test]
        async fn typed_visibility_at_the_place_protects_reads_followers_changes_and_decisions() {
            use rtdb_typed::submit as typed;
            use rtdb_typed::model::TableName;
            use crate::protocol::ChangeFeedPort;

            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let registers = DueStore::in_memory();
            let (writer, epoch, _) = writer(&cell, &registers).await;
            let cancellation = CancellationToken::new();
            let table = TableName::new("app", "governed").unwrap();
            let submit = |retry: u8, op| typed::Submit {
                fence_lineage: None, blinding: None,
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry.max(1); 16]).unwrap(), guards: vec![], ops: vec![op], alternative: None, within: None,
            };
            let bound = writer.adapter_writer(&cancellation).await.unwrap();
            let binding = WriterBinding { database: TENANT, db_log: bound.db_log, epoch: WriterEpoch(epoch) };
            let request = proto::SubmitRequest {
                database_id: to_wire(TENANT),
                retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(vec![21; 16].into())) }),
                mutations: vec![proto::Mutation {
                    bound_debits: Vec::new(),
                    op: Some(proto::mutation::Op::Define(proto::TableDef {
                        table: Some(typed_wire::table_to_wire(&table)),
                        valid_mode: Some(proto::ValidMode::None as i32),
                        expires: Some(false),
                        visible_by: Some(proto::table_def::VisibleBy::Visibility(proto::table_def::Visibility { column: "_place".into() })),
                        placement: Some(proto::table_def::Placement::Home(proto::Empty {})),
                        ..Default::default()
                    })),
                }],
                within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
            };
            let define = lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
            let declaration = writer.adapter_submit(epoch, [7; 32], define, None,
                rtdb_value::scope::DecisionScope::unrestricted(), &cancellation).await.unwrap().0;
            assert!(matches!(declaration.adapter, Some(typed::Evidence::Applied { branch: typed::Branch::Primary, .. })));
            let put = submit(23, typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    bound_debits: Default::default(),
                    id: b"k".to_vec(), place: b"home".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: Default::default(),
                },
            });
            let receipt = writer.adapter_submit(epoch, [7; 32], put, None, rtdb_value::scope::DecisionScope::unrestricted(), &cancellation).await.unwrap().0;
            let at = receipt.basis.position();
            let guarded = typed::Submit {
                fence_lineage: None, blinding: None,
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([24; 16]).unwrap(),
                guards: vec![typed::Guard::Absent { predicate: rtdb_typed::filter::Predicate {
                    table, places: [b"home".to_vec()].into(), families: Default::default(),
                    valid: rtdb_typed::filter::ValidSelect::All, filter: None,
                } }],
                ops: vec![], alternative: None, within: None,
            };
            let refused = writer.adapter_submit(
                epoch, [7; 32], guarded, None,
                ScopeFilter::PublicOnly.for_decision(), &cancellation,
            ).await.err().expect("unreadable winner refuses the guard");
            assert!(matches!(refusal_of(&refused), Reason::ProtectedRowUnreadable(_)));
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let wire_table = proto::Table { schema: "app".into(), name: "governed".into() };
            let place = bytes::Bytes::from_static(b"home");
            let request = ReadRequest {
                database: "orders".into(), selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(at)), wait_millis: 10_000,
                queries: vec![proto::Query {
                    predicate: Some(proto::Predicate { table: Some(wire_table.clone()), places: vec![place.clone()], ..Default::default() }),
                    shape: Some(proto::query::Shape::Count(proto::Empty {})),
                    staged: None,
                    section_after: None,
                }],
                ..read()
            };
            let selection = typed_wire::selection(&proto::Selection {
                table: Some(wire_table), places: vec![place], ..Default::default()
            }).unwrap();
            let make_call = async |rights| {
                let principal = configured_for_orders("reader", rights, &cell.memory).await;
                Call::unbound(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), principal, cancellation.clone(), None)
            };
            let read = RightSet::only(Right::Read);
            let mut interests = InterestIndex::default();
            for (id, (rights, count)) in [(read, 0), (read.with(Right::ReadProtected), 1)].into_iter().enumerate() {
                for attachment in [&writer, &follower] {
                    let bound = make_call(rights).await.bind_read(replica(Arc::clone(attachment), &request)).unwrap();
                    let mut read = Arc::new(bound).checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
                    let reply = read.next().await.unwrap().unwrap();
                    assert!(matches!(&reply.answers[0].answer, Some(proto::answer::Answer::Count(n)) if *n == count));
                    assert!(matches!(&reply.definitions[0].visible_by,
                        Some(proto::table_def::VisibleBy::Visibility(label)) if label.column == "_place"));
                }
                let bound = make_call(rights).await.bind_read(replica(Arc::clone(&writer), &request)).unwrap();
                let port = FeedPort::new(bound, None, RequestOrigin::default(), None, None);
                let admission = port.admit_authority(&proto::InterestAuthority::default()).await;
                if count == 0 {
                    assert_eq!(admission.err(), Some(Reason::Unsupported(proto::refusal::Unsupported {
                        feature: "row-visibility".into(),
                    })));
                    continue;
                }
                let admission = admission.unwrap();
                port.admit(&admission, &selection).await.unwrap();
                let id = id as u64 + 1;
                assert!(interests.register_authority(id, admission, None));
                interests.register(id, selection.clone(), id, None).unwrap();
            }
            let bound = make_call(read.with(Right::ReadProtected)).await.bind_read(replica(writer, &request)).unwrap();
            let port = FeedPort::new(bound, None, RequestOrigin::default(), None, None);
            let page = port.change_page(FeedRead {
                interests: &interests, after: declaration.basis.position(), after_event: None, open: &typed_changes(), witness_after: None, holds_nothing_at: None, drain_through: None,
            }).await.unwrap();
            let FeedPage::Read(answer, _, _) = page else { panic!("expected Changes page") };
            let RowChangeResponse::Page(page) = answer.split().0 else { panic!("expected a page of rows") };
            assert_eq!(page.groups.iter().flat_map(|group| &group.events).map(|event| event.interest.unwrap()).collect::<Vec<_>>(), [2]);
        }

        /// A pool read of a database another node writes is served from its follower at an admitted cut at or above
        /// the min cut it must see; a min cut the follower has not applied is refused, never answered below it.
        #[tokio::test]
        async fn a_followed_read_answers_at_its_min_cut_and_refuses_a_cut_its_follower_has_not_applied() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let defined = writer.handle().applied_head().await.unwrap().cut().basis.position();
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let read_on = |request: &ReadRequest| {
                let reading = replica(Arc::clone(&follower), request);
                let request = request.clone();
                async move { Arc::new(call(None).await.bind_read(reading).unwrap()).checked_read(DecodedRead::try_from(&request).unwrap()).await }
            };

            let at_least = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(defined)), wait_millis: 10_000, ..typed_read() };
            let mut chunks = read_on(&at_least).await.unwrap().chunks;
            let page = chunks.next().await.expect("the follower answers").unwrap();
            let answered = page.cut.unwrap().position.unwrap();
            assert!(answered >= defined, "answered at {answered}, below the min cut {defined}");

            let ahead = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(answered + 1)), wait_millis: 0, ..typed_read() };
            assert_eq!(read_on(&ahead).await.err(), basis_ahead_refusal());
        }

        /// An exact read is served by a replica only once the replica has applied its position; a position it has not
        /// applied is refused, to be retried, never answered at the replica's own head.
        #[tokio::test]
        async fn a_replica_answers_an_exact_read_once_it_has_applied_the_position_and_refuses_one_it_has_not() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let defined = writer.handle().applied_head().await.unwrap().cut().basis.position();
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let read_on = |request: &ReadRequest| {
                let reading = replica(Arc::clone(&follower), request);
                let request = request.clone();
                async move { Arc::new(call(None).await.bind_read(reading).unwrap()).checked_read(DecodedRead::try_from(&request).unwrap()).await }
            };

            let exact = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(defined)), wait_millis: 10_000, ..typed_read() };
            let mut chunks = read_on(&exact).await.unwrap().chunks;
            let page = chunks.next().await.expect("the replica answers once it applied the position").unwrap();
            assert_eq!(page.cut.unwrap().position.unwrap(), defined);

            let applied = follower.handle().follower_progress().await.unwrap().position;
            let ahead = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(applied + 1)), wait_millis: 0, ..typed_read() };
            assert_eq!(read_on(&ahead).await.err(), basis_ahead_refusal());
        }

        #[tokio::test]
        async fn a_certified_replica_read_answers_the_certified_cut_even_with_a_newer_applied_head() {
            use rtdb_typed::{model::TableName, submit as typed};

            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            define(&writer).await;
            let scope = rtdb_typed::read::ReadIndexScope { epoch: WriterEpoch(epoch), pool: None };
            let basis = writer.handle().certify_read_index(Some(scope)).await.unwrap();
            let (newer, _) = writer.adapter_submit(epoch, [0; 32], typed::Submit {
                fence_lineage: None, blinding: None,
                database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([4; 16]).unwrap(),
                guards: Vec::new(), alternative: None, within: None,
                ops: vec![typed::Mutation::Put {
                    table: TableName::new("app", "rows").unwrap(),
                    row: typed::PutRow {
                        id: b"newer".to_vec(), place: b"public".to_vec(), units: Default::default(),
                        valid_from: None, valid_to: None, expires: None, columns: Default::default(),
                        bound_debits: Default::default(),
                    },
                }],
            }, None, ScopeFilter::Unrestricted.for_decision(), &CancellationToken::new())
                .await.unwrap();
            assert!(matches!(newer.adapter, Some(typed::Evidence::Applied { .. })));
            let followed = rtdb_database::DatabaseHandle::follow(Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
            let applied = follower.handle().follower_head().unwrap().cut().basis;
            assert!(applied.position() >= newer.basis.position() && newer.basis.position() > basis.position());

            let read_on = |basis| {
                let reading = Reading::Replica {
                    attachment: Arc::clone(&follower), read: ReplicaRead::from_read_index(basis), name: "orders".into(),
                    signed_cut: None,
                };
                async move {
                    let request = ReadRequest { report_work: true, ..typed_read() };
                    Arc::new(call(None).await.bind_read(reading).unwrap()).checked_read(DecodedRead::try_from(&request).unwrap()).await
                }
            };
            let current = writer.handle().certify_read_index(None).await.unwrap();
            assert_eq!(current, applied);
            drop(read_on(current).await.unwrap());
            let historical = read_on(basis).await.unwrap();
            let mut chunks = historical.chunks;
            let page = chunks.next().await.unwrap().unwrap();
            assert_eq!(page.cut.unwrap().position.unwrap(), basis.position());
            assert_eq!(page.work[0].served_by_replica, Some(true));
            let replica_plan = rtdb_adapter_api::typed::work::plan_receipt_from_wire(
                page.work[0].plan.as_ref().expect("replica read carries plan receipt"),
            ).unwrap();
            assert_eq!(replica_plan.domain, rtdb_typed::planning::PlanDomain::Scan);
            assert_eq!(replica_plan.chosen, rtdb_typed::planning::PhysicalStrategy::PlaceScan);
            assert!(matches!(page.answers[0].answer, Some(proto::answer::Answer::Count(0))));
            let ahead = rtdb_value::coord::Cut::new(basis.database_id(), applied.position() + 1);
            assert_eq!(read_on(ahead).await.err(), basis_ahead_refusal());
        }

        /// A followed replica never answers an uncertified head read, whatever seal evidence it requests.
        #[tokio::test]
        async fn a_followed_replica_refuses_a_head_read() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = HostedDatabase::new(followed, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
            for evidence in [
                rtdb_database::feeds::AdapterReadEvidence::None,
                rtdb_database::feeds::AdapterReadEvidence::Exact,
            ] {
                let refused = follower.adapter_read(Vec::new(), None, evidence, &ScopeFilter::Unrestricted, &CancellationToken::new(), false).await.err()
                    .expect("a replica refuses a head read");
                assert_eq!(refused.code, rtdb_database::errors::DATABASE_NOT_HELD);
            }
            writer.adapter_read(Vec::new(), None, rtdb_database::feeds::AdapterReadEvidence::None, &ScopeFilter::Unrestricted, &CancellationToken::new(), false)
                .await.expect("the writer answers a head read at its confirmed head");
        }

        #[tokio::test]
        async fn a_typed_change_page_valid_at_its_final_scope_check_is_delivered() {
            let registers = DueStore::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            pause.release.notify_one();
            match pending.await.unwrap().expect("a feed reply") {
                FeedPage::Read(answer, _, _) => {
                    let RowChangeResponse::Page(page) = answer.split().0 else { panic!("expected a page of rows") };
                    assert_eq!(page.groups.iter().flat_map(|group| &group.events).count(), 1);
                }
                FeedPage::AuthorityLapsed(lapsed) => panic!("the interest authority lapsed: {lapsed:?}"),
                _ => panic!("expected one typed change page"),
            }
        }

        #[tokio::test]
        async fn ordinary_committed_read_emits_conservative_fleet_clock_bounds_without_idle_beacons() {
            let registers = DueStore::in_memory();
            let clock = Arc::new(std::sync::atomic::AtomicI64::new(10));
            let now = Arc::clone(&clock);
            let cell = HostedCell::new(Arc::new(move || Timestamp(now.load(std::sync::atomic::Ordering::Relaxed))));
            let (writer, epoch, _seat) = writer(&cell, &registers).await;
            define(&writer).await;

            // Ordinary head read with no idle beacon still carries the fleet's conservative X-7 clock bounds.
            let expected_bounds = writer
                .fleet_clock_bounds()
                .expect("seated writer exposes live fleet clock bounds");
            let req = ReadRequest {
                identity: Some(read_request::Identity::DatabaseId(to_wire(TENANT))),
                queries: Vec::new(),
                ..Default::default()
            };
            let mut chunks = reading(&writer, epoch)
                .await
                .checked_read(DecodedRead::try_from(&req).unwrap())
                .await
                .unwrap()
                .chunks;
            let page = chunks.next().await.unwrap().unwrap();
            let evidence = page
                .clock_bounds
                .as_ref()
                .expect("ordinary committed ReadPage carries ClockBoundsEvidence");
            let verified = rtdb_adapter_api::evidence::clock_bounds::verify_unsealed(evidence).unwrap();
            assert_eq!(verified, expected_bounds);
        }
    }
}
