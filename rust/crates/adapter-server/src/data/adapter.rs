//! The data calls the service `rtdb.data.v1.Data` binds (Pass N §3.3: decode, then port): an admitted call bound to the
//! database its request names, driving that database's session attachment directly.
//!
//! A read call binds a catalog attachment or, through pool ingress and only for a read bounded by its own cut, a
//! followed replica; a writer call binds only a catalog attachment, the one that serves the adapter's lifecycle verbs
//! (feed holds, erase status) and its erasures.


use rtdb_adapter_api::evidence::edep;
use rtdb_typed::filter::WitnessSelection;
use rtdb_typed::interest::{IndexedSelection, WitnessInterest};
use rtdb_adapter_api::typed as typed_wire;
use futures::StreamExt;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;
use super::decode::{DecodedEraseStatus, DecodedRead};
#[cfg(test)]
use crate::protocol::{lower_data_submit, proto::SubmitRequest, reservation_turn};
#[cfg(test)]
use crate::protocol::proto::ReadRequest;

use crate::protocol::pages::{
    TypedChangeSource, TypedChangesRead, certified_cut_evidence, frame_sealed_exactly, project_typed_changes, read_cut, sealed_exactly,
    typed_read_page,
};
use crate::protocol::{
    ChangeFeedPort, ConflictReservation, DataSubmitError, database::to_wire, verbs, EraseStatus, FeedPage, FeedRead, Outcome, ReadStream,
    RowChangeResponse, SubmitAnswer, SubmitOrder, SubmitResult, WriterBinding, anomaly_refusal,
    proto::{self, refusal::Reason},
    receipt_submit,
    interests::{Admission, InterestId, InterestIndex, KeyedInterest},
    verbs::WitnessAdvances,
};
use rtdb_database::{MinCut, ReplicaRead};
use rtdb_value::coord::{DatabaseId, SpeculativeGeneration, Version, WriterEpoch};
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, FeedPinRequest, feed_pin_name};
use rtdb_auth::{Coverage, Principal, Right};
use rtdb_value::labels::ReaderScope;
use rtdb_cell::handoff::HandToSuccessor;
use rtdb_effects::{WallClock, WallTime};
use rtdb_database::feeds::AdapterReadDelivery;
use rtdb_database::read_progress::{FeedAdvance, FeedFamilyBasis, InflightBasis};
use rtdb_typed::submit::SubmitWork;
use rtdb_database::serving::{AdapterLifecyclePort, HostedDatabase, ServingAttachment};
use rtdb_tx::transact::LiveWitness;
use rtdb_index::witness::WitnessEvidence;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::error::{Anomaly, Kind, NotFoundKind};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use rtdb_grpc::origin::RequestOrigin;
use rtdb_auth::chain::ChainAdmission;

mod publication;
mod change_feed;
pub(crate) use change_feed::FeedPort;
use change_feed::AttachedChanges;
pub(super) use publication::{PublicationTarget, target as publication_target};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriterPurpose {
    Serving,
    Erasure,
    Speculative,
}

/// A pool member's ingress: the replica of a database another node may write, for a bounded read, and the writer's
/// node for a writer call, a change feed and a linearizable read.
#[async_trait::async_trait]
pub trait AdapterIngress: Debug + Send + Sync {
    fn pool(&self) -> &str;

    /// Opens a followed handle for a caller-bounded or writer-certified read.
    /// A caller-bounded read at a node may be relayed to a follower.
    async fn reader(
        &self, name: &str, principal: &Principal, origin: RequestOrigin, read: ReplicaRead,
    ) -> rtdb_value::error::Result<ReaderTarget>;

    async fn writer(&self, name: &str, principal: &Principal, origin: RequestOrigin, purpose: WriterPurpose) -> rtdb_value::error::Result<WriterTarget>;

    fn read_indexes(&self) -> Option<&dyn ReadIndexRouting> { None }
    fn family_member_routing(&self) -> Option<&dyn FamilyMemberRouting> { None }

    async fn recheck_certified_read(
        &self, _name: &str, _database: DatabaseId, _principal: &Principal,
    ) -> rtdb_value::error::Result<()> {
        Err(Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "This process serves no certified read"))
    }
}

#[async_trait::async_trait]
pub trait FamilyMemberRouting: Send + Sync {
    async fn member_read_skew(&self, member: DatabaseId) -> rtdb_value::error::Result<Option<Duration>>;

    fn family_subject_history(
        &self, member: DatabaseId,
    ) -> rtdb_value::error::Result<rtdb_database::serving::FamilySubjectHistory>;

    async fn family_root(
        &self, name: &str, account: Option<&str>,
    ) -> rtdb_value::error::Result<(DatabaseId, rtdb_database::read_tokens::ReadTokens)>;

    async fn family_members(
        &self, roster: &mut rtdb_cell::pool_reads::FamilyRoster, visits: &mut u32, max_members: usize,
    ) -> rtdb_value::error::Result<Option<std::collections::BTreeSet<DatabaseId>>>;

    async fn family_member_pool(&self, member: DatabaseId) -> rtdb_value::error::Result<rtdb_value::names::PoolName>;

    async fn admit_routed_family(
        &self, root: DatabaseId, root_name: Option<&str>, member: DatabaseId, home: &rtdb_value::names::PoolName,
        account: Option<&str>, coverage: &Coverage,
    ) -> rtdb_value::error::Result<()>;

    async fn admit_family_member(
        &self, member: DatabaseId, account: Option<&str>, coverage: &Coverage,
    ) -> rtdb_value::error::Result<()>;

    async fn family_member_target(
        &self, member: DatabaseId, origin: RequestOrigin,
    ) -> rtdb_value::error::Result<FamilyMemberTarget>;
}

pub enum FamilyMemberTarget {
    Writer(WriterTarget),
    Dormant(HostedDatabase),
}

/// Placement for the pool node that initiates and certifies head reads.
#[async_trait::async_trait]
pub trait ReadIndexRouting: Send + Sync {
    fn count_certified(&self, database: DatabaseId, now: rtdb_effects::Tick) -> FollowerFanout;

    async fn certified_follower(
        &self, database: DatabaseId, fanout: FollowerFanout, origin: RequestOrigin,
    ) -> rtdb_value::error::Result<rtdb_net::NetStream>;
}

#[derive(Clone, Copy)]
pub struct FollowerFanout {
    pub width: std::num::NonZeroU32,
    pub ticket: u64,
}

/// Where a bounded read runs.
pub enum ReaderTarget {
    /// On this member, from the followed replica of the database.
    Replica(Arc<HostedDatabase>),
    /// On the follower the pool placed the database's reads on, over the peer relay.
    Peer(rtdb_net::NetStream),
}

pub enum WriterTarget {
    Local { catalog: String, hold: Box<dyn Send + Sync> },
    Peer(rtdb_net::NetStream),
}

/// The database a read call is bound to.
#[derive(Clone)]
pub(crate) enum Reading {
    /// This node's catalog attachment, the database's writer here, which each delivered reply re-checks: it answers
    /// every read, a linearizable one at its confirmed head.
    Catalog(Arc<dyn ServingAttachment>),
    /// Through pool ingress, the followed replica of a database another node may write, bound to the one bounded read
    /// it may answer: at or above that read's cut, once the replica has applied it, never at the replica's own head.
    Replica { attachment: Arc<HostedDatabase>, read: ReplicaRead, name: String, covering_seal: Option<proto::SealEvidence> },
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
    pub(crate) monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn WallClock>,
    database: D,
    pub(crate) principal: Arc<Principal>,
    pub(crate) cancellation: CancellationToken,
    /// The writer epoch the call is bound to; `None` for a call under the database's own authority.
    pub(crate) writer_epoch: Option<u64>,
    pub(super) descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    /// The composition's installed placed cut verifier, which encodes a carried certificate for the wire; without one a
    /// placed cut is refused typed.
    pub(crate) cut_verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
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

/// A read call: bound to a catalog attachment or a pool reader.
pub(crate) type ReadCall = Call<Reading>;
/// A writer call: bound only to a catalog attachment, the one that serves the adapter's lifecycle verbs.
pub(crate) type WriteCall = Call<Arc<dyn ServingAttachment>>;

impl Call<()> {
    /// A call not yet bound to a database.
    pub(crate) fn unbound(
        monotonic: Arc<dyn rtdb_effects::Monotonic>, wall: Arc<dyn WallClock>, principal: Arc<Principal>,
        cancellation: CancellationToken, writer_epoch: Option<u64>, cut_verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
    ) -> Self {
        Self {
            monotonic, wall, database: (), principal, cancellation, writer_epoch, descendant_reader: None, cut_verifier,
            #[cfg(test)]
            captured: None,
        }
    }

    /// Test only: the call, holding each change poll at `pause` between its captured page and its final scope check.
    #[cfg(test)]
    pub(crate) fn paused_after_capture(self, pause: Arc<Pause>) -> Self {
        Self { captured: Some(pause), ..self }
    }

    pub(crate) fn bind<D: Serves>(self, database: D, needed: Right) -> rtdb_value::error::Result<Call<D>> {
        let Self {
            monotonic, wall, database: (), principal, cancellation, writer_epoch, descendant_reader, cut_verifier,
            #[cfg(test)]
            captured,
        } = self;
        if let Some(capability) = principal.capability() {
            let now = wall.now();
            capability.check(now)?;
            if !capability.rights().contains(needed) {
                return Err(Anomaly::from_code(rtdb_auth::errors::CAPABILITY, "The capability does not grant the required right"));
            }
            // A feed-key interval binds to the database the request names: its birth feed key must lie inside it.
            let attachment = database.serving();
            let covered = match capability.coverage() {
                Coverage::Cell => true,
                Coverage::Database { id, .. } => *id == attachment.database_id(),
                Coverage::KeyRanges { ranges } => {
                    attachment.feed_key().is_some_and(|key| ranges.iter().any(|range| range.contains(key)))
                }
            };
            if !covered {
                return Err(Anomaly::from_code(rtdb_auth::errors::CAPABILITY, "The capability does not cover this database"));
            }
        }
        Ok(Call {
            monotonic, wall, database, principal, cancellation, writer_epoch, descendant_reader, cut_verifier,
            #[cfg(test)]
            captured,
        })
    }
}

fn every_place_read_allowed(writer_epoch: Option<u64>, principal: &Principal, name: &str) -> bool {
    let rights = principal.capability().map_or_else(|| principal.rights_on(name), |capability| capability.rights());
    writer_epoch.is_some() || (rights.contains(Right::Read) && principal.reader_scope(name) == ReaderScope::Unrestricted)
}

fn span_guard_allowed(principal: &Principal, name: &str) -> bool {
    let rights = principal.capability().map_or_else(|| principal.rights_on(name), |capability| capability.rights());
    rights.contains(Right::Write) && rights.contains(Right::Span) && every_place_read_allowed(None, principal, name)
}

impl<D: Serves> Call<D> {
    /// Each interest uses its own bound authority. The delivery scope check confirms any named writer epoch.
    fn admit_every_place(&self, every: bool) -> Outcome<()> {
        if every && !every_place_read_allowed(self.writer_epoch, &self.principal, self.database.database_name()) {
            return Err(Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    fn mark_principal(&self) -> Option<[u8; 32]> {
        self.writer_epoch.is_none().then(|| match self.principal.user_id() {
            Some(user) => rtdb_typed::submit::principal_digest(user),
            None => self.principal.receipt_namespace().into_bytes(),
        })
    }

    pub(crate) fn database_id(&self) -> DatabaseId { DatabaseId(self.attachment().database_id()) }

    /// The database the call is bound to.
    pub(crate) fn database(&self) -> &D { &self.database }

    /// The placed database the call drives.
    pub(super) fn attachment(&self) -> &HostedDatabase { self.database.serving() }

    /// Checks the current scope and reader authority (writer epoch lease and capability or configured credentials).
    pub(crate) async fn bound_scope(&self) -> Outcome<()> {
        if let Some(epoch) = self.writer_epoch {
            self.attachment()
                .adapter_scope(epoch, self.principal.capability().map(|cap| cap.pool().as_str()))
                .await
                .map_err(|error| refusal_of(&error))?;
        }
        self.check_reader_authority().await
    }

    async fn check_reader_authority(&self) -> Outcome<()> {
        let now = self.wall.now();
        self.principal
            .revalidate(rtdb_value::timestamp::Timestamp(now.as_micros()))
            .await
            .map_err(|error| refusal_of(&error))?;
        if let Some(capability) = self.principal.capability() {
            capability.check(now).map_err(|error| refusal_of(&error))?;
        }
        Ok(())
    }

    pub(crate) async fn bound_scope_after_snapshot(&self, snapshot: rtdb_effects::Tick) -> Outcome<()> {
        // The scope check can use a segment head lease. Its linearization point follows the captured data.
        assert!(snapshot <= self.monotonic.now(), "the data snapshot precedes the final scope check");
        self.bound_scope().await
    }
}

/// A read's pages at one admitted cut, and the plaintext view that fences their delivery.
pub(crate) struct AdapterRead {
    pub(crate) chunks: ReadStream,
    pub(crate) delivery: Arc<dyn AdapterReadDelivery>,
}

impl ReadCall {
    pub(crate) async fn certify_read_index(&self) -> Outcome<rtdb_value::coord::Cut> {
        self.check_reader_authority().await?;
        let scope = self.writer_epoch.map(|epoch| rtdb_typed::read::ReadIndexScope {
            epoch: WriterEpoch(epoch),
            pool: self.principal.capability().map(|capability| capability.pool().as_str().to_owned()),
        });
        self.attachment().adapter_read_index(scope, self.mark_principal()).await.map_err(|error| refusal_of(&error))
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
        let name = self.database.name();
        let rights = self.principal.capability().map_or_else(|| self.principal.rights_on(name), |capability| capability.rights());
        if !self.principal.may_handoff_writer(name) && !(self.writer_epoch.is_some() && rights.contains(Right::Write)) {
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
        let scope = self.principal.reader_scope(self.database.name());
        let database = self.attachment();
        let mut applied = database.watch_applied().await;
        loop {
            // Subscribe before capture so a publication during the Describe is observed on the next turn.
            applied.mark_seen();
            let at = database.linearizable_head().await.map_err(|error| refusal_of(&error))?.cut().basis.position();
            let authority = rtdb_database::serving::AdapterReadAuthority { scope: &scope, mark_principal: self.mark_principal() };
            let (read, delivery) = database.adapter_read(
                vec![Read::Describe { table: table.clone() }.into()], Some(at), AdapterReadEvidence::None,
                authority, &self.cancellation, false,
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
                changed = applied.local_changed() => changed.map_err(|error| refusal_of(&error))?,
                _ = self.monotonic.sleep_until(until) => {},
                _ = self.cancellation.cancelled() => return Err(Reason::Unavailable(proto::Empty {})),
            }
        }
    }

    pub(crate) async fn reaction_lane_for_firing(
        &self, firing: rtdb_typed::submit::reaction::ReactionFiring,
    ) -> Result<rtdb_typed::submit::reaction::ReactionLaneLookup<rtdb_typed::changes::WriterChangeCursor>, Anomaly> {
        let scope = self.principal.reader_scope(self.database.name());
        rtdb_typed::submit::reaction::require_read_scope(Some(&scope))?;
        self.attachment().reaction_lane_for_firing(firing, submit_principal(&self.principal)).await
    }

    pub(crate) async fn named_global_changes(
        &self, keys: &std::collections::BTreeSet<Vec<u8>>, after: Option<rtdb_typed::submit::global_changes::Cursor>,
    ) -> Result<(rtdb_typed::submit::global_changes::Page, rtdb_database::read_progress::AppliedProgress), Anomaly> {
        self.attachment().named_global_changes(keys, after, &self.principal.reader_scope(self.database.name())).await
    }

    pub(crate) async fn global_generations(
        &self, records: &[rtdb_typed::submit::GlobalRef], at: Option<u64>,
    ) -> Outcome<proto::ReadGlobalGenerationsReply> {
        self.bound_scope().await?;
        let database = self.database_id();
        let scope = self.principal.reader_scope(self.database.name());
        let authority = rtdb_database::serving::AdapterReadAuthority { scope: &scope, mark_principal: self.mark_principal() };
        let (read, delivery) = self.attachment().adapter_read_global_generations(records, at, authority, &self.cancellation)
            .await.map_err(|error| read_cut_refusal(database, at, &error))?;
        let cut = read_cut(database, &read);
        let evidence = if let Some(certificate) = &read.certificate {
            certified_cut_evidence(certificate, at.is_some(), self.cut_verifier).map_err(|error| read_cut_refusal(database, Some(cut.position), &error))?
        } else {
            let sealed = if cut.position == 0 { None } else { Some(sealed_exactly(read.exact_seal.clone(), &cut)?) };
            let frame = read.frame.as_ref().map(crate::protocol::seal_evidence::frame_evidence).transpose()
                .map_err(|error| read_cut_refusal(database, Some(cut.position), &error))?;
            proto::ReadCutEvidence { frame, ..crate::protocol::pages::cut_evidence(read.frame_digest, sealed) }
        };
        let held = read.global_generations.ok_or_else(|| Reason::Unavailable(proto::Empty {}))?;
        let entries = held.entries.iter().map(|(record, generation)| {
            let record = typed_wire::global_ref_to_wire(record).map_err(|_| Reason::InvalidRequest(proto::Empty {}))?;
            Ok(proto::read_global_generations_reply::Entry { record: Some(record), generation: generation.map(|at| at.0) })
        }).collect::<Outcome<_>>()?;
        let mut reply = proto::ReadGlobalGenerationsReply {
            cut: Some(cut), incarnation: held.incarnation.bytes().to_vec().into(),
            entries, evidence: Some(evidence), seal: Default::default(),
        };
        if let Some(capability) = self.principal.capability() {
            let signer = capability.pool_signer().ok_or_else(|| Reason::Unavailable(proto::Empty {}))?;
            rtdb_adapter_api::evidence::globals::seal(&mut reply, capability.cell().as_str(), capability.pool().as_str(), &signer)
                .map_err(|error| refusal_of(&error))?;
        }
        let _grant = delivery.grant(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
        self.bound_scope_after_snapshot(self.monotonic.now()).await?;
        Ok(reply)
    }

    pub(crate) async fn covering_seal(&self) -> Option<proto::SealEvidence> {
        tip_evidence(self.attachment(), &self.cancellation).await
    }

    pub(crate) async fn place_census(
        &self, table: rtdb_typed::model::TableName, start: rtdb_typed::place_census::Start,
        limit: std::num::NonZeroUsize, pin_id: Option<u64>, report: &rtdb_typed::read::ReadReport,
    ) -> Outcome<(rtdb_typed::place_census::ObservedPage, Arc<dyn AdapterReadDelivery>)> {
        self.admit_every_place(true)?;
        self.bound_scope().await?;
        let scope = self.principal.reader_scope(self.database.name());
        let hold = pin_id.map(|id| principal_pin_name(&self.principal, id));
        let request = rtdb_typed::place_census::Request { table, start, limit, hold };
        let page = self.attachment().place_census(request, &scope, &self.cancellation, report).await
            .map_err(|error| refusal_of(&error))?;
        self.bound_scope().await?;
        Ok(page)
    }

    /// Every query answered over its selected places at one admitted cut, with the plaintext view of the read as its
    /// delivery fence: on the writer's catalog attachment, the confirmed head, the admitted head at or above the min
    /// cut, or an exact position within the history window; on a replica, only the bounded read it was bound to. The
    /// lineage's erase ledgers apply as they do to every read. Unchecked: a read is served only through
    /// [`ReadCall::checked_read`].
    async fn read(&self, request: DecodedRead) -> Outcome<AdapterRead> {
        use rtdb_database::feeds::AdapterReadEvidence;
        use rtdb_typed::filter::ValidSelect;

        let database = self.database_id();
        let at = request.at;
        let queries = request.queries?;
        if queries.iter().any(|query| query.query.is_describe()) {
            self.admit_describe()?;
        }
        self.admit_every_place(queries.iter().filter(|query| !query.query.is_describe()).flat_map(|query| query.query.predicates()).any(|predicate| predicate.every_place()))?;
        let tokens = self.attachment().read_tokens();
        let queries = crate::protocol::read_cursors::open_section_cursors(queries, &tokens).await?;
        let redeems_count = queries.iter().any(|query| matches!(query.shape, rtdb_typed::query::Shape::CountContributors(_)));
        let retained_refusal = |error: Anomaly| {
            if redeems_count && (error.is(&Kind::NotFound(NotFoundKind::CutRetired))
                || error.is(&Kind::Conflict(rtdb_value::error::ConflictKind::CutUndone)))
            {
                Reason::InvalidReadWitness(proto::Empty {})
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
        let read_evidence = match request.seal {
            Some(proto::SealKind::Exact) => AdapterReadEvidence::Exact,
            Some(proto::SealKind::Covering) => AdapterReadEvidence::Digest,
            None => AdapterReadEvidence::None,
        };
        let until = self.monotonic.now().saturating_add(request.wait);
        let scope = self.principal.reader_scope(self.database.name());
        let authority = rtdb_database::serving::AdapterReadAuthority { scope: &scope, mark_principal: self.mark_principal() };
        let ((read, view), speculative) = match (&self.database, at) {
            (Reading::Replica { .. }, typed_wire::ReadAt::Speculative) => return Err(Reason::NotSeat(proto::Empty {})),
            (Reading::Catalog(_), typed_wire::ReadAt::Speculative) => {
                let (rows, view, generation, position) = self.attachment().adapter_read_speculative(
                    queries, self.writer_epoch, self.principal.capability().map(|capability| capability.pool().as_str()),
                    &scope, &self.cancellation, request.work.clone(),
                ).await.map_err(|error| read_cut_refusal(database, None, &error))?;
                ((rows, view), Some(proto::SpeculativeReadHeader {
                    generation: Some(typed_wire::speculative_generation_to_wire(generation)), position,
                }))
            }
            (Reading::Replica { attachment, read, .. }, _) => {
                (attachment.adapter_read_replica(queries, *read, until, read_evidence, authority, &self.cancellation, request.work.clone()).await
                    .map_err(retained_refusal)?, None)
            }
            (Reading::Catalog(_), typed_wire::ReadAt::AtLeast(position)) => {
                let min_cut = MinCut { position, until };
                (self.attachment().adapter_read_at_least(queries, min_cut, read_evidence, authority, &self.cancellation, request.work.clone()).await
                    .map_err(|error| read_cut_refusal(database, None, &error))?, None)
            }
            (Reading::Catalog(_), typed_wire::ReadAt::Head | typed_wire::ReadAt::Exact(_)) => {
                (self.attachment().adapter_read(queries, at.exact(), read_evidence, authority, &self.cancellation, request.work.clone()).await
                    .map_err(retained_refusal)?, None)
            }
        };
        let mut read = read;
        let page = async {
            let cut = read_cut(database, &read);
            let (mut evidence, scan_opening) = if let Some(scan) = &read.scan {
                let (evidence, opening) = crate::protocol::pages::strict_scan_evidence(&read, scan, self.cut_verifier)
                    .map_err(|error| read_cut_refusal(database, Some(cut.position), &error))?;
                (Some(evidence), opening)
            } else {
                let evidence = match (read_evidence, &read.certificate) {
                    (AdapterReadEvidence::None, _) => None,
                    (asked, Some(certificate)) => {
                        let exact = asked == AdapterReadEvidence::Exact && at.exact().is_some()
                            && !rtdb_typed::read::ReadBinding::all_cell_bound(&read.read_bindings);
                        Some(certified_cut_evidence(certificate, exact, self.cut_verifier)
                            .map_err(|error| read_cut_refusal(database, Some(cut.position), &error))?)
                    }
                    (asked, None) => {
                        let exact = if cut.position == 0 { None } else { Some(sealed_exactly(read.exact_seal.clone(), &cut)?) };
                        let frame = read.frame.as_ref().map(crate::protocol::seal_evidence::frame_evidence).transpose()
                            .map_err(|error| read_cut_refusal(database, Some(cut.position), &error))?;
                        let (sealed, frame_sealed) = if asked == AdapterReadEvidence::Digest && cut.position > 0 {
                            let covering = match &self.database {
                                Reading::Replica { read, covering_seal, .. } if matches!(read.cut(), rtdb_database::ReplicaCut::Certified(_)) =>
                                    covering_seal.clone(),
                                Reading::Catalog(_) | Reading::Replica { .. } => self.covering_seal().await,
                            };
                            (covering, exact)
                        } else {
                            (exact, None)
                        };
                        Some(proto::ReadCutEvidence { frame, frame_sealed, ..crate::protocol::pages::cut_evidence(read.frame_digest, sealed) })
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
            if !redeems_count && (read.local_sections || speculative.is_none()) {
                let now = rtdb_value::timestamp::Timestamp(self.wall.now().as_micros());
                for (number, (selection, answer)) in selections.into_iter().zip(&read.answers).enumerate() {
                    let recordable = read.recorded_answers.get(number).is_some_and(Option::is_some);
                    let uses_text = matches!(&answer.answer, rtdb_typed::query::Answer::Ranked(_) | rtdb_typed::query::Answer::Fused { .. });
                    let indexed_members = answer.read_footprint().and_then(|footprint| footprint.derived.as_ref())
                        .is_some_and(|footprint| footprint.memberships().next().is_some());
                    // A summary of named places uses the same pinned witness judgment across owners as an indexed selection. One that names
                    // dynamic place families pins their window together with any membership groups (R86).
                    let aggregate = answer.read_footprint().is_some_and(|footprint| footprint.aggregate_contributor_digest.is_some());
                    let placed_summary = !read.local_sections && speculative.is_none()
                        && (counts[number] || aggregate)
                        && selection.as_ref().is_some_and(|(selection, _)| {
                            !selection.places.is_empty() || !selection.families.is_empty()
                        });
                    if complete_aggregates[number] && !(read.local_sections || indexed_members || selection.as_ref().is_some_and(|(_, exact)| *exact) || placed_summary) {
                        return Err(Reason::InvalidReadWitness(proto::Empty {}));
                    }
                    let witness = match (selection, answer.read_footprint().and_then(|footprint| footprint.derived.clone())) {
                        (Some((selection, exact_destinations)), Some(footprint))
                            if (read.local_sections || ((indexed_members || exact_destinations || placed_summary) && speculative.is_none()))
                                && (!uses_text || !answer.def.valid_time || matches!(selection.valid, ValidSelect::At(_))) =>
                        {
                            let evidence = WitnessEvidence::new(read.cut, read.incarnation, &scope, selection, footprint, now);
                            tokens.seal_witness(&evidence).await.map_err(|error| refusal_of(&error))?
                        }
                        _ => None,
                    };
                    // A footprint above the inline token's cap is held, never dropped: the placed answer's held handle retains it
                    // across the owners, and a requested summary witness requires one of those two forms.
                    if (indexed_members || placed_summary || complete_aggregates[number]) && witness.is_none() && !recordable {
                        return Err(Reason::InvalidReadWitness(proto::Empty {}));
                    }
                    if matches!(answer.answer, rtdb_typed::query::Answer::EmptyRange { first_occupied: None }) && witness.is_none() {
                        return Err(Reason::InvalidReadWitness(proto::Empty {}));
                    }
                    witnesses.push(witness);
                }
            }
            if speculative.is_some() && read.answers.iter().any(|answer| {
                use rtdb_typed::query::Answer;
                match &answer.answer {
                    Answer::SectionRows { .. } | Answer::SectionAggregate { resume: Some(_), .. } => true,
                    Answer::Ranked(page) | Answer::Nearest { page, .. } => page.resume.is_some(),
                    Answer::Fused { page, .. } => page.resume.is_some(),
                    _ => false,
                }
            }) {
                return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "typed.speculative-retained-cursor".into() }));
            }
            let mut page = typed_read_page(cut, &read, evidence, &witnesses, &tokens, self.cut_verifier).await?;
            if speculative.is_none() {
                for (index, wire) in page.answers.iter_mut().enumerate() {
                    let Some(queries) = fuse_queries.get(&index) else { continue };
                    let Some(proto::answer::Answer::Fused(fused)) = &mut wire.answer else { unreachable!() };
                    if let Some(records) = read.fuse_records.get(&index) {
                        for ((component, record), query) in fused.components.iter_mut().zip(records).zip(queries) {
                            if let Some(record) = record {
                                let observation = read.hold_answer(&tokens, record).await.map_err(|error| refusal_of(&error))?;
                                component.recorded_answer = observation.sealed.into();
                                component.answer_recipe = observation.recipe.into();
                            } else if query.predicate.has_membership() {
                                return Err(Reason::InvalidReadWitness(proto::Empty {}));
                            }
                        }
                    }
                }
                for (recorded, wire) in read.recorded_answers.iter().zip(&mut page.answers) {
                    if let Some(recorded) = recorded {
                        let observation = read.hold_answer(&tokens, recorded).await.map_err(|error| refusal_of(&error))?;
                        wire.recorded_answer = observation.sealed.into();
                        wire.answer_recipe = observation.recipe.into();
                    }
                }
                for ((answer, wire), witness) in read.answers.iter().zip(&page.answers).zip(&witnesses) {
                    if !redeems_count && witness.is_none() && wire.recorded_answer.is_empty()
                        && answer.read_footprint().and_then(|footprint| footprint.derived.as_ref())
                            .is_some_and(|footprint| footprint.memberships().next().is_some())
                    {
                        return Err(Reason::InvalidReadWitness(proto::Empty {}));
                    }
                }
            }
            page.speculative = speculative;
            Ok(page)
        }.await;
        if page.is_err() && request.work.enabled()
            && let Err(error) = view.grant(&self.cancellation).await
        {
            request.work.discard();
            return Err(refusal_of(&error));
        }
        let chunks: ReadStream = Box::pin(futures::stream::iter([Ok(page?)]));
        Ok(AdapterRead { chunks, delivery: view })
    }

    /// The read's pages, checked against the call's scope before the read and, for each captured page, again after
    /// its snapshot: a page whose scope a successor fenced or a suspension narrowed after its capture is refused, never
    /// delivered.
    pub(crate) async fn checked_read(self: Arc<Self>, request: DecodedRead) -> Outcome<AdapterRead> {
        let reading = self;
        let speculative = request.at == typed_wire::ReadAt::Speculative;
        if speculative { reading.check_reader_authority().await?; } else { reading.bound_scope().await?; }
        let work = request.work.clone();
        let read = match reading.read(request).await {
            Ok(read) => read,
            Err(reason) => {
                let scope = if speculative { reading.check_reader_authority().await } else { reading.bound_scope().await };
                if let Err(refusal) = scope {
                    work.discard();
                    return Err(refusal);
                }
                return Err(reason);
            }
        };
        let chunks = read.chunks.then(move |chunk| {
            let reading = Arc::clone(&reading);
            let work = work.clone();
            async move {
                let snapshot = reading.monotonic.now();
                let scope = if speculative {
                    reading.check_reader_authority().await
                } else {
                    reading.bound_scope_after_snapshot(snapshot).await
                };
                if let Err(refusal) = scope {
                    work.discard();
                    return Err(refusal);
                }
                chunk
            }
        });
        Ok(AdapterRead { chunks: Box::pin(chunks), delivery: read.delivery })
    }

    /// The row changes after the feed's position of each table its interests read, read at the head under the
    /// table's definition there, each interest's as its own scope reads them, matched through the feed's interest
    /// index and paged by batch, or the marker of the restore the position sits in.
    async fn poll_changes(
        &self, request: FeedRead<'_, ReadCall>, witness_head: Option<&rtdb_database::serving::AdapterWitnessHead>,
    ) -> Outcome<RowChangeResponse> {
        let database = self.database_id();
        let evidence_head = if request.open.seal.is_some() {
            Some(self.attachment().admitted_feed_head().await.map_err(|error| refusal_of(&error))?)
        } else {
            None
        };
        let selection = evidence_head.as_ref().filter(|head| head.shard_placement().mark_fold_state().placed_from() > 0)
            .map(|head| feed_certificate_selection(head, request.interests)).transpose()?;
        let boundary = evidence_head.as_ref().zip(selection.as_ref()).and_then(|(head, _)| {
            let state = head.shard_placement().mark_fold_state();
            next_feed_boundary(state.trail().values(), request.after, state.placed_from())
        });
        let proof_boundary = if request.open.reuse_certificates {
            evidence_head.as_ref().and_then(|head| {
                let state = head.shard_placement().mark_fold_state();
                state.trail().values().find(|leaf| leaf.version > request.after && leaf.version >= state.placed_from())
                    .map(|leaf| leaf.version)
            })
        } else {
            None
        };
        let cap = boundary.into_iter().chain(proof_boundary).min()
            .map(|at| if request.after.checked_add(1) == Some(at) { at } else { at - 1 });
        let cap = cap.into_iter().chain(request.open.through).min();
        let polled = if request.interests.tables().next().is_none() && request.interests.keyed().next().is_none() {
            use rtdb_database::feeds::AdapterChanges;
            let head = witness_head.ok_or(Reason::IncompleteHistory(proto::Empty {}))?;
            let progress = self.attachment().adapter_changes_progress(head, request.after, request.after_event.is_some(), cap).await
                .map_err(|error| refusal_of(&error))?;
            match progress {
                AdapterChanges::Restored { cap, at, cap_time } =>
                    RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) },
                AdapterChanges::Expired { floor, floor_time, last_restore } => {
                    let floor = proto::Cut { database_id: to_wire(database), position: floor, time_micros: floor_time.map(|time| time.0) };
                    return Err(crate::protocol::pages::cursor_expired(floor, last_restore));
                }
                AdapterChanges::Touches { through, times, owner_evidence, .. } => RowChangeResponse::Page(proto::RowChangePage {
                    edep_evidence: edep::encode(
                        owner_evidence.as_ref().map(|owner| owner.edep_at(Version(through)))
                            .transpose().map_err(|error| refusal_of(&error))?.flatten(),
                        edep::Opening::from_placed(head.placed_from().is_some_and(|first| through >= first)), self.cut_verifier,
                    ).map_err(|error| refusal_of(&error))?,
                    certificate: None, frame: None, frame_sealed: None, placement_boundary: false, owner_complete_through: None,
                    after: request.after,
                    through: Some(proto::Cut {
                        database_id: to_wire(database), position: through,
                        time_micros: times.get(&through).filter(|_| through > 0).map(|time| time.0),
                    }),
                    groups: Vec::new(), rows: Vec::new(), sealed: None,
                    after_event: request.after_event.cloned(), through_event: None,
                    range_completeness: Vec::new(),
                }),
            }
        } else {
            let read = TypedChangesRead {
                interests: request.interests, after: request.after, through: cap, limit_groups: request.open.limit_groups,
                after_event: request.after_event, event_pages: request.open.event_limits,
            };
            let source = AttachedChanges {
                attachment: self.attachment(), database, cancellation: &self.cancellation,
                verifier: self.cut_verifier,
            };
            project_typed_changes(&source, database, read).await?
        };
        #[cfg(test)]
        if let Some(pause) = &self.captured {
            pause.hold().await;
        }
        let RowChangeResponse::Page(mut page) = polled else { return Ok(polled) };
        if let Some((kind, head)) = request.open.seal.zip(evidence_head.as_ref()) {
            let through = page.through.clone().ok_or_else(|| Reason::IncompleteHistory(proto::Empty {}))?;
            let placed_from = head.shard_placement().mark_fold_state().placed_from();
            if let Some(selection) = selection.as_ref().filter(|_| through.position >= placed_from) {
                use rtdb_history::certificate::ReadKind;
                page.placement_boundary = boundary == Some(through.position) && request.after.checked_add(1) == Some(through.position);
                let kind = if page.placement_boundary {
                    ReadKind::FeedBoundary { after: request.after }
                } else {
                    ReadKind::Feed { after: request.after }
                };
                let certificate = self.attachment().adapter_evidence(through.position, selection, &kind, self.mark_principal()).await
                    .map_err(|error| read_cut_refusal(database, Some(through.position), &error))?;
                page.certificate = Some(rtdb_adapter_api::evidence::certificate::encode_evidence(&certificate, self.cut_verifier)
                    .map_err(|error| read_cut_refusal(database, Some(through.position), &error))?);
            } else if through.position > 0 {
                let exact = self.attachment().adapter_cut_frame(through.position).await
                    .map_err(|error| read_cut_refusal(database, Some(through.position), &error))?;
                if exact.as_ref().is_some_and(|frame| frame.frame.opening.header.requires_extension()) {
                    return Err(Reason::CertificateRequired(proto::refusal::CertificateRequired { cut: Some(through) }));
                }
                let (sealed, frame) = frame_sealed_exactly(exact, &through)?;
                page.frame = Some(frame);
                match kind {
                    proto::SealKind::Covering => {
                        page.sealed = tip_evidence(self.attachment(), &self.cancellation).await;
                        page.frame_sealed = Some(sealed);
                    }
                    proto::SealKind::Exact => page.sealed = Some(sealed),
                }
            }
        }
        Ok(RowChangeResponse::Page(page))
    }


}

pub(crate) fn feed_certificate_selection<A>(
    head: &rtdb_database::read_capture::CapturedHead, interests: &InterestIndex<A>,
) -> Outcome<rtdb_history::certificate::Selection> {
    use crate::protocol::interests::TableRead;
    use rtdb_history::certificate::Selection;
    use rtdb_value::cell::CellRange;

    let mut selection = Selection::default();
    for table in interests.tables() {
        let table_ref = table.table_ref();
        let Some(entry) = head.state().snapshot().table_entry(&table_ref) else {
            return Err(Reason::IncompleteHistory(proto::Empty {}));
        };
        selection.tables.push(entry.oid);
        let iids = head.row_iids(&table_ref);
        if !iids.class().is_home() {
            let windows = match interests.table_read(table) {
                TableRead::Whole => vec![CellRange::ALL],
                TableRead::Places(ranges) => rtdb_value::place::places_of_ranges(&ranges).map_or_else(
                    || vec![CellRange::ALL],
                    |names| names.into_iter().filter_map(|name| iids.place(&rtdb_value::id::EntityId::Binary(name)).cells()).collect(),
                ),
            };
            selection.windows.extend(windows);
        }
    }
    Ok(selection)
}

pub(crate) fn next_feed_boundary<'a>(
    mut leaves: impl Iterator<Item = &'a rtdb_history::mark_fold::TrailLeaf>, after: u64, placed_from: u64,
) -> Option<u64> {
    leaves.find(|leaf| leaf.version > after && leaf.version >= placed_from)
        .map(|leaf| leaf.version)
}

impl WriteCall {
    /// The adapter's lifecycle verbs: only a catalog write call obtains them.
    fn lifecycle(&self) -> AdapterLifecyclePort<'_> { self.database.placed().adapter_lifecycle() }

    pub(crate) async fn place_row(
        &self, table: &rtdb_typed::model::TableName, key: &[u8],
    ) -> Outcome<(rtdb_value::cell::Cell, u32)> {
        self.bound_scope().await?;
        let head = self.attachment().current_head().await.map_err(|error| refusal_of(&error))?;
        let (cell, owner) = rtdb_tx::typed::placer::place_row(head.state(), table, key).map_err(|error| refusal_of(&error))?;
        self.bound_scope().await?;
        Ok((cell, owner.0))
    }

    /// The writer the submit session binds at admission: its log and writer epoch.
    pub(crate) async fn bind_writer(&self, basis_generation: Option<SpeculativeGeneration>) -> Outcome<WriterBinding> {
        let database = self.database_id();
        let writer = if basis_generation.is_some() {
            self.check_reader_authority().await?;
            self.attachment().adapter_speculative_writer(
                self.principal.capability().map(|capability| capability.pool().as_str()),
            ).await
        } else {
            self.bound_scope().await?;
            let writer = self.attachment().adapter_writer(&self.cancellation).await;
            self.bound_scope().await?;
            writer
        }.map_err(|error| refusal_of(&error))?;
        Ok(WriterBinding { database, db_log: writer.db_log, epoch: WriterEpoch(writer.epoch) })
    }

    fn span_for_guard(&self, every: bool) -> Outcome<bool> {
        if !every || self.writer_epoch.is_some() {
            return Ok(false);
        }
        if span_guard_allowed(&self.principal, self.database.name()) {
            return Ok(true);
        }
        Err(Reason::Unauthorized(Default::default()))
    }

    fn admit_writer_guard(&self, every: bool) -> Outcome<()> {
        if every && self.writer_epoch.is_none() {
            return Err(Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    /// One submission, resolved as one adapter operation in the database's ordered transaction pipeline under the
    /// authenticated principal, refused `Fenced` once `writer`'s epoch no longer holds the writer epoch. A typed submit
    /// carries erases by unit, so only a catalog write call submits.
    async fn submit_bound(
        &self, writer: WriterBinding, order: SubmitOrder,
        decided: tokio::sync::oneshot::Sender<rtdb_typed::submit::Decided>,
        work: Option<SubmitWork>,
    ) -> Outcome<SubmitResult> {
        let basis_generation = order.basis;
        let mut transaction = order.transaction.map_err(|error| match error {
            DataSubmitError::RequiresOrderedControl => Reason::Unsupported(proto::refusal::Unsupported { feature: "ordered-control".into() }),
            DataSubmitError::EnvelopeExceeded => Reason::AppendEnvelopeExceeded(proto::Empty {}),
            DataSubmitError::UnitIdTooShort => Reason::UnitIdTooShort(proto::Empty {}),
            DataSubmitError::Malformed(_) => Reason::IncompleteHistory(proto::Empty {}),
        })?;
        let fences = std::mem::take(&mut transaction.fences);
        let submit = transaction.bind(writer.db_log);
        let mut fences = fences;
        let tenure = match self.external_tenure(&submit, order.external_tenure.as_ref())? {
            Some(EscrowAdmission::Order { principal, expires, incarnation }) => {
                if fences.expected_incarnation.is_some_and(|expected| expected != incarnation) {
                    return Err(Reason::IncarnationChanged(proto::Empty {}));
                }
                fences.expected_incarnation = Some(incarnation);
                Some((principal, expires))
            }
            Some(EscrowAdmission::Replay { principal, incarnation }) => {
                if fences.expected_incarnation.is_some_and(|expected| expected != incarnation) {
                    return Err(Reason::IncarnationChanged(proto::Empty {}));
                }
                let original_fences = rtdb_tx::transact::FencePremises { expected_incarnation: Some(incarnation), ..fences };
                return self.replay_external_redemption(writer.database, principal, incarnation, submit,
                    &original_fences, order.custody_edep, order.reader_scope_token, order.seal).await;
            }
            None => None,
        };
        if basis_generation.is_some() && submit.erases() {
            self.bound_scope().await?;
        } else if basis_generation.is_some() && submit.explicitly_raises_generation_floor() {
            self.bound_scope().await?;
        }
        let turn = order.turn?;
        let epoch = self.writer_epoch.unwrap_or(writer.epoch.0);
        let grant = submit_grant(&self.principal);
        let grant = grant.map(|mut grant| {
            if let Some((_, expires)) = tenure { grant.expiry = grant.expiry.min(expires); }
            grant
        });
        let within = submit.within;
        let reserve_on_conflict = order.reserve_on_conflict;
        let every = submit.all_guards().filter_map(|guard| guard.predicate()).any(|predicate| predicate.every_place());
        let span = self.span_for_guard(every)?;
        let progress = rtdb_database::SubmitProgress { basis_generation, decided, span };
        let principal = tenure.map_or_else(|| self.receipt_principal(), |(principal, _)| principal);
        let retry_key = submit.retry_key.clone();
        let kind = order.seal;
        let seal = match kind {
            proto::SealKind::Covering => rtdb_typed::submit::SubmitSeal::ReceiptOnly,
            proto::SealKind::Exact => rtdb_typed::submit::SubmitSeal::Exact,
        };
        let (receipt, exact) = self.attachment()
            .adapter_submit_ordered(
                epoch, principal, submit, seal, grant,
                self.principal.decision_visibility(self.database.name(), order.reader_scope_token), turn, work, Some(progress), fences, order.custody_edep, self.descendant_reader.clone(), &self.cancellation,
            ).await
            .map_err(|error| refusal_of(&error))?;
        let mut reply = self.submit_receipt(writer.database, &receipt, exact, kind).await?;
        self.add_conflict_reservation(epoch, principal, &retry_key, &receipt, within, reserve_on_conflict, &mut reply).await?;
        Ok(reply)
    }

    fn external_tenure(
        &self, submit: &rtdb_typed::submit::Submit, proof: Option<&proto::ExternalTenureAttestation>,
    ) -> Outcome<Option<EscrowAdmission>> {
        if submit.names_external_escrow().is_none() && proof.is_none() {
            return Ok(None);
        }
        let proof = proof.ok_or_else(tenure_denied)?;
        let root = rtdb_value::names::RootId::try_from(proof.operator_root.clone()).map_err(|_| tenure_denied())?;
        let capability = self.principal.capability().ok_or_else(tenure_denied)?;
        let tenure = rtdb_trust::escrow::Tenure::verify(capability, &root, &proof.signatures, self.wall.now())
            .map_err(|_| tenure_denied())?;
        Ok(Some(escrow_admission(submit, &tenure).ok_or_else(tenure_denied)?))
    }

    async fn replay_external_redemption(
        &self, database: DatabaseId, principal: [u8; 32], incarnation: rtdb_typed::fence::FenceIncarnation,
        mut submit: rtdb_typed::submit::Submit, fences: &rtdb_tx::transact::FencePremises, custody_edep: Option<u64>,
        original_scope: Option<rtdb_value::labels::ReaderScopeToken>, kind: proto::SealKind,
    ) -> Outcome<SubmitResult> {
        use rtdb_typed::submit::AdapterReceipt;

        self.bound_scope().await?;
        submit.resolve_literal_unions();
        let attachment = self.attachment();
        let head = attachment.admitted_feed_head().await.map_err(|error| refusal_of(&error))?;
        if head.state().meta.fence_incarnation() != incarnation {
            return Err(Reason::IncarnationChanged(proto::Empty {}));
        }
        let placement = head.shard_placement();
        let anchor = if placement.is_absent() {
            rtdb_value::id::Place::Home
        } else {
            rtdb_tx::typed::spread::reach(head.state().snapshot(), &submit).anchor(placement).ok_or_else(tenure_denied)?
        };
        let key = rtdb_typed::submit::receipt_key(&principal, &submit.retry_key);
        let fingerprint = rtdb_tx::adapter::submit_fingerprint(&submit, fences, custody_edep)
            .map_err(|_| Reason::InvalidRequest(proto::Empty {}))?;
        let fingerprint = ReaderScope::Unrestricted.for_decision().with_reader_scope_token(original_scope)
            .bind_submit_fingerprint(fingerprint);
        let receipt = attachment.recover_adapter_receipt_at(&key, anchor, fingerprint, &self.cancellation).await.map_err(|error| {
            if error.code == rtdb_tx::errors::UNKNOWN_TRANSACTION {
                escrow_receipt_unknown()
            } else {
                refusal_of(&error)
            }
        })?;
        require_escrow_receipt_identity(database, &key, &receipt)?;
        if receipt.erasure.is_some() {
            return Err(Reason::RetryUnverifiable(proto::refusal::RetryUnverifiable { position: receipt.basis.position() }));
        }
        if !matches_redemption_receipt(&submit, receipt.adapter.as_ref()) {
            return Err(Reason::KeyConflict(proto::Empty {}));
        }
        let exact = match kind {
            proto::SealKind::Exact => attachment.reopen_adapter_frame(receipt.clone(), &self.cancellation)
                .await.map_err(|error| refusal_of(&error))?,
            proto::SealKind::Covering => None,
        };
        let basis = receipt.basis;
        let answer = self.submit_receipt(database, &AdapterReceipt {
            basis, system_time: receipt.system_time, adapter: receipt.adapter,
            reservation_guard: None, xact_opening: receipt.xact_opening,
        }, exact, kind).await;
        let confirmed = attachment.admitted_feed_head().await.map_err(|error| refusal_of(&error))?;
        if confirmed.state().meta.fence_incarnation() != incarnation {
            return Err(Reason::IncarnationChanged(proto::Empty {}));
        }
        confirmed.check_not_undone(basis.position()).map_err(|error| refusal_of(&error))?;
        self.bound_scope().await?;
        answer
    }

    async fn add_conflict_reservation(
        &self, epoch: u64, principal: [u8; 32], retry_key: &[u8], receipt: &rtdb_typed::submit::AdapterReceipt,
        within: Option<rtdb_typed::submit::HistoryWindow>, reserve_on_conflict: Option<ConflictReservation>, reply: &mut SubmitResult,
    ) -> Outcome<()> {
        if let SubmitResult::Refused { reason: Reason::AssertFailed(failed), .. } = reply {
            let Some((conflict, incarnation)) = self.seal_failed_guard(principal, retry_key, receipt).await else {
                if reserve_on_conflict.is_some() {
                    return Err(Reason::IncompleteHistory(proto::Empty {}));
                }
                return Ok(());
            };
            if let Some(offer) = reserve_on_conflict {
                let position = receipt.basis.position();
                let attachment = self.attachment();
                let scope = self.principal.reader_scope(self.database.name());
                let evidence = attachment.read_tokens().open_reservation_conflict(
                    &conflict, principal, &scope, incarnation, position..=position,
                ).await.map_err(|error| refusal_of(&error))?;
                let deadline = match within {
                    Some(rtdb_typed::submit::HistoryWindow::Before(before) | rtdb_typed::submit::HistoryWindow::Between { before, .. }) =>
                        offer.deadline.min(before),
                    _ => offer.deadline,
                };
                let deadline = submit_grant(&self.principal).map_or(deadline, |grant| deadline.min(grant.expiry));
                let reservation = attachment.redeem_adapter_conflict(epoch, evidence, offer.requirement, deadline, &self.cancellation)
                    .await.map_err(|error| refusal_of(&error))?;
                failed.reservation = Some(proto::ReservationGrant {
                    ticket: Some(typed_wire::reservation_ticket_to_wire(&reservation.ticket)),
                    count: reservation.count,
                    lease_micros: reservation.lease_micros,
                });
            }
            failed.reservation_conflict = conflict.into();
        }
        Ok(())
    }

    async fn seal_failed_guard(
        &self, principal: [u8; 32], retry_key: &[u8], receipt: &rtdb_typed::submit::AdapterReceipt,
    ) -> Option<(Vec<u8>, u64)> {
        use rtdb_typed::{reservation::DecidingConflict, submit::{Evidence, Refusal}};
        use sha2::{Digest, Sha256};

        let Some(Evidence::Unrecorded(Refusal::AssertFailed { guard })) = &receipt.adapter else { return None; };
        let failed = receipt.reservation_guard.as_ref()?;
        let attachment = self.attachment();
        let head = attachment.adapter_witness_head().await.ok()?;
        let incarnation = head.reservation_incarnation(receipt.basis)?;
        let scope = self.principal.reader_scope(self.database.name());
        let attempt = Sha256::new_with_prefix(b"rtdb.reservation/conflicting-attempt/v1\0").chain_update(principal).chain_update(retry_key).finalize().into();
        let evidence = DecidingConflict {
            database: receipt.basis.database_id(), principal, scope: scope.read_fingerprint(), incarnation,
            position: receipt.basis.position(), attempt, guard: *guard,
        };
        let sealed = attachment.read_tokens().seal_reservation_conflict(evidence, failed, &scope, |erasure| head.check_answer_erasure(erasure)).await.ok()?;
        Some((sealed, incarnation))
    }

    fn receipt_principal(&self) -> [u8; 32] {
        submit_principal(&self.principal)
    }

    async fn submit_receipt(
        &self, database: DatabaseId, receipt: &rtdb_typed::submit::AdapterReceipt,
        exact: Option<rtdb_log::sealed_frame::SealedFrame>, kind: proto::SealKind,
    ) -> Outcome<SubmitResult> {
        match receipt_submit(database, receipt)? {
            SubmitResult::Applied(applied) => {
                let cut = applied.cut.clone().ok_or(Reason::Unavailable(proto::Empty {}))?;
                let (sealed, frame, xact_opening) = match kind {
                    proto::SealKind::Covering => (tip_evidence(self.attachment(), &self.cancellation).await, None, None),
                    proto::SealKind::Exact => {
                        let (sealed, frame) = frame_sealed_exactly(exact, &cut)?;
                        let opening = receipt.xact_opening.as_ref().map(|opening| proto::XactOpening {
                            version: opening.version, coordinator: opening.coordinator, participants: opening.participants.clone(),
                        });
                        (Some(sealed), Some(frame), opening)
                    }
                };
                Ok(SubmitResult::Applied(proto::Applied { sealed, frame, xact_opening, ..applied }))
            }
            answered => Ok(answered),
        }
    }

    /// The erasure id names the batch that recorded the erase, and the lifecycle port reads whether its erase job
    /// covered it.
    async fn erase_status_bound(&self, request: DecodedEraseStatus) -> Outcome<EraseStatus> {
        let position = request.position.ok_or(Reason::InvalidRequest(proto::Empty {}))?;
        let state = self.lifecycle()
            .erase_status(position.0, &self.cancellation).await
            .map_err(|error| match error.category() {
                rtdb_value::error::AnomalyCategory::NotFound => Reason::NoDecision(proto::Empty {}),
                _ => refusal_of(&error),
            })?;
        let cut = |erased: rtdb_value::coord::TimedCut| proto::Cut {
            database_id: to_wire(request.database),
            position: erased.basis.position(),
            time_micros: Some(erased.system_time.0),
        };
        Ok(match state {
            rtdb_typed::purge::ErasureState::Pending { erased, target, erase_by, family_masked } => {
                EraseStatus::Pending { erased: cut(erased), target_micros: target.0, erase_by_micros: erase_by.0, family_masked }
            }
            rtdb_typed::purge::ErasureState::Purged { erased, observed, target, erase_by, evidence } => {
                let mut receipt = typed_wire::purge::to_wire(&rtdb_typed::purge::PurgeOutcome {
                    erasure: request.erasure, erased, observed, target, erase_by, evidence,
                });
                self.seal_receipt(&mut receipt)?;
                if receipt.retired.is_some() {
                    EraseStatus::Retired(receipt)
                } else {
                    EraseStatus::Purged(receipt)
                }
            }
        })
    }

    /// Raises the database's history floor to the batch at `request.floor` and answers the raise sealed: where it went,
    /// the restorable floor in force after it, and what clamped it.
    async fn raise_floor_bound(&self, requested: Version) -> Outcome<proto::RaisedFloor> {
        use rtdb_tx::floor::FloorHolder;
        let raise = self.lifecycle()
            .raise_floor(requested.0, &self.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        let holder = |holder: FloorHolder| match holder {
            FloorHolder::Hold => proto::FloorHolder::Hold,
            FloorHolder::ScopedHold => proto::FloorHolder::ScopedHold,
            FloorHolder::PinnedCut => proto::FloorHolder::PinnedCut,
            FloorHolder::ForkBirth => proto::FloorHolder::ForkBirth,
            FloorHolder::OwnerRoot => proto::FloorHolder::OwnerRoot,
            FloorHolder::OpenXact => proto::FloorHolder::OpenXact,
            FloorHolder::TieGroup => proto::FloorHolder::TieGroup,
        };
        let database = to_wire(self.database_id());
        let mut raised = proto::RaisedFloor {
            requested: raise.requested,
            raised_to: raise.raised_to,
            floor: Some(proto::Cut {
                database_id: database.clone(),
                position: raise.floor.position,
                time_micros: raise.floor.time_micros,
            }),
            clamp: raise.clamp.map(|clamp| proto::FloorClamp { holder: holder(clamp.holder) as i32, at: clamp.at, shard: clamp.shard }),
            seal: bytes::Bytes::new(),
        };
        if let Some(capability) = self.principal.capability() {
            let signer = capability.pool_signer().ok_or(Reason::Unavailable(proto::Empty {}))?;
            rtdb_adapter_api::evidence::floors::seal_raise(
                &mut raised, &database, capability.cell().as_str(), capability.pool().as_str(), &signer,
            ).map_err(|error| refusal_of(&error))?;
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
    async fn handoff_bound(&self, predecessor: Option<WriterEpoch>, successor: Option<&HandToSuccessor>) -> Outcome<(WriterEpoch, proto::Handoff)> {
        let handed = self.attachment()
            .adapter_handoff(predecessor.map(|epoch| epoch.0), &self.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        let next = handed.version.checked_add(1).ok_or(Reason::EpochExhausted(proto::Empty {}))?;
        if let Some(successor) = successor {
            successor.handed_off(self.database_id().0, handed.version, handed.last_writer).await;
        }
        Ok((WriterEpoch(handed.epoch), proto::Handoff {
            cut: Some(proto::Cut {
                database_id: to_wire(self.database_id()),
                position: handed.cut.basis.position(),
                time_micros: (handed.cut.basis.position() > 0).then_some(handed.cut.system_time.0),
            }),
            epoch: next,
            last_writer: Some(bytes::Bytes::copy_from_slice(&handed.last_writer)),
        }))
    }
}

pub(crate) fn submit_principal(principal: &Principal) -> [u8; 32] {
    match principal.user_id() {
        Some(user) => rtdb_typed::submit::principal_digest(user),
        None => principal.receipt_namespace().into_bytes(),
    }
}

fn tenure_denied() -> Reason {
    Reason::EscrowDenied(proto::refusal::EscrowDenied {
        kind: proto::refusal::escrow_denied::Kind::Unauthorized as i32,
    })
}

fn escrow_receipt_unknown() -> Reason {
    Reason::EscrowDenied(proto::refusal::EscrowDenied {
        kind: proto::refusal::escrow_denied::Kind::ReceiptUnknown as i32,
    })
}

fn require_escrow_receipt_identity(database: DatabaseId, key: &[u8], receipt: &rtdb_database::transaction::OrderedReceipt) -> Outcome<()> {
    if receipt.key.as_slice() != key || receipt.basis.database != database || receipt.basis.version() == Version(0) {
        return Err(escrow_receipt_unknown());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EscrowAdmission {
    Order { principal: [u8; 32], expires: rtdb_value::timestamp::Timestamp, incarnation: rtdb_typed::fence::FenceIncarnation },
    Replay { principal: [u8; 32], incarnation: rtdb_typed::fence::FenceIncarnation },
}

fn escrow_admission(submit: &rtdb_typed::submit::Submit, tenure: &rtdb_trust::escrow::Tenure) -> Option<EscrowAdmission> {
    use rtdb_trust::escrow::Access;
    use rtdb_typed::{escrow::{Action, LEASE_MICROS}, submit::HistoryWindow};

    let order = submit.external_escrow()?;
    let movement = order.movement();
    let request = &movement.request;
    let issuer = tenure.issuer();
    let incarnation = rtdb_typed::fence::FenceIncarnation::from_bytes(tenure.incarnation);
    if rtdb_value::coord::LogId::of(incarnation.database).bytes() != tenure.database
        || submit.database_id != tenure.database || movement.bound.bound_key().id() != tenure.bound
        || request.account.issuer != issuer || request.account.account != tenure.account || request.generation != tenure.generation
    {
        return None;
    }
    let before = match submit.within? {
        HistoryWindow::Before(before) | HistoryWindow::Between { before, .. } => before.0,
        HistoryWindow::NotBefore(_) => return None,
    };
    let order = |principal| EscrowAdmission::Order { principal, expires: tenure.expires, incarnation };
    match (tenure.access, request.action) {
        (Access::Issue, Action::Issue { holder, .. })
            if holder == tenure.holder() && before <= tenure.expires.0.saturating_sub(LEASE_MICROS) => Some(order(issuer)),
        (Access::Issue, Action::SettleCapacity { .. }) | (Access::Recover, Action::Reclaim | Action::Release { .. })
            if before <= tenure.expires.0 => Some(order(issuer)),
        (Access::Hold, Action::Redeem { .. } | Action::Release { .. })
            if before <= tenure.expires.0 => Some(order(tenure.holder())),
        (Access::Recover, Action::Redeem { .. }) if before <= tenure.expires.0 =>
            Some(EscrowAdmission::Replay { principal: tenure.holder(), incarnation }),
        _ => None,
    }
}

fn matches_redemption_receipt(
    submit: &rtdb_typed::submit::Submit, evidence: Option<&rtdb_typed::submit::Evidence>,
) -> bool {
    use rtdb_typed::{escrow::{Action, Receipt}, submit::{Branch, Evidence}};
    let Some(order) = submit.external_escrow() else { return false };
    let Action::Redeem { reservation, units } = order.movement().request.action else { return false };
    match evidence {
        Some(Evidence::Applied { branch: Branch::Primary, escrow: Some(Receipt::Redeemed {
            reservation: actual, units: charged,
        }), .. }) => *actual == reservation && *charged == units,
        Some(Evidence::Applied { branch: Branch::Alternative, escrow: None, fit_denials, .. }) =>
            submit.fit_condition().is_some_and(|fit| fit_denials.as_slice() == std::slice::from_ref(&fit.bound)),
        Some(Evidence::Refused(_)) => true,
        _ => false,
    }
}

/// The data ports of a writer call: each checks the call's scope before it drives the catalog attachment.
impl WriteCall {
    /// The status of an erase a typed submit recorded.
    pub(crate) async fn erase_status(&self, request: DecodedEraseStatus) -> Outcome<EraseStatus> {
        self.bound_scope().await?;
        self.erase_status_bound(request).await
    }

    /// A raise of the database's history floor (spec/history.allium `RaiseFloor`).
    pub(crate) async fn raise_floor(&self, requested: Version) -> Outcome<proto::RaisedFloor> {
        self.bound_scope().await?;
        self.raise_floor_bound(requested).await
    }

    /// One submission of the call's submit session, bound to `writer`.
    pub(crate) async fn submit(
        &self, writer: WriterBinding, order: SubmitOrder, decided: tokio::sync::oneshot::Sender<rtdb_typed::submit::Decided>,
    ) -> SubmitAnswer {
        let admitted = if order.basis.is_some() { self.check_reader_authority().await } else { self.bound_scope().await };
        if let Err(reason) = admitted { return SubmitAnswer { outcome: Err(reason), work: None }; }
        let basis = if order.report_work {
            self.attachment().admitted_feed_head().await.ok().map(|head| InflightBasis::of(&head))
        } else {
            None
        };
        let work = basis.as_ref().map(|_| SubmitWork::default());
        let outcome = self.submit_bound(writer, order, decided, work.clone()).await;
        let refusal = match &outcome {
            Err(reason) | Ok(SubmitResult::Refused { reason, .. }) => Some(reason),
            _ => None,
        };
        let work = match basis.zip(work).zip(refusal) {
            Some(((basis, work), reason)) if !matches!(reason, Reason::ProtectedRowUnreadable(_) | Reason::Unauthorized(_)) => {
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
            _ => None,
        };
        SubmitAnswer { outcome, work }
    }

    /// The writer handoff, and the deployment's placement of the successor's claim, if it places one.
    pub(crate) async fn handoff(&self, predecessor: Option<WriterEpoch>, successor: Option<&HandToSuccessor>) -> Outcome<(WriterEpoch, proto::Handoff)> {
        self.bound_scope().await?;
        self.handoff_bound(predecessor, successor).await
    }

    /// The history pin runs from the feed cursor's batch until `until`, named by the authenticated
    /// principal and the client's pin id, so that a retry names the same pin.
    pub(crate) async fn pin_feed(&self, request: FeedPinRequest) -> Outcome<proto::Cut> {
        self.bound_scope().await?;
        let name = principal_pin_name(&self.principal, request.client_id);
        let recorded = self.lifecycle()
            .pin_feed(name, request.after.0, request.until, &self.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        Ok(proto::Cut {
            database_id: to_wire(request.database),
            position: recorded.basis.position(),
            time_micros: Some(recorded.system_time.0),
        })
    }

    /// Releases the caller's feed pin. An absent pin succeeds.
    pub(crate) async fn release_feed_pin(&self, pin_id: u64) -> Outcome<()> {
        self.bound_scope().await?;
        let name = principal_pin_name(&self.principal, pin_id);
        self.lifecycle().release_pin(name, &self.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

fn refusal_of(error: &Anomaly) -> Reason {
    anomaly_refusal(error).unwrap_or(Reason::Unavailable(proto::Empty {}))
}

/// The grant a granted submit carries to its writer decision: a capability's expiry, with erase rights iff it grants
/// [`Right::Write`], the right that admits the adapter's erasure verbs. A suspended database admits a granted
/// erase-only submit only under a grant that erases. Configured access carries no grant.
fn submit_grant(principal: &Principal) -> Option<rtdb_typed::submit::SubmitGrant> {
    principal.capability().map(|cap| rtdb_typed::submit::SubmitGrant {
        expiry: rtdb_value::timestamp::Timestamp(cap.expires_at().as_micros()),
        erases: cap.rights().contains(Right::Write),
    })
}


pub(crate) fn principal_pin_name(principal: &Principal, pin_id: u64) -> String {
    match principal.user_id() {
        Some(user) => feed_pin_name(user.as_bytes(), pin_id),
        None => feed_pin_name(principal.receipt_namespace().as_bytes(), pin_id),
    }
}

/// The writer's seal of its committed tip, taken after the reply's cut was decided, so its batch end is at or above
/// that cut. None where the attachment does not write the database or could not seal its tip: a covering seal is the
/// writer's to give, and its absence refuses nothing.
async fn tip_evidence(attachment: &HostedDatabase, cancellation: &CancellationToken) -> Option<proto::SealEvidence> {
    let tip = attachment.adapter_tip_seal(cancellation).await.ok()??;
    Some(crate::protocol::seal_evidence::seal_evidence(&tip.genesis, tip.seal.as_ref(), proto::SealKind::Covering))
}

fn unsealable_cut(cut: proto::Cut) -> Reason {
    Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut) })
}

fn coverage_revision(
    position: u64, incarnation: u64,
    publications: &[(rtdb_format::log_record::shard::ShardId, rtdb_value::coord::Version)],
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
        digest.update(shard.0.to_be_bytes());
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
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_value::coord::Version;

    let stage = proto::described::PreparedIndex::default();
    let revision = |published| coverage_revision(5, 1, &[(ShardId::HOME, Version(published))], Some(&stage));
    assert_ne!(revision(7), revision(8));
    assert_eq!(revision(8), revision(8));
}

fn read_cut_refusal(database: DatabaseId, at: Option<u64>, error: &Anomaly) -> Reason {
    let cut = |position| proto::Cut { database_id: to_wire(database), position, time_micros: None };
    if rtdb_database::errors::needs_cut_certificate(error) {
        let position = error.context.get("cut").and_then(|value| value.as_u64()).or(at);
        return Reason::CertificateRequired(proto::refusal::CertificateRequired { cut: position.map(cut) });
    }
    let refused = || error.context.get("position").and_then(|value| value.as_u64());
    match (&error.kind, at) {
        (Kind::NotFound(NotFoundKind::CutRetired), _) => refused().or(at)
            .map_or_else(|| refusal_of(error), |position| Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut(position)) })),
        (Kind::NotFound(NotFoundKind::CutUnsealable), _) => at.or_else(refused)
            .map_or_else(|| refusal_of(error), |position| unsealable_cut(cut(position))),
        _ => refusal_of(error),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_auth::{AuthConfig, Authenticator};
    use rtdb_budget::memory::MemoryBudget;

    use super::*;

    #[test]
    fn escrow_recovery_refuses_a_substituted_receipt_identity() {
        use rtdb_database::transaction::OrderedReceipt;
        use rtdb_tx::transaction_api::settlement::Outcome;
        use rtdb_value::coord::Cut;

        let database = DatabaseId([1; 16]);
        let key = [2; 32];
        let mut receipt = OrderedReceipt {
            key: key.to_vec(), basis: Cut::new(database.0, 3), system_time: Timestamp(4),
            outcome: Outcome::Then, replayed: true, erasure: None, adapter: None,
            xact_opening: None, cancelled_deadlines: Vec::new(), not_after: None,
        };
        assert!(require_escrow_receipt_identity(database, &key, &receipt).is_ok());
        assert_eq!(require_escrow_receipt_identity(database, &[3; 32], &receipt), Err(escrow_receipt_unknown()));
        assert_eq!(require_escrow_receipt_identity(DatabaseId([4; 16]), &key, &receipt), Err(escrow_receipt_unknown()));
        receipt.basis = Cut::new(database.0, 0);
        assert_eq!(require_escrow_receipt_identity(database, &key, &receipt), Err(escrow_receipt_unknown()));
    }

    #[test]
    fn feed_caps_at_the_next_placement_trail_leaf() {
        use rtdb_history::{mark_fold::{TrailKind, TrailLeaf}, merkle::TreeRoot};

        let empty = TreeRoot::empty();
        let leaf = TrailLeaf {
            version: 6, kind: TrailKind::Stream, placement: empty, tables: empty, owners: empty,
        };
        let leaves = [leaf, TrailLeaf { version: 8, kind: TrailKind::Place, ..leaf }];
        assert_eq!(next_feed_boundary(leaves.iter(), 5, 1), Some(6));
        assert_eq!(next_feed_boundary(leaves.iter(), 6, 1), Some(8));
        assert_eq!(next_feed_boundary(leaves.iter(), 8, 1), None);
    }

    #[test]
    fn external_tenure_scope_is_exact_and_successor_recovery_uses_the_stable_issuer() {
        use rtdb_trust::escrow::{Access, Tenure};
        use rtdb_typed::{escrow::{AccountId, Action, LEASE_MICROS, Movement, Request}, model::TableName,
            submit::{BoundGroup, HistoryWindow, Mutation, Submit}};
        use rtdb_value::timestamp::Timestamp;

        let bound = BoundGroup { table: TableName::new("app", "roles").unwrap(), index: "slots".into(), scope: Vec::new() };
        let incarnation = rtdb_typed::fence::FenceIncarnation { database: DatabaseId([1; 16]), marker: Version(2) };
        let mut tenure = Tenure {
            cell: rtdb_value::names::CellName::try_from("cell".to_owned()).unwrap(),
            root: rtdb_value::names::RootId::try_from("provider".to_owned()).unwrap(),
            root_version: 1, database: rtdb_value::coord::LogId::of(incarnation.database).bytes(),
            incarnation: incarnation.bytes(), bound: bound.bound_key().id(), account: [2; 32], generation: 7,
            actor: [3; 32], holder: [4; 32], access: Access::Issue, expires: Timestamp(10 * LEASE_MICROS),
        };
        let issuer = tenure.issuer();
        let holder = tenure.holder();
        let mut submit = Submit {
            database_id: tenure.database, retry_key: vec![1; 16], guards: Vec::new(), alternative: None,
            ops: vec![Mutation::ExternalEscrow(Movement {
                bound, request: Request { account: AccountId { issuer, account: tenure.account }, generation: 7,
                    action: Action::Issue { holder, units: 1 } },
            })],
            within: Some(HistoryWindow::Before(Timestamp(9 * LEASE_MICROS))),
        };
        assert_eq!(escrow_admission(&submit, &tenure), Some(EscrowAdmission::Order { principal: issuer, expires: tenure.expires, incarnation }));
        submit.within = Some(HistoryWindow::Before(tenure.expires));
        assert_eq!(escrow_admission(&submit, &tenure), None);
        let Mutation::ExternalEscrow(movement) = &mut submit.ops[0] else { panic!("escrow") };
        movement.request.action = Action::Reclaim;
        tenure.actor = [5; 32];
        tenure.root_version = 2;
        tenure.access = Access::Recover;
        assert_eq!(escrow_admission(&submit, &tenure), Some(EscrowAdmission::Order { principal: issuer, expires: tenure.expires, incarnation }));
        let Mutation::ExternalEscrow(movement) = &mut submit.ops[0] else { panic!("escrow") };
        movement.request.action = Action::Redeem { reservation: [6; 32], units: 1 };
        assert_eq!(escrow_admission(&submit, &tenure), Some(EscrowAdmission::Replay { principal: holder, incarnation }));
        assert!(!matches_redemption_receipt(&submit, None));
        let receipt = |units| rtdb_typed::submit::Evidence::Applied {
            head: rtdb_typed::submit::Head {
                cut: rtdb_value::coord::LogCut { log: rtdb_value::coord::LogId::from_bytes(tenure.database), through: Version(2) },
                time: Some(Timestamp(1)),
            },
            branch: rtdb_typed::submit::Branch::Primary, batch_digest: [9; 32], adds: Vec::new(), condition_adds: Vec::new(),
            row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: Vec::new(), fit_denials: Vec::new(), fences: Vec::new(),
            escrow: Some(rtdb_typed::escrow::Receipt::Redeemed { reservation: [6; 32], units }),
        };
        assert!(matches_redemption_receipt(&submit, Some(&receipt(1))));
        assert!(!matches_redemption_receipt(&submit, Some(&receipt(2))));
        tenure.incarnation = [3; 24];
        assert_eq!(escrow_admission(&submit, &tenure), None);
        tenure.incarnation = incarnation.bytes();
        tenure.generation += 1;
        assert_eq!(escrow_admission(&submit, &tenure), None);
    }

    #[test]
    fn a_submit_decodes_the_reservation_ticket_and_canonical_standing() {
        use rtdb_typed::reservation::Ticket;

        assert_eq!(reservation_turn(None, &[]).unwrap(), Default::default());
        let ticket = Ticket::new([2; 16], 7, Timestamp(0));
        let wire = typed_wire::reservation_ticket_to_wire(&ticket);
        let first = bytes::Bytes::from_static(&[0; 32]);
        let second = bytes::Bytes::from_static(&[255; 32]);
        let turn = reservation_turn(Some(&wire), &[proto::TokenSet { tokens: vec![second.clone(), first, second] }]).unwrap();
        assert_eq!(turn.standing.sets()[0].tokens(), &[[0; 32], [255; 32]]);
        assert_eq!(turn.attempt, Some(ticket));
        for tokens in [vec![], vec![bytes::Bytes::from_static(&[0; 31])]] {
            let refused = reservation_turn(None, &[proto::TokenSet { tokens }]);
            assert!(matches!(refused, Err(Reason::InvalidReservationDescriptor(_))));
        }
        for malformed in [
            proto::ReservationTicket { sequence: 0, ..wire.clone() },
            proto::ReservationTicket { lapse_micros: None, ..wire.clone() },
            proto::ReservationTicket { database_id: bytes::Bytes::new(), ..wire },
        ] {
            assert!(matches!(reservation_turn(Some(&malformed), &[]), Err(Reason::InvalidRequest(_))));
        }
    }

    #[test]
    fn a_retired_min_cut_is_named_in_the_read_refusal() {
        let database = DatabaseId([2; 16]);
        let refused = Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The requested cut is retired")
            .with_context("position", 7u64.into());
        assert_eq!(read_cut_refusal(database, None, &refused), Reason::CutRetired(proto::refusal::CutRetired {
            cut: Some(proto::Cut { database_id: to_wire(database), position: 7, time_micros: None }),
        }));
    }

    async fn call(writer_epoch: Option<u64>) -> Call<()> {
        let auth = Authenticator::open(
            AuthConfig::default(), MemoryBudget::new(1 << 20), rtdb_effects::system::wall(), None,
        ).await.unwrap();
        Call::unbound(
            rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), auth.authenticate_trusted("client").unwrap(),
            CancellationToken::new(), writer_epoch, None,
        )
    }

    #[tokio::test]
    async fn every_place_reads_admit_unrestricted_read_and_the_writer_epoch() {
        use rtdb_auth::{AccessPolicy, AccountIdentity, RightSet, UserName};

        let read = RightSet::only(Right::Read);
        let principal = |rights| Principal::configured(
            AccountIdentity::Local(UserName::new("reader").unwrap()),
            AccessPolicy::new(RightSet::NONE, [("orders".to_owned(), rights)].into()), &MemoryBudget::new(1 << 20),
        ).unwrap();
        let scoped = principal(read);
        let unrestricted = principal(read.with(Right::ReadProtected));
        assert!(every_place_read_allowed(Some(1), &scoped, "orders"));
        assert!(!every_place_read_allowed(None, &scoped, "orders"));
        assert!(every_place_read_allowed(None, &unrestricted, "orders"));
        assert!(!every_place_read_allowed(None, &unrestricted, "other"));
        assert!(!every_place_read_allowed(None, &principal(RightSet::only(Right::ReadProtected)), "orders"));
        let every = proto::Selection { table: Some(proto::Table { schema: "app".into(), name: "rows".into() }), ..Default::default() };
        let follows_every_place = |selection: &proto::Selection| typed_wire::selection(selection).unwrap().every_place();
        assert!(follows_every_place(&every));
        assert!(!follows_every_place(&proto::Selection { places: vec![bytes::Bytes::from_static(b"home")], ..every.clone() }));
        assert!(!follows_every_place(&proto::Selection { families: vec![bytes::Bytes::from_static(b"tenant")], ..every }));
    }

    #[test]
    fn epoch_free_every_place_guards_require_write_span_and_unrestricted_read() {
        use rtdb_auth::{AccessPolicy, AccountIdentity, RightSet, UserName};

        let rights = RightSet::DATABASE_ALL.with(Right::Span);
        for (effective, admitted) in [
            (rights, true),
            (RightSet::DATABASE_ALL, false),
            (RightSet::only(Right::Span).with(Right::Read).with(Right::ReadProtected), false),
            (RightSet::only(Right::Span).with(Right::Write).with(Right::Read), false),
            (RightSet::only(Right::Span).with(Right::Write).with(Right::ReadProtected), false),
        ] {
            let principal = Principal::configured(
                AccountIdentity::Local(UserName::new("background").unwrap()),
                AccessPolicy::new(RightSet::NONE, [("orders".to_owned(), effective)].into()), &MemoryBudget::new(1 << 20),
            ).unwrap();
            assert_eq!(span_guard_allowed(&principal, "orders"), admitted);
            assert!(!span_guard_allowed(&principal, "other"));
        }
    }

    /// The scope races of a data call over a real placed database: a page captured before a successor fences its
    /// writer epoch, or before a suspension narrows its writer, is checked again after its snapshot and refused.
    mod races {
        use std::time::Duration;

        use prost::Message as _;
        use crate::protocol::proto::refusal::WriterEpochStale;
        use rtdb_cell::{registers::Registers, seat::Seat};
        use rtdb_shard::WriterShards as _;
        use rtdb_typed::submit::AdapterReceipt;
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;

        use super::*;
        use crate::test_support::{hosted_cell::HostedCell, suspension};

        const TENANT: DatabaseId = DatabaseId([17; 16]);
        const DATABASE: Uuid = Uuid::from_bytes(TENANT.0);

        /// The cell's writer of `DATABASE` at node 1, reading its suspension records from `registers`, and its epoch.
        async fn writer(cell: &HostedCell, registers: &Registers) -> (Arc<HostedDatabase>, u64, Seat) {
            cell.create(DATABASE).await;
            let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
                ports.row_deadline_store = Some(registers.shared().objects().clone());
                ports.census_fence_reader = Some(Arc::new(registers.control_records()));
            }));
            let seat = Seat::new(logs.writer(DATABASE, 1).await.unwrap());
            let writer = Arc::new(HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)));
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
            Reading::Replica { attachment, read: bounded(request), name: request.database.clone(), covering_seal: None }
        }

        /// `writer`'s own attachment, answering at or above the empty prefix: the scope races drive a bound call's
        /// checks over it.
        fn writer_reading(writer: &Arc<HostedDatabase>) -> Reading {
            replica(Arc::clone(writer), &ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(0)), ..read() })
        }

        /// A read call bound to `writer`'s database at the writer epoch `epoch`.
        async fn reading(writer: &Arc<HostedDatabase>, epoch: u64) -> Arc<ReadCall> {
            Arc::new(call(Some(epoch)).await.bind(writer_reading(writer), Right::Read).unwrap())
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
                retry_key: vec![3; 16].into(),
                mutations: vec![proto::Mutation {
                    op: Some(proto::mutation::Op::Define(proto::TableDef { table: Some(table()), ..Default::default() })),
                }],
                ..Default::default()
            };
            let submit = lower_data_submit(&binding, &request, request.encoded_len()).unwrap();
            writer.adapter_submit(bound.epoch, [0; 32], submit, rtdb_typed::submit::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted(), &cancellation)
                .await.unwrap();
        }

        fn read() -> ReadRequest {
            ReadRequest { database_id: Some(to_wire(TENANT)), ..Default::default() }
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

        fn typed_changes() -> crate::data::decode::DecodedChangesOpen {
            crate::data::decode::DecodedChangesOpen::try_from(&proto::ChangesOpen {
                database_id: to_wire(TENANT), ..Default::default()
            }).unwrap()
        }

        #[tokio::test]
        async fn fused_observations_open_at_the_reply_cut_with_their_own_table_selections() {
            use proto::query::{Fuse, Shape, Text, fuse::Component, fuse::component::Rank};
            use rtdb_typed::{model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName}, submit as typed};

            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
            let (writer, epoch, _seat) = writer(&cell, &registers).await;
            let definition = |name| typed::Mutation::Define(TableDef {
                table: TableName::new("app", name).unwrap(),
                columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
                indexes: vec![IndexDef { name: "words".into(), kind: IndexKind::Text {
                    column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new(),
                } }],
                valid_time: false, expires: false, place_by: None,
            });
            let submit = typed::Submit {
                database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: vec![1; 16],
                guards: Vec::new(), alternative: None, within: None, ops: vec![definition("docs"), definition("notes")],
            };
            writer.adapter_submit(
                epoch, [7; 32], submit, typed::SubmitSeal::ReceiptOnly, None,
                ReaderScope::Unrestricted.for_decision(), &CancellationToken::new(),
            ).await.unwrap();

            let component = |name: &str| Component {
                table: Some(proto::Table { schema: "app".into(), name: name.into() }),
                places: vec![bytes::Bytes::from_static(b"public")],
                weight: 1.0,
                rank: Some(Rank::Text(Text { index: "words".into(), query: "fox".into(), limit: 1, ..Default::default() })),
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
            let position = page.cut.as_ref().unwrap().position;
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
        async fn a_count_answer_from_two_owners_guards_a_submit_until_an_owner_part_lapses() {
            use rtdb_database::DatabaseHandle;
            use rtdb_format::log_record::shard::{PlaceRange, ShardId};
            use rtdb_index::read_token::{AnswerHandle, AnswerReadToken};
            use rtdb_shard::WriterShards;
            use rtdb_typed::{model::{PlaceBy, TableDef, TableName}, submit as typed};
            use rtdb_unit_store::{crypt::tokens::open_read_token, held_answers::{HeldAnswers, HeldManifest}};

            let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
            cell.create(DATABASE).await;
            let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
                ports.plane = Some(Arc::new(rtdb_shard::ShardPlane::default()));
            }));
            let raw = Arc::new(logs.writer(DATABASE, 1).await.unwrap());
            raw.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
            raw.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
                start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
            }]).await.unwrap();
            let epoch = raw.adapter_writer().await.unwrap().epoch;
            let table = TableName::new("app", "rows").unwrap();
            let send = |retry, ops, guard: Option<typed::Guard>| {
                let raw = Arc::clone(&raw);
                async move {
                    let request = typed::Submit {
                        database_id: rtdb_value::coord::LogId::of(TENANT).bytes(),
                        retry_key: vec![retry; 16], guards: guard.into_iter().collect(), ops,
                        alternative: None, within: None,
                    };
                    raw.adapter_submit(
                        epoch, [7; 32], request, typed::SubmitSeal::ReceiptOnly, None, ReaderScope::Unrestricted.for_decision(),
                    ).await.unwrap()
                }
            };
            send(1, vec![typed::Mutation::Define(TableDef {
                table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false,
                expires: false, place_by: Some(PlaceBy::place()),
            })], None).await;
            let head = raw.confirmed_head().await.unwrap();
            let placement = head.meta.shard_placement();
            let by_owner: std::collections::BTreeMap<_, _> = (0..256).map(|id| format!("place-{id}").into_bytes())
                .map(|name| {
                    let key = rtdb_value::place::row_key(&name, b"row");
                    let cell = rtdb_tx::typed::placer::declared_cell(&head, &table.table_ref(), &key);
                    (placement.owner(cell).shard, name)
                }).collect();
            let home = by_owner[&ShardId::HOME].clone();
            let remote = by_owner[&ShardId(1)].clone();
            let put = |place| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    id: b"row".to_vec(), place, units: Default::default(), valid_from: None, valid_to: None,
                    expires: None, columns: Default::default(),
                },
            };
            send(2, vec![put(home.clone())], None).await;
            raw.flush().await.unwrap();
            let writer = Arc::new(HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&raw))), Arc::clone(&cell.memory)));
            let mut request = typed_read();
            request.queries[0].predicate.as_mut().unwrap().places = vec![home.clone().into(), remote.clone().into()];
            let mut replies = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let page = replies.next().await.unwrap().unwrap();
            let sealed = page.answers[0].recorded_answer.to_vec();
            let address = open_read_token::<AnswerReadToken>(DATABASE, raw.token_keys().as_ref(), &sealed).await.unwrap();
            let handle = AnswerHandle::from_bytes(&address).unwrap();
            let at_home = HeldAnswers::new(Arc::clone(cell.store()), DATABASE);
            let manifest = HeldManifest::decode(handle, &at_home.get(handle).await.unwrap()).unwrap();
            assert_eq!(manifest.parts().map(|(shard, _)| ShardId(shard)).collect::<Vec<_>>(), vec![ShardId::HOME, ShardId(1)]);
            let reads = raw.shard_reads().await.unwrap().unwrap();
            let owner_database = reads.placement.own_streams().find(|(shard, _)| *shard == ShardId(1)).unwrap().1.database();
            let at_owner = HeldAnswers::new(Arc::clone(cell.store()), owner_database);
            assert_eq!(manifest.part(1).unwrap().database, owner_database, "the manifest names the database its part was written to");
            assert!(!at_owner.get(manifest.part(1).unwrap().handle).await.unwrap().is_empty());
            let guard = || Some(typed::Guard::Answer {
                sealed: sealed.clone(), recipe: page.answers[0].answer_recipe.to_vec(),
            });
            let delete = typed::Mutation::Delete { table: table.clone(), place: home.clone(), id: b"row".to_vec() };
            send(3, vec![delete, put(remote)], None).await;
            let (stable, _) = send(4, Vec::new(), guard()).await;
            assert!(matches!(stable.adapter, Some(typed::Evidence::Validated { .. })));
            send(5, vec![put(home)], None).await;
            let (stale, _) = send(6, Vec::new(), guard()).await;
            assert_eq!(stale.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0 })));
            at_owner.purge().await.unwrap();
            assert!(at_home.get(handle).await.is_ok());
            let (lapsed, _) = send(7, Vec::new(), guard()).await;
            assert_eq!(lapsed.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::InvalidReadWitness)));
        }

        /// ix-placeset: a Count of named places across two owners is certified: it returns a derived witness whose cardinality and
        /// contributor digest every owner's part authenticates, beside its held handle. GUESSED fixture: the two-owner setup of the
        /// guard test above, one row at each owner's place, read as one Count over both places.
        #[tokio::test]
        async fn a_count_of_places_across_two_owners_is_certified_with_its_contributor_digest() {
            use rtdb_database::DatabaseHandle;
            use rtdb_format::log_record::shard::{PlaceRange, ShardId};
            use rtdb_typed::{model::{PlaceBy, TableDef, TableName}, submit as typed};

            let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
            cell.create(DATABASE).await;
            let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
                ports.plane = Some(Arc::new(rtdb_shard::ShardPlane::default()));
            }));
            let raw = Arc::new(logs.writer(DATABASE, 1).await.unwrap());
            raw.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
            raw.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
                start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
            }]).await.unwrap();
            let epoch = raw.adapter_writer().await.unwrap().epoch;
            let table = TableName::new("app", "rows").unwrap();
            let request = |retry, ops| typed::Submit {
                database_id: rtdb_value::coord::LogId::of(TENANT).bytes(),
                retry_key: vec![retry; 16], guards: Vec::new(), ops, alternative: None, within: None,
            };
            let send = |retry, ops| {
                let raw = Arc::clone(&raw);
                let request = request(retry, ops);
                async move {
                    let evidence = if retry == 2 { typed::SubmitSeal::Exact } else { typed::SubmitSeal::ReceiptOnly };
                    raw.adapter_submit(epoch, [7; 32], request, evidence, None, ReaderScope::Unrestricted.for_decision())
                        .await.unwrap()
                }
            };
            send(1, vec![typed::Mutation::Define(TableDef {
                table: table.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false,
                expires: false, place_by: Some(PlaceBy::place()),
            })]).await;
            let head = raw.confirmed_head().await.unwrap();
            let placement = head.meta.shard_placement();
            let by_owner: std::collections::BTreeMap<_, _> = (0..256).map(|id| format!("place-{id}").into_bytes())
                .map(|name| {
                    let key = rtdb_value::place::row_key(&name, b"row");
                    let cell = rtdb_tx::typed::placer::declared_cell(&head, &table.table_ref(), &key);
                    (placement.owner(cell).shard, name)
                }).collect();
            let (home, remote) = (by_owner[&ShardId::HOME].clone(), by_owner[&ShardId(1)].clone());
            let put = |place: &Vec<u8>| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    id: b"row".to_vec(), place: place.clone(), units: Default::default(), valid_from: None, valid_to: None,
                    expires: None, columns: Default::default(),
                },
            };
            let (receipt, exact) = send(2, vec![put(&home), put(&remote)]).await;
            let (retry, repeated) = send(2, vec![put(&home), put(&remote)]).await;
            assert_eq!(receipt.xact_opening, retry.xact_opening);
            assert_eq!(exact, repeated);
            let adapter_receipt = AdapterReceipt {
                basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter.clone(),
                reservation_guard: None, xact_opening: receipt.xact_opening.clone(),
            };
            let SubmitResult::Applied(mut applied) = receipt_submit(TENANT, &adapter_receipt).unwrap() else { panic!("applied") };
            let (sealed, frame) = frame_sealed_exactly(exact.clone(), applied.cut.as_ref().unwrap()).unwrap();
            let opening = receipt.xact_opening.unwrap();
            applied.sealed = Some(sealed);
            applied.frame = Some(frame);
            applied.xact_opening = Some(proto::XactOpening {
                version: opening.version, coordinator: opening.coordinator, participants: opening.participants.clone(),
            });
            let verifier = Some(&rtdb_shard_proof::PlacedCutVerifier as &'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier);
            assert!(crate::protocol::verbs::data::applied(&applied, &TENANT.0, verifier).is_ok());
            assert!(crate::protocol::verbs::data::applied(&applied, &TENANT.0, None).is_err());
            raw.flush().await.unwrap();
            let writer = Arc::new(HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&raw))), Arc::clone(&cell.memory)));
            let original = request(2, vec![put(&home), put(&remote)]);
            let anchor = rtdb_tx::typed::spread::reach(head.snapshot(), &original).anchor(placement).unwrap();
            let key = typed::receipt_key(&[7; 32], &original.retry_key);
            let before = raw.confirmed_head().await.unwrap().cut();
            let fences = rtdb_tx::transact::FencePremises::default();
            let fingerprint = rtdb_tx::adapter::submit_fingerprint(&original, &fences, None).unwrap();
            let mut changed = original.clone();
            changed.within = Some(typed::HistoryWindow::NotBefore(Timestamp::MIN));
            let changed = rtdb_tx::adapter::submit_fingerprint(&changed, &fences, None).unwrap();
            let cancellation = CancellationToken::new();
            let conflict = writer.recover_adapter_receipt_at(&key, anchor, changed, &cancellation).await.unwrap_err();
            assert!(matches!(refusal_of(&conflict), Reason::KeyConflict(_)));
            let retained = writer.recover_adapter_receipt_at(&key, anchor, fingerprint, &cancellation).await.unwrap();
            assert!(retained.replayed);
            assert_eq!(retained.basis, receipt.basis);
            assert_eq!(retained.xact_opening.as_ref(), Some(&opening));
            assert_eq!(
                writer.reopen_adapter_frame(retained, &CancellationToken::new()).await.unwrap(),
                exact,
            );
            assert_eq!(raw.confirmed_head().await.unwrap().cut(), before);

            let mut refresh = typed_read();
            refresh.queries.clear();
            refresh.require_cut_evidence = true;
            let mut pages = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&refresh).unwrap()).await.unwrap().chunks;
            let refreshed = pages.next().await.unwrap().unwrap();
            use rtdb_adapter_api::evidence::certificate::{AckVerdict, ClientState, verify_ack_refresh, verify_applied};
            let mut ack_state = ClientState::with_verifier(&rtdb_shard_proof::PlacedCutVerifier, Default::default());
            assert_eq!(verify_applied(&applied, writer.database_id(), None, &mut ack_state).unwrap(), AckVerdict::Provisional);
            assert_eq!(ack_state.history.head_watermark, 0);
            let roster = verify_ack_refresh(&refreshed, writer.database_id(), &mut ack_state).unwrap();
            assert_eq!(verify_applied(&applied, writer.database_id(), Some(roster.as_ref()), &mut ack_state).unwrap(), AckVerdict::Verified);
            let mut forged = applied.clone();
            forged.xact_opening.as_mut().unwrap().participants.clear();
            assert!(verify_applied(&forged, writer.database_id(), Some(roster.as_ref()), &mut ack_state).is_err());
            let mut request = typed_read();
            request.queries[0].predicate.as_mut().unwrap().places = vec![home.clone().into(), remote.clone().into()];
            request.require_cut_evidence = true;
            let queries = typed_wire::queries(&request.queries).unwrap().into_iter().map(|query| query.query).collect();
            let (certified, _) = writer.adapter_read(
                queries, None, rtdb_database::feeds::AdapterReadEvidence::Digest,
                rtdb_database::serving::AdapterReadAuthority { scope: &ReaderScope::Unrestricted, mark_principal: None },
                &CancellationToken::new(), false,
            ).await.unwrap();
            let evidence = certified.certificate.unwrap();
            let certificate = rtdb_shard_proof::Certificate::open(&evidence).unwrap();
            let bindings = &certified.read_bindings;
            assert_eq!(bindings[0].tables[&table], head.snapshot().table_entry(&table.table_ref()).unwrap().oid);
            let (_, windows) = rtdb_typed::read::ReadBinding::coverage(bindings);
            let expected: std::collections::BTreeSet<_> = [home, remote].into_iter().map(|place| {
                head.snapshot().row_iids(&table.table_ref()).unwrap()
                    .place(&rtdb_value::id::EntityId::Binary(place)).cells().unwrap()
            }).collect();
            assert_eq!(windows, expected.into_iter().collect::<Vec<_>>());
            assert_eq!(certificate.owners.iter().map(|owner| owner.at_v.row.shard).collect::<Vec<_>>(), [0, 1]);
            assert!(matches!(
                reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&request).unwrap()).await,
                Err(Reason::CertificateRequired(_)),
            ));
            request.require_cut_evidence = false;
            let mut replies = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let page = replies.next().await.unwrap().unwrap();
            assert!(matches!(page.answers[0].answer, Some(proto::answer::Answer::Count(2))), "one row at each owner");
            let footprint = page.answers[0].summary_footprint.as_ref().expect("the Count's footprint");
            assert!(matches!(footprint.dependency, Some(proto::read_footprint::Dependency::Derived(_))),
                "a Count across owners is sealed as a derived witness");
            assert_eq!(footprint.count_contributor_digest.as_ref().map(|digest| digest.len()), Some(32),
                "its contributor digest is exposed beside the witness");
            assert!(!page.answers[0].recorded_answer.is_empty(), "and its held handle is issued across the owners");
        }

        #[tokio::test]
        async fn placed_membership_seal_wakes_on_a_registry_owner_commit_without_data_writes() {
            membership_interests_wake_on_a_registry_commit(true).await;
        }

        #[tokio::test]
        async fn unsharded_held_membership_interest_wakes_and_checks_scoped_erasure() {
            membership_interests_wake_on_a_registry_commit(false).await;
        }

        async fn membership_interests_wake_on_a_registry_commit(placed_database: bool) {
            use crate::protocol::{ChangeFeedPort, interests::Target};
            use rtdb_database::DatabaseHandle;
            use rtdb_format::log_record::shard::{PlaceRange, ShardId};
            use rtdb_shard::WriterShards as _;
            use rtdb_typed::{
                filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion, Predicate, ValidSelect},
                model::{ColumnDef, ColumnType, IndexDef, IndexKind, PlaceBy, TableDef, TableName, Value},
                query::{Query, Shape},
                submit as typed,
            };

            let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
            cell.create(DATABASE).await;
            let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
                ports.plane = Some(Arc::new(rtdb_shard::ShardPlane::default()));
            }));
            let raw = Arc::new(logs.writer(DATABASE, 1).await.unwrap());
            if placed_database {
                raw.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
                raw.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::Prefixes {
                    start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]),
                }]).await.unwrap();
            }
            let epoch = raw.adapter_writer().await.unwrap().epoch;
            let send = |retry, ops, guards| raw.adapter_submit(
                epoch, [7; 32],
                typed::Submit { database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: vec![retry; 16],
                    guards, ops, alternative: None, within: None },
                typed::SubmitSeal::ReceiptOnly, None, ReaderScope::Unrestricted.for_decision(),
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
                }],
                valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
            }), typed::Mutation::Define(TableDef {
                table: registry.clone(),
                columns: vec![column("member", ColumnType::Binary)],
                indexes: vec![IndexDef { name: "by_member".into(), kind: IndexKind::Ordered { columns: vec!["member".into()] } }],
                valid_time: false, expires: false, place_by: Some(PlaceBy::place()),
            })], Vec::new()).await.unwrap();
            let head = raw.confirmed_head().await.unwrap();
            let registry_place = |owner| (0..256).map(|id| format!("registry-{id}").into_bytes()).find(|place| {
                let key = rtdb_value::place::row_key(place, b"grant");
                let cell = rtdb_tx::typed::placer::declared_cell(&head, &registry.table_ref(), &key);
                head.meta.shard_placement().owner(cell).shard == owner
            }).unwrap();
            let membership = |owner, member: &[u8]| IndexedMembership {
                registry: MembershipRegistry {
                    table: registry.clone(), index: "by_member".into(), place: registry_place(owner),
                    valid: None, member_column: "member".into(),
                },
                selector: MembershipSelector::Group(vec![Value::Binary(member.to_vec())]),
            };
            let home = membership(ShardId::HOME, b"other\0empty");
            let registry_owner = if placed_database { ShardId(1) } else { ShardId::HOME };
            let remote = membership(registry_owner, b"team\0empty");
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
            let request = ReadRequest {
                queries: [base, union.clone()].iter().map(|query| typed_wire::query_to_wire(query, None).unwrap()).collect(),
                report_work: true,
                ..read()
            };
            let writer = Arc::new(HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&raw))), Arc::clone(&cell.memory)));
            let read = reading(&writer, epoch).await;
            let mut replies = Arc::clone(&read).checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let page = replies.next().await.unwrap().unwrap();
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
            let before = page.cut.unwrap().position;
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
                filter: union.predicate.filter, ids_only: true,
            }).unwrap();
            let mut capture_charge = cell.memory.try_reserve(0).unwrap();
            let witness = port.admit_indexed_selection(
                interests.admission(1).unwrap(), selection, before, true, Arc::get_mut(&mut capture_charge).unwrap(), &Default::default(),
            ).await.unwrap();
            assert!(capture_charge.bytes() > 0);
            assert!(witness.interest.rows().unwrap().ids_only);
            interests.register_target(12, Target::Witnessed(witness), 1, Some(capture_charge)).unwrap();
            let mut mismatch = cell.memory.try_reserve(0).unwrap();
            assert!(matches!(port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(&page.answers[0].answer_recipe), true,
                Arc::get_mut(&mut mismatch).unwrap(), &Default::default(),
            ).await, Err(Reason::InvalidReadWitness(_))));
            let mut exhausted = rtdb_budget::memory::MemoryBudget::new(0).try_reserve(0).unwrap();
            assert_eq!(port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(recipe), true, Arc::get_mut(&mut exhausted).unwrap(), &Default::default(),
            ).await.err().unwrap(), crate::protocol::verbs::change_feed_bytes_refusal());
            let grant = typed::Mutation::Put {
                table: registry,
                row: typed::PutRow {
                    id: b"grant".to_vec(), place: placed, units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("member".into(), typed::Term::Value(Value::Binary(b"team\0empty".to_vec())))].into(),
                },
            };
            let (grant, _) = send(2, vec![grant], Vec::new()).await.unwrap();
            assert!(grant.basis.position() > before);
            let open = crate::data::decode::DecodedChangesOpen::try_from(&proto::ChangesOpen {
                database_id: to_wire(DatabaseId(raw.database_id())), after: before,
                event_pages: Some(proto::ChangePageOptions {
                    after: Some(proto::ChangeEventPosition { event_key: vec![7; 32].into(), interest: 8 }),
                    limit_events: 1, limit_bytes: 4096,
                }),
                ..Default::default()
            }).unwrap();
            port.advanced(
                FeedRead { interests: &interests, after: before, after_event: None, open: &open, witness_after: None, drain_through: None },
                Some(before),
            ).await.unwrap();
            let FeedPage::Read(RowChangeResponse::Page(progress), advances) = port.change_page(
                FeedRead { interests: &interests, after: before, after_event: open.starting.event.as_ref(), open: &open, witness_after: None, drain_through: None },
            ).await.unwrap() else { panic!("expected witnessed progress"); };
            assert!(progress.groups.is_empty());
            assert_eq!(progress.after_event, open.starting.event);
            assert!(progress.through_event.is_none());
            assert_eq!(advances.invalidated.iter().map(|event| event.id).collect::<Vec<_>>(), vec![10, 11, 12]);
            assert!(advances.invalidated.iter().all(|event| event.observed.as_ref().unwrap().position >= grant.basis.position()));
            let (guarded, _) = send(3, Vec::new(), vec![typed::Guard::Witnessed { sealed: sealed.to_vec() }]).await.unwrap();
            assert!(matches!(guarded.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0 }))));
            let put = |id: u8, place: &[u8]| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    id: vec![id], place: place.to_vec(), units: [vec![id]].into(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("category".into(), typed::Term::Value(Value::Utf8("chosen".into())))].into(),
                },
            };
            let (rows, _) = send(4, vec![put(1, b"direct\0compound"), put(2, b"team\0empty")], Vec::new()).await.unwrap();
            let after = grant.basis.position();
            let FeedPage::Read(RowChangeResponse::Page(first), _) = port.change_page(
                FeedRead { interests: &interests, after, after_event: None, open: &open, witness_after: None, drain_through: None },
            ).await.unwrap() else { panic!("expected the first witnessed event"); };
            assert_eq!(first.through.as_ref().unwrap().position, rows.basis.position());
            assert_eq!(first.groups[0].events.len(), 1);
            assert_eq!(first.groups[0].events[0].interest, 10);
            assert_eq!(first.groups[0].events[0].id.as_ref(), &[1]);
            assert!(first.through_event.is_some());
            let FeedPage::Read(RowChangeResponse::Page(second), _) = port.change_page(
                FeedRead { interests: &interests, after: rows.basis.position(), after_event: first.through_event.as_ref(), open: &open, witness_after: None, drain_through: None },
            ).await.unwrap() else { panic!("expected the resumed witnessed event"); };
            assert_eq!(second.groups[0].events.len(), 1);
            assert_eq!(second.groups[0].events[0].interest, 11);
            assert_eq!(second.groups[0].events[0].id.as_ref(), &[1]);
            // SHARD-v2 R52: placed answers redeem under the same dependency-scoped premise as answers one log served.
            send(5, vec![put(3, b"outside")], Vec::new()).await.unwrap();
            let mut replies = read.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
            let current = replies.next().await.unwrap().unwrap();
            let current_handle = &current.answers[1].recorded_answer;
            let current_recipe = &current.answers[1].answer_recipe;
            let guard = || typed::Guard::Answer { sealed: current_handle.to_vec(), recipe: current_recipe.to_vec() };
            let erase = |unit| typed::Mutation::Erase(typed::EraseUnits {
                units: [vec![unit]].into(), permit: [7; 32], hold: None,
            });
            let (outside, _) = send(6, vec![erase(3)], Vec::new()).await.unwrap();
            assert!(matches!(outside.adapter, Some(typed::Evidence::Applied { .. })));
            let (admitted, _) = send(7, Vec::new(), vec![guard()]).await.unwrap();
            assert!(matches!(admitted.adapter, Some(typed::Evidence::Validated { .. })));
            let mut memory = cell.memory.try_reserve(0).unwrap();
            port.admit_held_witness(
                interests.admission(1).unwrap(), current_handle, Some(current_recipe), true, Arc::get_mut(&mut memory).unwrap(), &Default::default(),
            ).await.unwrap();

            let (inside, _) = send(8, vec![erase(1)], Vec::new()).await.unwrap();
            assert!(matches!(inside.adapter, Some(typed::Evidence::Applied { .. })));
            let (lapsed, _) = send(9, Vec::new(), vec![guard()]).await.unwrap();
            assert!(matches!(lapsed.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::InvalidReadWitness))));
            assert!(matches!(port.admit_held_witness(
                interests.admission(1).unwrap(), current_handle, Some(current_recipe), true, Arc::get_mut(&mut memory).unwrap(), &Default::default(),
            ).await, Err(Reason::InvalidReadWitness(_))));
            rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(cell.store()), DATABASE).purge().await.unwrap();
            assert!(matches!(port.admit_held_witness(
                interests.admission(1).unwrap(), &held_answer, Some(recipe), true, Arc::get_mut(&mut exhausted).unwrap(), &Default::default(),
            ).await, Err(Reason::InvalidReadWitness(_))));
        }

        #[tokio::test]
        async fn a_sealed_total_guard_ignores_another_group_and_rejects_tampering() {
            use crate::protocol::{ChangeFeedPort, interests::Target};
            use rtdb_typed::{submit as typed, model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef, TableName, Value}};
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &Registers::in_memory()).await;
            let table = TableName::new("app", "totals").unwrap();
            let decide = |retry, op: Option<typed::Mutation>, guard: Option<typed::Guard>| {
                let writer = Arc::clone(&writer);
                async move {
                    let request = typed::Submit {
                        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                        retry_key: vec![retry; 16], guards: guard.into_iter().collect(), ops: op.into_iter().collect(),
                        alternative: None, within: None,
                    };
                    writer.adapter_submit(
                        epoch, [7; 32], request, typed::SubmitSeal::ReceiptOnly, None,
                        ReaderScope::Unrestricted.for_decision(), &CancellationToken::new(),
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
                valid_time: false, expires: false,
                place_by: None,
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
            let mut answer = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&ReadRequest { queries: vec![query, family_query], ..read() }).unwrap())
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
            let read_feed = FeedRead { interests: &interests, after: page.cut.as_ref().unwrap().position, after_event: None, open: &open, witness_after: None, drain_through: None };

            let put = |name: &str| typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    id: name.as_bytes().to_vec(), place: b"home".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: [("group".into(), typed::Term::Value(Value::Utf8(name.into())))].into(),
                },
            };
            let guard = || Some(typed::Guard::Witnessed { sealed: sealed.to_vec() });
            decide(2, Some(put("other")), None).await;
            let FeedPage::Read(RowChangeResponse::Page(progress), advances) = port.change_page(read_feed).await.unwrap()
                else { panic!("expected witness-only progress"); };
            assert!(progress.groups.is_empty());
            assert!(advances.invalidated.is_empty());
            let stable = decide(3, None, guard()).await;
            assert!(matches!(stable.adapter, Some(typed::Evidence::Validated { .. })));
            decide(4, Some(put("chosen")), None).await;
            let FeedPage::Read(RowChangeResponse::Page(progress), advances) = port.change_page(read_feed).await.unwrap()
                else { panic!("expected a live witness invalidation"); };
            assert!(progress.groups.is_empty());
            assert_eq!(advances.invalidated, [proto::WitnessInvalidated { edep_evidence: None, id: 10, observed: progress.through }]);
            let stale = decide(5, None, guard()).await;
            assert!(matches!(stale.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0 }))));
            let mut tampered = sealed.to_vec();
            *tampered.last_mut().unwrap() ^= 1;
            assert!(matches!(port.admit_witness(interests.admission(1).unwrap(), &tampered, true, &Default::default()).await, Err(Reason::InvalidReadWitness(_))));
            let invalid = decide(6, None, Some(typed::Guard::Witnessed { sealed: tampered })).await;
            assert_eq!(invalid.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::InvalidReadWitness)));
            let family_guard = || Some(typed::Guard::Witnessed { sealed: family_seal.to_vec() });
            let untouched = decide(7, None, family_guard()).await;
            assert!(matches!(untouched.adapter, Some(typed::Evidence::Validated { .. })));
            let mut new_member = put("chosen");
            let typed::Mutation::Put { row, .. } = &mut new_member else { unreachable!() };
            row.place = b"tenant\0new".to_vec();
            decide(8, Some(new_member), None).await;
            let family_changed = decide(9, None, family_guard()).await;
            assert!(matches!(family_changed.adapter, Some(typed::Evidence::Unrecorded(typed::Refusal::AssertFailed { guard: 0 }))));
        }

        /// A selection of every place of `app.rows`, which only an interest bound to the writer epoch follows.
        fn every_row() -> rtdb_typed::interest::Selection {
            typed_wire::selection(&proto::Selection { table: Some(table()), ..Default::default() }).unwrap()
        }

        /// A feed of `writer`'s database opened by a call bound to no writer epoch, under configured credentials.
        async fn feed(writer: &Arc<HostedDatabase>) -> FeedPort {
            let opened = call(None).await.bind(writer_reading(writer), Right::Read).unwrap();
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
            let (writer, epoch, seat) = writer(&cell, &Registers::in_memory()).await;
            define(&writer).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let original = typed_read();
            let initial = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&original).unwrap()).await.unwrap()
                .chunks.next().await.unwrap().unwrap();
            let answer = &initial.answers[0];
            assert!(!answer.recorded_answer.is_empty());
            assert!(answer.count_contributors.is_none());
            let mut query = original.queries[0].clone();
            query.shape = Some(proto::query::Shape::CountContributors(proto::query::CountContributors {
                handle: answer.recorded_answer.clone(), answer_recipe: answer.answer_recipe.clone(),
                columns: Vec::new(), offset: 0,
            }));
            let request = ReadRequest {
                queries: vec![query],
                selector: Some(proto::read_request::Selector::At(initial.cut.unwrap().position)),
                ..original
            };
            let bound = call(Some(epoch)).await.bind(replica(Arc::clone(&writer), &request), Right::Read).unwrap();
            let redeemed = Arc::new(bound).checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap()
                .chunks.next().await.unwrap().unwrap();
            let answer = &redeemed.answers[0];
            assert!(matches!(answer.answer, Some(proto::answer::Answer::Count(0))));
            assert_eq!(answer.count_contributors, Some(proto::CountContributorPage::default()));
        }

        #[tokio::test]
        async fn report_work_adds_only_per_query_work_to_a_live_page() {
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &Registers::in_memory()).await;
            define(&writer).await;
            let read = reading(&writer, epoch).await;
            let plain = Arc::clone(&read).checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await.unwrap().chunks.next().await.unwrap().unwrap();
            let request = ReadRequest { report_work: true, ..typed_read() };
            let mut profiled = read.checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks.next().await.unwrap().unwrap();
            let work = std::mem::take(&mut profiled.work);
            assert_eq!(profiled, plain);
            let [work] = work.as_slice() else { panic!("expected one query work report") };
            assert_eq!(work.access, proto::query_work::AccessPath::PlaceSeek as i32);
            assert_eq!((work.rows_examined, work.rows_returned), (0, 0));
        }

        #[test]
        fn a_successor_fencing_before_the_final_scope_check_refuses_the_captured_read() {
            let det = deterministic();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let registers = Registers::in_memory();
                let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
                let (writer, epoch, seat) = writer(&cell, &registers).await;
                define(&writer).await;
                seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
                let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
                let request = ReadRequest { report_work: true, ..typed_read() };
                let decoded = DecodedRead::try_from(&request).unwrap();
                let work = decoded.work.clone();
                let read = reading(&writer, epoch).await.checked_read(decoded).await.unwrap();
                monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
                let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
                let successor_epoch = log.head().await.unwrap().version.0;
                let mut chunks = read.chunks;
                let delivered = chunks.next().await.expect("the captured page is answered");
                assert!(matches!(&delivered, Err(reason) if fenced_by(reason, successor_epoch)), "{:?}", delivered.err());
                assert!(work.refused().is_empty());
                drop(successor);
            });
        }

        #[test]
        fn a_read_valid_at_its_final_scope_check_hands_off_after_a_successor_fence() {
            let det = deterministic();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let registers = Registers::in_memory();
                let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
                let (writer, epoch, seat) = writer(&cell, &registers).await;
                define(&writer).await;
                seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
                let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
                let read = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await.unwrap();
                let mut chunks = read.chunks;
                let page = chunks.next().await.expect("the captured page is answered").expect("its scope is current");
                assert_eq!(page.answers.len(), 1);
                monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
                let successor = cell.writer(DATABASE, 2).await;
                assert!(log.head().await.unwrap().version.0 > epoch);
                assert!(writer.handle().adapter_scope(epoch, None).await.is_err(), "the successor fenced the read's epoch");
                let grant = read.delivery.grant(&CancellationToken::new()).await.expect("the checked page's delivery is granted");
                assert!(grant.is_bounded());
                drop(successor);
            });
        }

        #[tokio::test]
        async fn a_read_captured_before_its_writer_retires_is_refused_without_a_page() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            let read = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&read()).unwrap()).await.unwrap();
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = cell.logs().head(DATABASE).await.unwrap().version.0;
            assert!(successor_epoch > epoch);
            suspension::resume(&registers, seat.maintenance(), DATABASE, epoch, successor_epoch).await;
            let mut chunks = read.chunks;
            let delivered = chunks.next().await.expect("the captured page is answered");
            assert!(matches!(delivered, Err(Reason::Suspended(_))), "{:?}", delivered.err());
            drop(successor);
        }

        #[tokio::test]
        async fn a_suspend_after_a_scoped_read_captures_its_page_refuses_delivery() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            let read = reading(&writer, epoch).await.checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await.unwrap();
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            suspension::suspend(&registers, seat.maintenance(), DATABASE, epoch).await;
            let mut chunks = read.chunks;
            let delivered = chunks.next().await.expect("the captured page is answered");
            assert!(matches!(delivered, Err(Reason::Suspended(_))), "{:?}", delivered.err());
        }

        /// A typed change page read of `writer`'s database by a feed opened under no writer epoch, whose one interest
        /// (id 1) follows every place of `app.rows` under its own call bound to the writer epoch `epoch`, held at
        /// `pause` once its page is captured.
        async fn paused_poll(writer: &Arc<HostedDatabase>, epoch: u64, pause: &Arc<Pause>) -> tokio::task::JoinHandle<Outcome<FeedPage>> {
            use rtdb_typed::{model::TableName, submit as typed};

            let after = writer.handle().current_head().await.unwrap().cut().basis.position();
            let change = typed::Submit {
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                retry_key: vec![8; 16],
                guards: vec![],
                ops: vec![typed::Mutation::Put {
                    table: TableName::new("app", "rows").unwrap(),
                    row: typed::PutRow {
                        id: b"captured".to_vec(), place: b"public".to_vec(), units: Default::default(),
                        valid_from: None, valid_to: None, expires: None, columns: Default::default(),
                    },
                }],
                alternative: None,
                within: None,
            };
            let receipt = writer.adapter_submit(
                epoch, [0; 32], change, typed::SubmitSeal::ReceiptOnly, None,
                rtdb_value::labels::DecisionVisibility::unrestricted(), &CancellationToken::new(),
            ).await.unwrap().0;
            assert!(matches!(receipt.adapter, Some(typed::Evidence::Applied { branch: typed::Branch::Primary, .. })));
            let opened = call(None).await.paused_after_capture(Arc::clone(pause));
            let opened = opened.bind(writer_reading(writer), Right::Read).unwrap();
            let interest = call(Some(epoch)).await.bind(writer_reading(writer), Right::Read).unwrap();
            let port = FeedPort::new(opened, None, RequestOrigin::default(), None, None);
            let mut pending = tokio::spawn(async move {
                let mut interests = InterestIndex::default();
                assert!(interests.register_authority(1, Admission { authority: interest, scope: ReaderScope::Unrestricted, lapses_at: None }, None));
                interests.register(1, every_row(), 1, None).unwrap();
                let open = typed_changes();
                port.change_page(FeedRead { interests: &interests, after, after_event: None, open: &open, witness_after: None, drain_through: None }).await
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

            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &registers).await;
            let watched = TableName::new("app", "rows").unwrap();
            let other = TableName::new("app", "other").unwrap();
            let order = |key, ops| {
                let writer = Arc::clone(&writer);
                async move {
                    let change = typed::Submit {
                        database_id: rtdb_value::coord::LogId::of(TENANT).bytes(), retry_key: vec![key; 16],
                        ops, guards: vec![], alternative: None, within: None,
                    };
                    let (receipt, _) = writer.adapter_submit(
                        epoch, [0; 32], change, typed::SubmitSeal::ReceiptOnly, None,
                        rtdb_value::labels::DecisionVisibility::unrestricted(), &CancellationToken::new(),
                    ).await.unwrap();
                    assert!(matches!(receipt.adapter, Some(typed::Evidence::Applied { .. })));
                    receipt.basis.position()
                }
            };
            let define = |table| typed::Mutation::Define(TableDef {
                table, columns: vec![], indexes: vec![], valid_time: false, expires: false, place_by: None,
            });
            let after = order(1, vec![define(watched.clone()), define(other.clone())]).await;
            let port = feed(&writer).await;
            let admission = port.admit_authority(&proto::InterestAuthority::default()).await.unwrap();
            let mut interests = InterestIndex::default();
            assert!(interests.register_authority(1, admission, None));
            let selection = rtdb_typed::interest::Selection { places: [b"home".to_vec()].into(), ..every_row() };
            interests.register(1, selection, 1, None).unwrap();
            let open = typed_changes();
            let read = FeedRead { interests: &interests, after, after_event: None, open: &open, witness_after: None, drain_through: None };
            assert!(matches!(port.page(read).await.unwrap(), FeedPage::Read(RowChangeResponse::Page(_), _)));

            let put = |table, place: &[u8]| typed::Mutation::Put {
                table,
                row: typed::PutRow {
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
            let FeedPage::Read(RowChangeResponse::Page(page), _) = port.page(read).await.unwrap() else { panic!("a watched page") };
            assert_eq!(page.through.unwrap().position, through);
            assert_eq!(page.groups.iter().flat_map(|group| &group.events).count(), 1);
        }

        #[tokio::test]
        async fn an_every_place_interest_is_admitted_under_its_own_writer_epoch_on_a_feed_opened_without_one() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let port = feed(&writer).await;
            let unbound = proto::InterestAuthority::default();
            let unbound = port.admit_authority(&unbound).await.unwrap();
            let refused = port.admit(&unbound, &every_row()).await.err();
            assert!(matches!(refused, Some(Reason::Unauthorized(_))), "every place needs the interest's own writer epoch");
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
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let chained = proto::InterestAuthority { capability_chain: bytes::Bytes::from_static(b"chain"), writer_epoch: None };
            assert!(matches!(feed(&writer).await.admit_authority(&chained).await.err(), Some(Reason::Unauthorized(_))));
        }

        #[tokio::test]
        async fn a_suspend_during_a_scoped_typed_change_poll_delivers_no_page() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            suspension::suspend(&registers, seat.maintenance(), DATABASE, epoch).await;
            pause.release.notify_one();
            let (id, reason) = lapsed(pending.await.unwrap());
            assert_eq!(id, 1);
            assert!(matches!(reason, Reason::Suspended(_)), "{reason:?}");
        }

        #[test]
        fn a_successor_fencing_after_a_captured_typed_change_page_refuses_it() {
            let det = deterministic();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let registers = Registers::in_memory();
                let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
                let (writer, epoch, seat) = writer(&cell, &registers).await;
                define(&writer).await;
                seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
                let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
                let pause = Arc::new(Pause::default());
                let pending = paused_poll(&writer, epoch, &pause).await;
                monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
                let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
                let successor_epoch = log.head().await.unwrap().version.0;
                pause.release.notify_one();
                let (id, reason) = lapsed(pending.await.unwrap());
                assert_eq!(id, 1);
                assert!(fenced_by(&reason, successor_epoch), "{reason:?}");
                drop(successor);
            });
        }

        #[tokio::test]
        async fn typed_visibility_at_the_place_protects_reads_followers_changes_and_decisions() {
            use rtdb_auth::{AccessPolicy, AccountIdentity, RightSet, UserName};
            use rtdb_typed::submit as typed;
            use rtdb_typed::model::TableName;
            use crate::protocol::ChangeFeedPort;

            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let registers = Registers::in_memory();
            let (writer, epoch, _) = writer(&cell, &registers).await;
            let cancellation = CancellationToken::new();
            let table = TableName::new("app", "governed").unwrap();
            let submit = |retry: u8, op| typed::Submit {
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                retry_key: vec![retry; 16], guards: vec![], ops: vec![op], alternative: None, within: None,
            };
            let bound = writer.adapter_writer(&cancellation).await.unwrap();
            let binding = WriterBinding { database: TENANT, db_log: bound.db_log, epoch: WriterEpoch(epoch) };
            let request = proto::SubmitRequest {
                database_id: to_wire(TENANT),
                retry_key: vec![21; 16].into(),
                mutations: vec![proto::Mutation {
                    op: Some(proto::mutation::Op::Define(proto::TableDef {
                        table: Some(typed_wire::table_to_wire(&table)),
                        visibility: Some(proto::table_def::Visibility { column: "_place".into() }),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            };
            let define = lower_data_submit(&binding, &request, request.encoded_len()).unwrap();
            let declaration = writer.adapter_submit(epoch, [7; 32], define, typed::SubmitSeal::ReceiptOnly, None,
                rtdb_value::labels::DecisionVisibility::unrestricted(), &cancellation).await.unwrap().0;
            assert!(matches!(declaration.adapter, Some(typed::Evidence::Applied { branch: typed::Branch::Primary, .. })));
            let put = submit(23, typed::Mutation::Put {
                table: table.clone(),
                row: typed::PutRow {
                    id: b"k".to_vec(), place: b"home".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None,
                    columns: Default::default(),
                },
            });
            let receipt = writer.adapter_submit(epoch, [7; 32], put, typed::SubmitSeal::ReceiptOnly, None, rtdb_value::labels::DecisionVisibility::unrestricted(), &cancellation).await.unwrap().0;
            let at = receipt.basis.position();
            let guarded = typed::Submit {
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
                retry_key: vec![24; 16],
                guards: vec![typed::Guard::Absent { predicate: rtdb_typed::filter::Predicate {
                    table, places: [b"home".to_vec()].into(), families: Default::default(),
                    valid: rtdb_typed::filter::ValidSelect::All, filter: None,
                } }],
                ops: vec![], alternative: None, within: None,
            };
            let refused = writer.adapter_submit(
                epoch, [7; 32], guarded, typed::SubmitSeal::ReceiptOnly, None,
                ReaderScope::PublicOnly.for_decision(), &cancellation,
            ).await.err().expect("unreadable winner refuses the guard");
            assert!(matches!(refusal_of(&refused), Reason::ProtectedRowUnreadable(_)));
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)));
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
            let make_call = |rights| {
                let principal = Principal::configured(
                    AccountIdentity::Local(UserName::new("reader").unwrap()),
                    AccessPolicy::new(RightSet::NONE, [("orders".to_owned(), rights)].into()), &cell.memory,
                ).unwrap();
                Call::unbound(rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), principal, cancellation.clone(), None, None)
            };
            let read = RightSet::only(Right::Read);
            let mut interests = InterestIndex::default();
            for (id, (rights, count)) in [(read, 0), (read.with(Right::ReadProtected), 1)].into_iter().enumerate() {
                for attachment in [&writer, &follower] {
                    let bound = make_call(rights).bind(replica(Arc::clone(attachment), &request), Right::Read).unwrap();
                    let mut read = Arc::new(bound).checked_read(DecodedRead::try_from(&request).unwrap()).await.unwrap().chunks;
                    let reply = read.next().await.unwrap().unwrap();
                    assert!(matches!(&reply.answers[0].answer, Some(proto::answer::Answer::Count(n)) if *n == count));
                    assert_eq!(reply.definitions[0].visibility.as_ref().unwrap().column, "_place");
                }
                let bound = make_call(rights).bind(replica(Arc::clone(&writer), &request), Right::Read).unwrap();
                let port = FeedPort::new(bound, None, RequestOrigin::default(), None, None);
                let admission = port.admit_authority(&proto::InterestAuthority::default()).await.unwrap();
                port.admit(&admission, &selection).await.unwrap();
                let id = id as u64 + 1;
                assert!(interests.register_authority(id, admission, None));
                interests.register(id, selection.clone(), id, None).unwrap();
            }
            let bound = make_call(read).bind(replica(writer, &request), Right::Read).unwrap();
            let port = FeedPort::new(bound, None, RequestOrigin::default(), None, None);
            let page = port.change_page(FeedRead {
                interests: &interests, after: declaration.basis.position(), after_event: None, open: &typed_changes(), witness_after: None, drain_through: None,
            }).await.unwrap();
            let FeedPage::Read(RowChangeResponse::Page(page), _) = page else { panic!("expected Changes page") };
            assert_eq!(page.groups.iter().flat_map(|group| &group.events).map(|event| event.interest).collect::<Vec<_>>(), [2]);
        }

        /// A pool read of a database another node writes is served from its follower at an admitted cut at or above
        /// the min cut it must see; a min cut the follower has not applied is refused, never answered below it.
        #[tokio::test]
        async fn a_followed_read_answers_at_its_min_cut_and_refuses_a_cut_its_follower_has_not_applied() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let defined = writer.handle().current_head().await.unwrap().cut().basis.position();
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)));
            let read_on = |request: &ReadRequest| {
                let reading = replica(Arc::clone(&follower), request);
                let request = request.clone();
                async move { Arc::new(call(None).await.bind(reading, Right::Read).unwrap()).checked_read(DecodedRead::try_from(&request).unwrap()).await }
            };

            let at_least = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(defined)), wait_millis: 10_000, ..typed_read() };
            let mut chunks = read_on(&at_least).await.unwrap().chunks;
            let page = chunks.next().await.expect("the follower answers").unwrap();
            let answered = page.cut.unwrap().position;
            assert!(answered >= defined, "answered at {answered}, below the min cut {defined}");

            let ahead = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::MinCut(answered + 1)), wait_millis: 0, ..typed_read() };
            let refused = read_on(&ahead).await.err();
            assert!(matches!(refused, Some(Reason::Unavailable(_))), "a follower behind the min cut refuses, to be retried");
        }

        /// An exact read is served by a replica only once the replica has applied its position; a position it has not
        /// applied is refused, to be retried, never answered at the replica's own head.
        #[tokio::test]
        async fn a_replica_answers_an_exact_read_once_it_has_applied_the_position_and_refuses_one_it_has_not() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, seat) = writer(&cell, &registers).await;
            define(&writer).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            let defined = writer.handle().current_head().await.unwrap().cut().basis.position();
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)));
            let read_on = |request: &ReadRequest| {
                let reading = replica(Arc::clone(&follower), request);
                let request = request.clone();
                async move { Arc::new(call(None).await.bind(reading, Right::Read).unwrap()).checked_read(DecodedRead::try_from(&request).unwrap()).await }
            };

            let exact = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(defined)), wait_millis: 10_000, ..typed_read() };
            let mut chunks = read_on(&exact).await.unwrap().chunks;
            let page = chunks.next().await.expect("the replica answers once it applied the position").unwrap();
            assert_eq!(page.cut.unwrap().position, defined);

            let ahead = ReadRequest { selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(defined + 1)), wait_millis: 0, ..typed_read() };
            let refused = read_on(&ahead).await.err();
            assert!(matches!(refused, Some(Reason::Unavailable(_))), "a replica behind the exact position refuses, to be retried");
        }

        #[tokio::test]
        async fn a_certified_replica_read_answers_the_certified_cut_even_with_a_newer_applied_head() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, seat) = writer(&cell, &registers).await;
            seat.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            define(&writer).await;
            let scope = rtdb_typed::read::ReadIndexScope { epoch: WriterEpoch(epoch), pool: None };
            let basis = writer.handle().certify_read_index(Some(scope)).await.unwrap().basis();
            seat.maintenance().set_history_window(Duration::from_secs(120)).await.unwrap();
            let followed = rtdb_database::DatabaseHandle::follow(Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = Arc::new(HostedDatabase::new(followed, Arc::clone(&cell.memory)));
            let applied = follower.handle().follower_head().unwrap().cut().basis;
            assert!(applied.position() > basis.position());

            let read_on = |basis| {
                let reading = Reading::Replica {
                    attachment: Arc::clone(&follower), read: ReplicaRead::from_read_index(basis), name: "orders".into(),
                    covering_seal: None,
                };
                async move {
                    Arc::new(call(None).await.bind(reading, Right::Read).unwrap()).checked_read(DecodedRead::try_from(&typed_read()).unwrap()).await
                }
            };
            let mut chunks = read_on(basis).await.unwrap().chunks;
            assert_eq!(chunks.next().await.unwrap().unwrap().cut.unwrap().position, basis.position());
            let ahead = rtdb_value::coord::Cut::new(basis.database_id(), applied.position() + 1);
            assert!(matches!(read_on(ahead).await.err(), Some(Reason::Unavailable(_))));
        }

        /// A followed replica never answers an uncertified head read, whatever seal evidence it requests.
        #[tokio::test]
        async fn a_followed_replica_refuses_a_head_read() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let followed = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(DATABASE).await)).await.unwrap();
            let follower = HostedDatabase::new(followed, Arc::clone(&cell.memory));
            for evidence in [
                rtdb_database::feeds::AdapterReadEvidence::None,
                rtdb_database::feeds::AdapterReadEvidence::Digest,
                rtdb_database::feeds::AdapterReadEvidence::Exact,
            ] {
                let refused = follower.adapter_read(Vec::new(), None, evidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.err()
                    .expect("a replica refuses a head read");
                assert_eq!(refused.code, rtdb_database::errors::DATABASE_NOT_HELD);
            }
            writer.adapter_read(Vec::new(), None, rtdb_database::feeds::AdapterReadEvidence::None, &ReaderScope::Unrestricted, &CancellationToken::new(), false)
                .await.expect("the writer answers a head read at its confirmed head");
        }

        #[tokio::test]
        async fn a_typed_change_page_valid_at_its_final_scope_check_is_delivered() {
            let registers = Registers::in_memory();
            let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            pause.release.notify_one();
            let polled = pending.await.unwrap();
            assert!(matches!(polled, Ok(FeedPage::Read(RowChangeResponse::Page(_), _))), "{:?}", polled.err());
        }
    }
}
