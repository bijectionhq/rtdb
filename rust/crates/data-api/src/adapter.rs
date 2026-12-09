//! The data calls the service `rtdb.data.v1.Data` binds (Pass N §3.3: decode, then port): an admitted call bound to the
//! database its request names, driving that database's session attachment directly.
//!
//! A read call binds a catalog attachment or, through pool ingress, a pool reader; a writer call binds only a catalog
//! attachment, the one that serves the adapter's lifecycle verbs (feed holds, erase status) and its erasures.

use std::collections::BTreeMap;

use futures::StreamExt;
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use rtdb_cell_api::adapter::{TypedChangeSource, TypedChangesRead, frame_sealed_exactly, project_typed_changes, sealed_exactly};
use rtdb_cell_api::protocol::{
    ChangeFeedPort, DataSubmitError, verbs, DatabaseId, EraseStatus, FeedHoldRequest, FeedRead, Outcome, ReadStream,
    RowChangeResponse, SubmitResult, WriterBinding, anomaly_refusal, lower_data_submit,
    proto::{self, HandoffRequest, ReadRequest, SubmitRequest, refusal::Reason},
    receipt_submit, typed_rows, typed_wire,
};
use rtdb_cell::database_handle::MinCut;
use rtdb_value::coord::WriterEpoch;
use sha2::{Digest, Sha256};
use rtdb_auth::{Coverage, Principal, Right};
use rtdb_cell::handoff::HandToSuccessor;
use rtdb_effects::WallClock;
use rtdb_session::feeds::{AdapterOrigin, AdapterReadDelivery, AdapterWork, TypedAnswer};
use rtdb_session::node_runtime::Database;
use rtdb_session::serving::{AdapterLifecyclePort, Attachment};
use rtdb_value::error::{Anomaly, Kind, NotFoundKind};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use rtdb_session::admission::origin::RequestOrigin;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriterPurpose {
    Serving,
    Erasure,
}

/// A pool member's ingress: the reader of a database another node may write, and the writer's node for a writer call.
#[async_trait::async_trait]
pub trait AdapterIngress: Debug + Send + Sync {
    fn pool(&self) -> &str;

    /// Where a typed read of `name` is served: here, from a followed handle, or relayed to the follower the pool
    /// places the database's reads on. A relayed read (`origin.relayed`) is always served where it arrives.
    async fn reader(&self, name: &str, principal: &Principal, origin: RequestOrigin) -> rtdb_value::error::Result<ReaderTarget>;

    async fn writer(&self, name: &str, principal: &Principal, origin: RequestOrigin, purpose: WriterPurpose) -> rtdb_value::error::Result<WriterTarget>;
}

/// Where a typed read runs.
pub enum ReaderTarget {
    /// On this member, from the followed handle of the database.
    Local(Arc<Attachment>),
    /// On the follower the pool placed the database's reads on, over the peer relay.
    Peer(Box<dyn rtdb_cell::peer::Transport>),
}

pub enum WriterTarget {
    Local { catalog: String, hold: Box<dyn Send + Sync> },
    Peer(Box<dyn rtdb_cell::peer::Transport>),
}

/// The database a read call is bound to.
#[derive(Clone)]
pub(crate) enum Reading {
    /// This node's catalog attachment, which each delivered reply re-checks.
    Catalog(Arc<Database>),
    /// Through pool ingress, the followed database a node reads when another node may write it: its reads capture the
    /// follower's applied head.
    Reader(Arc<Attachment>),
}

impl Reading {
    /// The catalog attachment a read runs on, which each delivered reply re-checks; a pool reader has none.
    pub(crate) fn catalog(&self) -> Option<&Arc<Database>> {
        match self {
            Self::Catalog(database) => Some(database),
            Self::Reader(_) => None,
        }
    }
}

/// What a call is bound to: the session attachment whose ports it drives.
pub(crate) trait Serves: Send + Sync {
    fn serving(&self) -> &Attachment;
}

impl Serves for Reading {
    fn serving(&self) -> &Attachment {
        match self {
            Self::Catalog(database) => database.serving(),
            Self::Reader(reader) => reader.as_ref(),
        }
    }
}

impl Serves for Arc<Database> {
    fn serving(&self) -> &Attachment { Database::serving(self.as_ref()) }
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
pub(crate) type WriteCall = Call<Arc<Database>>;

impl Call<()> {
    /// A call not yet bound to a database.
    pub(crate) fn unbound(
        monotonic: Arc<dyn rtdb_effects::Monotonic>, wall: Arc<dyn WallClock>, principal: Arc<Principal>,
        cancellation: CancellationToken, writer_epoch: Option<u64>,
    ) -> Self {
        Self {
            monotonic, wall, database: (), principal, cancellation, writer_epoch,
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
            monotonic, wall, database: (), principal, cancellation, writer_epoch,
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
                Coverage::Pool => true,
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
            monotonic, wall, database, principal, cancellation, writer_epoch,
            #[cfg(test)]
            captured,
        })
    }
}

impl<D> Call<D> {
    /// Admits a typed read, guard or change feed that selects every place of a table (`every`): only a call bound to
    /// the database's writer epoch reads, guards or follows every place. [`Call::bound_scope`] checks the bound epoch
    /// is current before the call is served, and a submit bound to an epoch other than its writer's is refused
    /// `Fenced`; anyone else is refused `Unauthorized`.
    fn admit_every_place(&self, every: bool) -> Outcome<()> {
        if every && self.writer_epoch.is_none() {
            return Err(Reason::Unauthorized(proto::Empty {}));
        }
        Ok(())
    }
}

impl<D: Serves> Call<D> {
    pub(crate) fn database_id(&self) -> DatabaseId { DatabaseId(self.attachment().database_id()) }

    /// The database the call is bound to.
    pub(crate) fn database(&self) -> &D { &self.database }

    /// The session attachment the call drives.
    fn attachment(&self) -> &Attachment { self.database.serving() }

    /// Checks the current scope and reader authority (writer epoch lease and capability or configured credentials).
    pub(crate) async fn bound_scope(&self) -> Outcome<()> {
        if let Some(epoch) = self.writer_epoch {
            self.attachment()
                .adapter_scope(epoch, self.principal.capability().map(|cap| cap.pool().as_str()))
                .await
                .map_err(|error| refusal_of(&error))?;
        }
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
    /// Every query answered over its table read whole at one admitted cut, the head or an exact position within the
    /// history window, with the plaintext view of the read as its delivery fence. The lineage's erase ledgers apply
    /// as they do to every read. Unchecked: a read is served only through [`ReadCall::checked_read`].
    async fn read(&self, request: ReadRequest) -> Outcome<AdapterRead> {
        use rtdb_session::feeds::AdapterReadEvidence;

        let database = self.database_id();
        let queries = request.queries.iter().map(typed_wire::query).collect::<Result<Vec<_>, _>>()
            .map_err(|_| Reason::InvalidPredicate(proto::Empty {}))?;
        let tables = queries.iter().map(|query| query.predicate.table.table_ref()).collect::<Vec<_>>();
        self.admit_every_place(queries.iter().any(|query| query.predicate.every_place()))?;
        let read_evidence = match rtdb_cell_api::protocol::read_seal_kind(&request) {
            Some(proto::SealKind::Exact) => AdapterReadEvidence::Exact,
            Some(proto::SealKind::Covering) => AdapterReadEvidence::Digest,
            None => AdapterReadEvidence::None,
        };
        let read = match request.min_cut {
            Some(position) => {
                let wait = Duration::from_millis(u64::from(request.wait_millis)).min(verbs::MAX_READ_WAIT);
                let min_cut = MinCut { position, until: self.monotonic.now().saturating_add(wait) };
                self.attachment().adapter_read_at_least(queries, min_cut, read_evidence, &self.cancellation).await
            }
            None => self.attachment().adapter_read(queries, request.at, read_evidence, &self.cancellation).await,
        };
        let (read, view) = read.map_err(|error| read_cut_refusal(database, request.at, &error))?;
        let position = read.cut.basis.position();
        let cut = proto::Cut {
            database_id: database.to_wire(),
            position,
            time_micros: (position > 0).then_some(read.cut.system_time.0),
        };
        let answers = read.answers.iter().map(answer_to_wire).collect::<Result<Vec<_>, _>>()
            .map_err(|_| Reason::Unavailable(proto::Empty {}))?;
        let evidence = match read_evidence {
            AdapterReadEvidence::Exact => {
                let seal = if position == 0 { None } else { Some(sealed_exactly(read.exact_seal, &cut)?) };
                Some(cut_evidence(read.frame_digest, seal))
            }
            AdapterReadEvidence::Digest => Some(cut_evidence(read.frame_digest, tip_evidence(self.attachment(), &self.cancellation).await)),
            AdapterReadEvidence::None => None,
        };
        let preparation = request.preparation_estimate.then(|| preparation(&tables, &read.work));
        let mut defined = std::collections::BTreeSet::new();
        let definitions = read.answers.iter()
            .filter(|answer| defined.insert(answer.def.table.clone()))
            .map(|answer| typed_wire::definition_to_wire(&answer.def))
            .collect();
        let page = proto::ReadPage {
            cut: Some(cut),
            answers,
            complete: true,
            evidence,
            preparation,
            register_version: read.register.version(),
            register_digest: bytes::Bytes::copy_from_slice(&read.register.digest()),
            definitions,
        };
        let chunks: ReadStream = Box::pin(futures::stream::iter([Ok(page)]));
        Ok(AdapterRead { chunks, delivery: view })
    }

    /// The read's pages, checked against the call's scope before the read and, for each captured page, again after
    /// its snapshot: a page whose scope a successor fenced or a suspension narrowed after its capture is refused, never
    /// delivered.
    pub(crate) async fn checked_read(self: Arc<Self>, request: ReadRequest) -> Outcome<AdapterRead> {
        let reading = self;
        reading.bound_scope().await?;
        let read = match reading.read(request).await {
            Ok(read) => read,
            Err(reason) => {
                reading.bound_scope().await?;
                return Err(reason);
            }
        };
        let chunks = read.chunks.then(move |chunk| {
            let reading = Arc::clone(&reading);
            async move {
                let snapshot = reading.monotonic.now();
                reading.bound_scope_after_snapshot(snapshot).await?;
                chunk
            }
        });
        Ok(AdapterRead { chunks: Box::pin(chunks), delivery: read.delivery })
    }

    /// The row changes after the feed's position of each table its interests read, read at the head under the
    /// table's definition there, matched through the feed's interest index and paged by batch, or the marker of the
    /// restore the position sits in.
    async fn poll_changes(&self, request: FeedRead<'_>) -> Outcome<RowChangeResponse> {
        let database = self.database_id();
        self.admit_every_place(request.interests.any_every_place())?;
        // The service admits no label-scoped principal to the adapter today; its scope filters the feed should it be.
        let scope = self.principal.labels_on("").scope().cloned();
        let read = TypedChangesRead {
            interests: request.interests, after: request.after, through: None, limit_groups: request.open.limit_groups,
        };
        let source = AttachedChanges { attachment: self.attachment(), database, cancellation: &self.cancellation };
        let polled = project_typed_changes(&source, database, scope, read).await?;
        #[cfg(test)]
        if let Some(pause) = &self.captured {
            pause.hold().await;
        }
        let RowChangeResponse::Page(mut page) = polled else { return Ok(polled) };
        if request.open.require_seal_evidence {
            let incomplete = || Reason::IncompleteHistory(proto::Empty {});
            let through = page.through.clone().ok_or_else(incomplete)?;
            page.sealed = match request.open.seal_evidence() {
                proto::SealKind::Covering => tip_evidence(self.attachment(), &self.cancellation).await,
                proto::SealKind::Exact => Some(self.exact_evidence(&through).await?),
            };
        }
        Ok(RowChangeResponse::Page(page))
    }

    /// The Exact seal of the batch holding `cut`, or a refusal naming the cut.
    async fn exact_evidence(&self, cut: &proto::Cut) -> Outcome<proto::SealEvidence> {
        let exact = self.attachment().adapter_exact_seal(cut.position, &self.cancellation).await.map_err(|error| {
            if error.is(&Kind::NotFound(NotFoundKind::CutUnsealable)) { unsealable_cut(cut.clone()) } else { refusal_of(&error) }
        })?;
        sealed_exactly(exact, cut)
    }
}

/// The typed change feed of the database a read call is bound to: the ports of `verbs::change_feed`. The service binds
/// a feed only to the catalog attachment where the database's writer applies, so its head advances with each commit.
impl ReadCall {
    /// One authorized snapshot of the feed, checking the call's scope before the read and again after the snapshot it
    /// answers from.
    pub(crate) async fn change_page(&self, request: FeedRead<'_>) -> Outcome<RowChangeResponse> {
        self.bound_scope().await?;
        let page = self.poll_changes(request).await;
        let snapshot = self.monotonic.now();
        self.bound_scope_after_snapshot(snapshot).await?;
        page
    }

    /// Observes an applied position strictly above `observed`, including one reached before this call.
    pub(crate) async fn wait_for_changes(&self, observed: u64) -> Outcome<()> {
        let waited = self.attachment()
            .adapter_wait_applied(observed, &self.cancellation).await.map_err(|error| refusal_of(&error));
        self.bound_scope().await?;
        waited
    }
}

#[async_trait::async_trait]
impl ChangeFeedPort for ReadCall {
    async fn admit(&self, selection: &typed_wire::Selection) -> Outcome<()> {
        self.admit_every_place(selection.every_place())?;
        self.attachment().adapter_definition(&selection.table, &self.cancellation).await
            .map(|_| ())
            .map_err(|error| read_cut_refusal(self.database_id(), None, &error))
    }

    async fn page(&self, read: FeedRead<'_>) -> Outcome<RowChangeResponse> { self.change_page(read).await }

    async fn advanced(&self, observed: u64) -> Outcome<()> { self.wait_for_changes(observed).await }
}

/// The attached database's head, as the typed change projection reads it.
struct AttachedChanges<'a> {
    attachment: &'a Attachment,
    database: DatabaseId,
    cancellation: &'a CancellationToken,
}

#[async_trait::async_trait]
impl TypedChangeSource for AttachedChanges<'_> {
    async fn definition(&self, table: &rtdb_tx::typed::model::TableName) -> Outcome<rtdb_tx::typed::model::Defined> {
        self.attachment.adapter_definition(table, self.cancellation).await
            .map_err(|error| read_cut_refusal(self.database, None, &error))
    }

    async fn touches(&self, request: rtdb_session::feeds::AdapterChangesRequest) -> Outcome<rtdb_session::feeds::AdapterChanges> {
        self.attachment.adapter_changes(request, self.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

impl WriteCall {
    /// The adapter's lifecycle verbs: only a catalog write call obtains them.
    fn lifecycle(&self) -> AdapterLifecyclePort<'_> { self.database.adapter_lifecycle() }

    /// The writer the submit session binds at admission: its log and writer epoch.
    pub(crate) async fn bind_writer(&self) -> Outcome<WriterBinding> {
        let database = self.database_id();
        let writer = self.attachment()
            .adapter_writer(&self.cancellation).await.map_err(|error| refusal_of(&error))?;
        Ok(WriterBinding { database, db_log: writer.db_log, epoch: WriterEpoch(writer.epoch) })
    }

    /// One submission, resolved as one adapter operation in the database's ordered transaction pipeline under the
    /// authenticated principal, refused `Fenced` once `writer`'s epoch no longer holds the writer epoch. A typed submit
    /// carries erases by unit, so only a catalog write call submits.
    async fn submit_bound(&self, writer: WriterBinding, request: SubmitRequest, wire_bytes: usize) -> Outcome<SubmitResult> {
        let submit = lower_data_submit(&writer, &request, wire_bytes).map_err(|error| match error {
            DataSubmitError::RequiresOrderedControl => Reason::Unsupported(proto::refusal::Unsupported { feature: "ordered-control".into() }),
            DataSubmitError::EnvelopeExceeded => Reason::AppendEnvelopeExceeded(proto::Empty {}),
            DataSubmitError::Malformed(_) => Reason::IncompleteHistory(proto::Empty {}),
        })?;
        self.admit_every_place(submit.all_guards().any(|guard| guard.predicate().every_place()))?;
        let principal = match self.principal.user_id() {
            Some(user) => rtdb_tx::adapter_request::principal_digest(user),
            None => self.principal.receipt_namespace().into_bytes(),
        };
        let kind = request.seal_evidence();
        let seal = match kind {
            proto::SealKind::Covering => rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly,
            proto::SealKind::Exact => rtdb_tx::adapter_request::SubmitSeal::Exact,
        };
        let (receipt, exact) = self.attachment()
            .adapter_submit(writer.epoch.0, principal, submit, seal, submit_grant(&self.principal), &self.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        match receipt_submit(writer.database, &receipt)? {
            SubmitResult::Applied(applied) => {
                let cut = applied.cut.clone().ok_or(Reason::Unavailable(proto::Empty {}))?;
                let (sealed, frame) = match kind {
                    proto::SealKind::Covering => (tip_evidence(self.attachment(), &self.cancellation).await, None),
                    proto::SealKind::Exact => {
                        let (sealed, frame) = frame_sealed_exactly(exact, &cut)?;
                        (Some(sealed), Some(frame))
                    }
                };
                Ok(SubmitResult::Applied(proto::Applied { sealed, frame, ..applied }))
            }
            answered => Ok(answered),
        }
    }

    /// The erasure id names the batch that recorded the erase, and the lifecycle port reads whether its erase job
    /// covered it.
    async fn erase_status_bound(&self, request: proto::EraseStatusRequest) -> Outcome<EraseStatus> {
        let invalid = || Reason::InvalidRequest(proto::Empty {});
        let erasure: [u8; 16] = request.erasure.as_ref().try_into().map_err(|_| invalid())?;
        let (position, _) = rtdb_tx::adapter_request::erasure_of(erasure).ok_or_else(invalid)?;
        let state = self.lifecycle()
            .erase_status(position.0, &self.cancellation).await
            .map_err(|error| match error.category() {
                rtdb_value::error::AnomalyCategory::NotFound => Reason::NoDecision(proto::Empty {}),
                _ => refusal_of(&error),
            })?;
        let cut = |erased: rtdb_value::coord::TimedCut| proto::Cut {
            database_id: request.database_id.clone(),
            position: erased.basis.position(),
            time_micros: Some(erased.system_time.0),
        };
        Ok(match state {
            rtdb_cell::ErasureState::Pending { erased, target, erase_by } => {
                EraseStatus::Pending { erased: cut(erased), target_micros: target.0, erase_by_micros: erase_by.0 }
            }
            rtdb_cell::ErasureState::Purged { erased, observed, target, erase_by, evidence } => {
                let mut receipt = purge_receipt(request.erasure.clone(), cut(erased), observed, target, erase_by, evidence);
                self.seal_receipt(&mut receipt)?;
                EraseStatus::Purged(receipt)
            }
        })
    }

    /// Seals `receipt` with the pool signer of the capability the call was admitted under, as row-due tickets are
    /// attested. A call under a configured principal, whose deployment has no pool signer, is answered unsealed; a
    /// capability call whose pool signer is not open here is refused Unavailable, to retry.
    fn seal_receipt(&self, receipt: &mut proto::PurgeReceipt) -> Outcome<()> {
        let Some(capability) = self.principal.capability() else { return Ok(()) };
        let signer = capability.pool_signer().ok_or(Reason::Unavailable(proto::Empty {}))?;
        rtdb_cell_api::purge_seal::seal(receipt, capability.cell().as_str(), capability.pool().as_str(), &signer)
            .map_err(|error| refusal_of(&error))
    }

    /// The departing epoch flushes and publishes its head, fences its segment and stops appending, so a submission
    /// still bound to it refuses `Fenced`. The reply names the departing writer's key and the successor's epoch, the
    /// head version the claim's seal installs. With `successor`, the deployment places that claim before the reply:
    /// the adapter client never chooses placement. The handoff stands whatever the claim's fate: a database whose
    /// successor never claims is woken again by the deployment's own timers.
    async fn handoff_bound(&self, request: HandoffRequest, successor: Option<&HandToSuccessor>) -> Outcome<(WriterEpoch, proto::Handoff)> {
        let handed = self.attachment()
            .adapter_handoff(request.from_epoch, &self.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        let next = handed.version.checked_add(1).ok_or(Reason::EpochExhausted(proto::Empty {}))?;
        if let Some(successor) = successor {
            successor.handed_off(self.database_id().0, handed.version, handed.last_writer).await;
        }
        Ok((WriterEpoch(handed.epoch), proto::Handoff {
            cut: Some(proto::Cut {
                database_id: request.database_id.clone(),
                position: handed.cut.basis.position(),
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
    pub(crate) async fn erase_status(&self, request: proto::EraseStatusRequest) -> Outcome<EraseStatus> {
        self.bound_scope().await?;
        self.erase_status_bound(request).await
    }

    /// One submission of the call's submit session, bound to `writer`.
    pub(crate) async fn submit(&self, writer: WriterBinding, request: SubmitRequest, wire_bytes: usize) -> Outcome<SubmitResult> {
        self.bound_scope().await?;
        self.submit_bound(writer, request, wire_bytes).await
    }

    /// The writer handoff, and the deployment's placement of the successor's claim, if it places one.
    pub(crate) async fn handoff(&self, request: HandoffRequest, successor: Option<&HandToSuccessor>) -> Outcome<(WriterEpoch, proto::Handoff)> {
        self.bound_scope().await?;
        self.handoff_bound(request, successor).await
    }

    /// The feed hold: a history pin from the cursor's batch until the hold's `until`, named by the authenticated
    /// principal and the client's hold id, so that a retry names the same pin.
    pub(crate) async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        self.bound_scope().await?;
        let name = feed_pin_name(&self.principal, request.client_id);
        let recorded = self.lifecycle()
            .hold_feed(name, request.after.0, request.until, &self.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        Ok(proto::Cut {
            database_id: request.database.to_wire(),
            position: recorded.basis.position(),
            time_micros: Some(recorded.system_time.0),
        })
    }

    /// Releases the caller's hold. An absent hold succeeds.
    pub(crate) async fn unhold(&self, hold_id: u64) -> Outcome<()> {
        self.bound_scope().await?;
        let name = feed_pin_name(&self.principal, hold_id);
        self.lifecycle().release_pin(name, &self.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

fn refusal_of(error: &Anomaly) -> Reason {
    anomaly_refusal(error).unwrap_or(Reason::Unavailable(proto::Empty {}))
}

/// The grant a granted submit carries to its writer decision: a capability's expiry, with erase rights iff it grants
/// [`Right::Write`], the right that admits the adapter's erasure verbs. A suspended database admits a granted
/// erase-only submit only under a grant that erases. Configured access carries no grant.
fn submit_grant(principal: &Principal) -> Option<rtdb_tx::adapter_request::SubmitGrant> {
    principal.capability().map(|cap| rtdb_tx::adapter_request::SubmitGrant {
        expiry: rtdb_value::timestamp::Timestamp(cap.expires_at().as_micros()),
        erases: cap.rights().contains(Right::Write),
    })
}


fn feed_pin_name(principal: &Principal, hold_id: u64) -> String {
    let mut name = Sha256::new();
    name.update(b"rtdb.adapter.v1.hold\0");
    match principal.user_id() {
        Some(user) => name.update(user.as_bytes()),
        None => name.update(principal.receipt_namespace().as_bytes()),
    }
    name.update(b"\0");
    name.update(hold_id.to_be_bytes());
    name.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

/// One query's answer on the wire: its rows as one Arrow stream under the table's definition, each with its origin
/// and, ranked, its score.
fn answer_to_wire(answer: &TypedAnswer) -> Result<proto::Answer, Status> {
    use proto::answer::{Answer as Wire, Groups, Rows};
    use rtdb_tx::typed::query::Answer;

    let extra = |origin: &AdapterOrigin, score| typed_rows::ReadExtra { origin: origin.position, origin_database: origin.database, score };
    let wire = match &answer.answer {
        Answer::Rows { rows, resume } => {
            let (rows, extras): (Vec<_>, Vec<_>) = rows.iter().map(|(row, origin)| (row.clone(), extra(origin, None))).unzip();
            Wire::Rows(Rows {
                arrow_ipc: typed_rows::encode(&answer.def, &rows, Some(&extras))?,
                resume: resume.as_ref().map(typed_wire::keyset_to_wire),
            })
        }
        Answer::Count(count) => Wire::Count(*count),
        Answer::Groups(groups) => Wire::Groups(Groups { groups: groups.iter().map(typed_wire::group_to_wire).collect() }),
        Answer::Ranked(ranked) => {
            let (rows, extras): (Vec<_>, Vec<_>) =
                ranked.iter().map(|((row, origin), score)| (row.clone(), extra(origin, Some(score.0)))).unzip();
            Wire::Ranked(Rows { arrow_ipc: typed_rows::encode(&answer.def, &rows, Some(&extras))?, resume: None })
        }
    };
    Ok(proto::Answer { answer: Some(wire) })
}

/// The physical work of a read: what its seeks at the queried places decoded, exactly. A read seeks only the places its
/// queries name, so no figure counts a row at another place, and each query may return at most the versions its seeks
/// decoded. Both the scan and the ordered figure are that seek: no read scans a table whole.
fn preparation(queried: &[rtdb_value::id::TableRef], work: &BTreeMap<rtdb_value::id::TableRef, AdapterWork>) -> proto::PhysicalReadEstimate {
    use proto::{physical_read_estimate::{Compared, Estimate}, work_bound::Bound};

    let unavailable = proto::PhysicalReadEstimate { estimate: Some(Estimate::Unavailable(proto::Empty {})) };
    let pages = work.values().fold(0u64, |total, work| total.saturating_add(work.ordered_pages));
    let decoded = work.values().fold(0u64, |total, work| total.saturating_add(work.ordered_versions));
    let mut rows = 0u64;
    for table in queried {
        let Some(work) = work.get(table) else { return unavailable };
        rows = rows.saturating_add(work.ordered_versions);
    }
    let bound = |bound| Some(proto::WorkBound { bound: Some(bound) });
    let stored = |none_stored: bool| if none_stored { bound(Bound::Exact(0)) } else { bound(Bound::Unknown(proto::Empty {})) };
    let memory = rtdb_session::feeds::ADAPTER_READ_BYTES;
    let retained = |versions: u64| bound(if versions == 0 { Bound::Exact(0) } else { Bound::UpperBound(memory) });
    let sought = proto::PhysicalWork {
        blocks: bound(Bound::Exact(pages)),
        versions: bound(Bound::Exact(decoded)),
        object_requests: stored(pages == 0),
        object_bytes: stored(pages == 0),
        local_bytes: stored(pages == 0),
        peer_bytes: stored(pages == 0),
        decoded_bytes: stored(decoded == 0),
        retained_bytes: retained(decoded),
    };
    let compared = Compared { scan: Some(sought.clone()), ordered: Some(sought), row_upper_bound: rows, memory_bytes: memory };
    proto::PhysicalReadEstimate { estimate: Some(Estimate::Compared(compared)) }
}

/// The frame identity of a cut: its frame's digest, or genesis at position zero, with the writer's seal of a tip at or
/// above it.
fn cut_evidence(frame_digest: Option<[u8; 32]>, sealed: Option<proto::SealEvidence>) -> proto::ReadCutEvidence {
    use proto::read_cut_evidence::{Anchor, Record};
    let anchor = match frame_digest {
        Some(digest) => Anchor::Record(Record { frame_digest: bytes::Bytes::copy_from_slice(&digest) }),
        None => Anchor::Genesis(proto::Empty {}),
    };
    proto::ReadCutEvidence { anchor: Some(anchor), sealed }
}

/// The writer's seal of its committed tip, taken after the reply's cut was decided, so its batch end is at or above
/// that cut. None where the attachment does not write the database or could not seal its tip: a covering seal is the
/// writer's to give, and its absence refuses nothing.
async fn tip_evidence(attachment: &Attachment, cancellation: &CancellationToken) -> Option<proto::SealEvidence> {
    let tip = attachment.adapter_tip_seal(cancellation).await.ok()??;
    Some(rtdb_cell_api::protocol::seal_evidence::seal_evidence(&tip.genesis, tip.seal.as_ref(), proto::SealKind::Covering))
}

fn unsealable_cut(cut: proto::Cut) -> Reason {
    Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut) })
}

fn read_cut_refusal(database: DatabaseId, at: Option<u64>, error: &Anomaly) -> Reason {
    let cut = |position| proto::Cut { database_id: database.to_wire(), position, time_micros: None };
    match (&error.kind, at) {
        (Kind::NotFound(NotFoundKind::CutRetired), Some(position)) => Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut(position)) }),
        (Kind::NotFound(NotFoundKind::CutUnsealable), _) => at.or_else(|| error.context.get("position").and_then(|value| value.as_u64()))
            .map_or_else(|| refusal_of(error), |position| unsealable_cut(cut(position))),
        _ => refusal_of(error),
    }
}

/// The receipt of a purged erase, from the evidence its erase job recorded, unsealed: [`WriteCall::seal_receipt`] seals it.
pub(crate) fn purge_receipt(
    erasure: bytes::Bytes, erased: proto::Cut, observed: rtdb_value::timestamp::Timestamp, target: rtdb_value::timestamp::Timestamp,
    erase_by: rtdb_value::timestamp::Timestamp,
    evidence: rtdb_cell::PurgeEvidence,
) -> proto::PurgeReceipt {
    use proto::surface_purge::Status;
    let surfaces = evidence.surfaces.into_iter().map(|line| proto::SurfacePurge {
        surface: match line.surface {
            rtdb_cell::StoreSurface::Pages => proto::PurgeSurface::Pages,
            rtdb_cell::StoreSurface::Log => proto::PurgeSurface::Log,
            rtdb_cell::StoreSurface::Objects => proto::PurgeSurface::Objects,
            rtdb_cell::StoreSurface::Backups => proto::PurgeSurface::Backups,
            rtdb_cell::StoreSurface::Derived => proto::PurgeSurface::Derived,
        } as i32,
        status: Some(match line.state {
            rtdb_cell::SurfaceState::Pending => Status::Pending(proto::Empty {}),
            rtdb_cell::SurfaceState::Deleted => Status::Deleted(proto::Empty {}),
            rtdb_cell::SurfaceState::Punctured => Status::Punctured(proto::Empty {}),
        }),
        deleted_count: line.deleted,
        punctured_count: line.punctured,
        digest: bytes::Bytes::copy_from_slice(&line.digest),
        settled_micros: line.settled.map(|at| at.0),
    }).collect();
    proto::PurgeReceipt {
        erasure,
        erased: Some(erased),
        purged_micros: observed.0,
        target_micros: target.0,
        deadline_micros: erase_by.0,
        surfaces,
        key_posture: bytes::Bytes::copy_from_slice(&evidence.key_posture),
        databases: evidence.databases.iter().map(|id| bytes::Bytes::copy_from_slice(id.as_bytes())).collect(),
        held: evidence.held.unwrap_or(0),
        audit: bytes::Bytes::copy_from_slice(&evidence.audit),
        seal: bytes::Bytes::new(),
    }
}


#[cfg(test)]
mod tests {
    use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport};
    use rtdb_budget::memory::MemoryBudget;

    use super::*;

    struct NoHttp;

    #[async_trait::async_trait]
    impl HttpTransport for NoHttp {
        async fn request(&self, _: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
            Err(Anomaly::from_code(rtdb_value::error::Code::new("test/http", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "Unexpected HTTP request"))
        }
    }

    async fn call(writer_epoch: Option<u64>) -> Call<()> {
        let auth = Authenticator::open(
            AuthConfig::default(), MemoryBudget::new(1 << 20), rtdb_effects::system::wall(), Arc::new(NoHttp),
        ).await.unwrap();
        Call::unbound(
            rtdb_effects::system::monotonic(), rtdb_effects::system::wall(), auth.authenticate_trusted("client").unwrap(),
            CancellationToken::new(), writer_epoch,
        )
    }

    #[tokio::test]
    async fn only_a_call_bound_to_the_writer_epoch_reads_guards_or_follows_every_place() {
        let bound = call(Some(1)).await;
        assert!(bound.admit_every_place(true).is_ok());
        let unbound = call(None).await;
        assert!(matches!(unbound.admit_every_place(true), Err(Reason::Unauthorized(_))));
        assert!(unbound.admit_every_place(false).is_ok(), "named places need no writer epoch");
        let every = proto::Selection { table: Some(proto::Table { schema: "public".into(), name: "rows".into() }), ..Default::default() };
        let follows_every_place = |selection: &proto::Selection| typed_wire::selection(selection).unwrap().every_place();
        assert!(follows_every_place(&every));
        assert!(!follows_every_place(&proto::Selection { places: vec![bytes::Bytes::from_static(b"home")], ..every.clone() }));
        assert!(!follows_every_place(&proto::Selection { families: vec![bytes::Bytes::from_static(b"tenant")], ..every }));
    }

    /// The scope races of a data call over a real placed database: a page captured before a successor fences its
    /// writer epoch, or before a suspension narrows its writer, is checked again after its snapshot and refused.
    mod races {
        use std::time::Duration;

        use prost::Message as _;
        use rtdb_cell_api::protocol::proto::refusal::WriterEpochStale;
        use rtdb_cell::registers::Registers;
        use rtdb_value::timestamp::Timestamp;
        use uuid::Uuid;

        use super::*;
        use crate::test_support::{placed_cell::PlacedCell, suspension};

        const TENANT: DatabaseId = DatabaseId([17; 16]);
        const DATABASE: Uuid = Uuid::from_bytes(TENANT.0);

        /// The cell's writer of `DATABASE` at node 1, reading its suspension records from `registers`, and its epoch.
        async fn writer(cell: &PlacedCell, registers: &Registers) -> (Arc<Attachment>, u64) {
            cell.create(DATABASE).await;
            let logs = cell.logs().with_storage(cell.storage().reattached(|ports| {
                ports.row_deadline_store = Some(registers.shared().objects().clone());
                ports.census_fence_reader = Some(Arc::new(registers.control_records()));
            }));
            let handle = rtdb_cell::database_handle::DatabaseHandle::open(logs.writer(DATABASE, 1).await.unwrap());
            let writer = Arc::new(Attachment::new(handle, Arc::clone(&cell.memory)));
            let epoch = writer.local_writer_epoch().await.unwrap();
            (writer, epoch)
        }

        /// A read call bound to `writer`'s database at the writer epoch `epoch`.
        async fn reading(writer: &Arc<Attachment>, epoch: u64) -> Arc<ReadCall> {
            Arc::new(call(Some(epoch)).await.bind(Reading::Reader(Arc::clone(writer)), Right::Read).unwrap())
        }

        fn table() -> proto::Table {
            proto::Table { schema: "public".into(), name: "rows".into() }
        }

        /// Defines the typed table `public.rows` through the writer's own typed submit.
        async fn define(writer: &Attachment) {
            let cancellation = CancellationToken::new();
            let bound = writer.adapter_writer(&cancellation).await.unwrap();
            let binding = WriterBinding { database: TENANT, db_log: bound.db_log, epoch: WriterEpoch(bound.epoch) };
            let request = SubmitRequest {
                database_id: TENANT.to_wire(),
                retry_key: vec![3; 16].into(),
                mutations: vec![proto::Mutation {
                    op: Some(proto::mutation::Op::Define(proto::TableDef { table: Some(table()), ..Default::default() })),
                }],
                ..Default::default()
            };
            let submit = lower_data_submit(&binding, &request, request.encoded_len()).unwrap();
            writer.adapter_submit(bound.epoch, [0; 32], submit, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None, &cancellation)
                .await.unwrap();
        }

        fn read() -> ReadRequest {
            ReadRequest { database_id: Some(TENANT.to_wire()), ..Default::default() }
        }

        /// A typed read: one count query over `public.rows`.
        fn typed_read() -> ReadRequest {
            let count = proto::Query {
                predicate: Some(proto::Predicate { table: Some(table()), places: vec![bytes::Bytes::from_static(b"public")], ..Default::default() }),
                shape: Some(proto::query::Shape::Count(proto::Empty {})),
            };
            ReadRequest { queries: vec![count], ..read() }
        }

        fn typed_changes() -> proto::ChangesOpen {
            proto::ChangesOpen { database_id: TENANT.to_wire(), ..Default::default() }
        }

        /// One interest in every place of `public.rows`, which only a call bound to the writer epoch follows.
        fn rows_interest() -> rtdb_cell_api::protocol::interests::InterestIndex {
            rtdb_cell_api::protocol::interests::InterestIndex::of(&[proto::Interest {
                id: 1,
                selection: Some(proto::Selection { table: Some(table()), ..Default::default() }),
            }]).unwrap()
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

        #[test]
        fn a_successor_fencing_before_the_final_scope_check_refuses_the_captured_read() {
            let det = deterministic();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let registers = Registers::in_memory();
                let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
                let (writer, epoch) = writer(&cell, &registers).await;
                define(&writer).await;
                writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
                let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
                let read = reading(&writer, epoch).await.checked_read(typed_read()).await.unwrap();
                monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
                let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
                let successor_epoch = log.head().await.unwrap().version.0;
                let mut chunks = read.chunks;
                let delivered = chunks.next().await.expect("the captured page is answered");
                assert!(matches!(&delivered, Err(reason) if fenced_by(reason, successor_epoch)), "{:?}", delivered.err());
                drop(successor);
            });
        }

        #[test]
        fn a_read_valid_at_its_final_scope_check_hands_off_after_a_successor_fence() {
            let det = deterministic();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let registers = Registers::in_memory();
                let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
                let (writer, epoch) = writer(&cell, &registers).await;
                define(&writer).await;
                writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
                let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
                let read = reading(&writer, epoch).await.checked_read(typed_read()).await.unwrap();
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
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch) = writer(&cell, &registers).await;
            let read = reading(&writer, epoch).await.checked_read(read()).await.unwrap();
            let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
            let successor_epoch = cell.logs().head(DATABASE).await.unwrap().version.0;
            assert!(successor_epoch > epoch);
            suspension::resume(&registers, writer.maintenance(), DATABASE, epoch, successor_epoch).await;
            let mut chunks = read.chunks;
            let delivered = chunks.next().await.expect("the captured page is answered");
            assert!(matches!(delivered, Err(Reason::Suspended(_))), "{:?}", delivered.err());
            drop(successor);
        }

        #[tokio::test]
        async fn a_suspend_after_a_scoped_read_captures_its_page_refuses_delivery() {
            let registers = Registers::in_memory();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch) = writer(&cell, &registers).await;
            define(&writer).await;
            let read = reading(&writer, epoch).await.checked_read(typed_read()).await.unwrap();
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            suspension::suspend(&registers, writer.maintenance(), DATABASE, epoch).await;
            let mut chunks = read.chunks;
            let delivered = chunks.next().await.expect("the captured page is answered");
            assert!(matches!(delivered, Err(Reason::Suspended(_))), "{:?}", delivered.err());
        }

        /// A typed change page read of `writer`'s database at the writer epoch `epoch`, held at `pause` once its page
        /// is captured.
        async fn paused_poll(writer: &Arc<Attachment>, epoch: u64, pause: &Arc<Pause>) -> tokio::task::JoinHandle<Outcome<RowChangeResponse>> {
            let call = call(Some(epoch)).await.paused_after_capture(Arc::clone(pause));
            let call = call.bind(Reading::Reader(Arc::clone(writer)), Right::Read).unwrap();
            tokio::spawn(async move {
                let (interests, open) = (rows_interest(), typed_changes());
                call.change_page(FeedRead { interests: &interests, after: 0, open: &open }).await
            })
        }

        #[tokio::test]
        async fn a_suspend_during_a_scoped_typed_change_poll_delivers_no_page() {
            let registers = Registers::in_memory();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch) = writer(&cell, &registers).await;
            define(&writer).await;
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            pause.ready.notified().await;
            writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
            suspension::suspend(&registers, writer.maintenance(), DATABASE, epoch).await;
            pause.release.notify_one();
            let polled = pending.await.unwrap();
            assert!(matches!(polled, Err(Reason::Suspended(_))), "{:?}", polled.err());
        }

        #[test]
        fn a_successor_fencing_after_a_captured_typed_change_page_refuses_it() {
            let det = deterministic();
            let monotonic = Arc::clone(det.effects().monotonic());
            det.block_on(async move {
                let registers = Registers::in_memory();
                let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
                let (writer, epoch) = writer(&cell, &registers).await;
                define(&writer).await;
                writer.maintenance().set_history_window(Duration::from_secs(60)).await.unwrap();
                let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), DATABASE);
                let pause = Arc::new(Pause::default());
                let pending = paused_poll(&writer, epoch, &pause).await;
                pause.ready.notified().await;
                monotonic.sleep(Duration::from_millis(log.limits.quiet_ms())).await;
                let successor = suspension::successor(&cell, DATABASE, 2, epoch).await;
                let successor_epoch = log.head().await.unwrap().version.0;
                pause.release.notify_one();
                let polled = pending.await.unwrap();
                assert!(matches!(&polled, Err(reason) if fenced_by(reason, successor_epoch)), "{:?}", polled.err());
                drop(successor);
            });
        }

        /// A pool read of a database another node writes is served from its follower at an admitted cut at or above
        /// the min cut it must see; a min cut the follower has not applied is refused, never answered below it.
        #[tokio::test]
        async fn a_followed_read_answers_at_its_min_cut_and_refuses_a_cut_its_follower_has_not_applied() {
            let registers = Registers::in_memory();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, _) = writer(&cell, &registers).await;
            define(&writer).await;
            let defined = writer.handle().current_head().await.unwrap().cut().basis.position();
            let followed = rtdb_cell::database_handle::DatabaseHandle::follow(cell.reader(DATABASE).await).await.unwrap();
            let follower = Arc::new(Attachment::new(followed, Arc::clone(&cell.memory)));
            let reading = Arc::new(call(None).await.bind(Reading::Reader(follower), Right::Read).unwrap());

            let at_least = ReadRequest { min_cut: Some(defined), wait_millis: 10_000, ..typed_read() };
            let mut chunks = Arc::clone(&reading).checked_read(at_least).await.unwrap().chunks;
            let page = chunks.next().await.expect("the follower answers").unwrap();
            let answered = page.cut.unwrap().position;
            assert!(answered >= defined, "answered at {answered}, below the min cut {defined}");

            let ahead = ReadRequest { min_cut: Some(answered + 1), wait_millis: 0, ..typed_read() };
            let refused = Arc::clone(&reading).checked_read(ahead).await.err();
            assert!(matches!(refused, Some(Reason::Unavailable(_))), "a follower behind the min cut refuses, to be retried");
        }

        #[tokio::test]
        async fn a_typed_change_page_valid_at_its_final_scope_check_is_delivered() {
            let registers = Registers::in_memory();
            let cell = PlacedCell::new(Arc::new(|| Timestamp(10)));
            let (writer, epoch) = writer(&cell, &registers).await;
            define(&writer).await;
            let pause = Arc::new(Pause::default());
            let pending = paused_poll(&writer, epoch, &pause).await;
            pause.ready.notified().await;
            pause.release.notify_one();
            let polled = pending.await.unwrap();
            assert!(matches!(polled, Ok(RowChangeResponse::Page(_))), "{:?}", polled.err());
        }
    }

    #[test]
    fn a_purge_receipt_carries_every_surface_its_bounds_and_the_family_root_first() {
        use rtdb_cell::{PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState};
        use rtdb_value::timestamp::Timestamp;
        let (root, child) = (uuid::Uuid::from_bytes([1; 16]), uuid::Uuid::from_bytes([2; 16]));
        let line = |surface: StoreSurface, state: SurfaceState, deleted: u64, punctured: u64| {
            let settled = (state != SurfaceState::Pending).then_some(Timestamp(650));
            SurfaceLine { surface, state, deleted, punctured, digest: [surface as u8; 32], settled }
        };
        let evidence = PurgeEvidence {
            surfaces: vec![
                line(StoreSurface::Pages, SurfaceState::Deleted, 3, 0),
                line(StoreSurface::Log, SurfaceState::Punctured, 0, 2),
                line(StoreSurface::Objects, SurfaceState::Pending, 0, 4),
                line(StoreSurface::Backups, SurfaceState::Pending, 2, 0),
                line(StoreSurface::Derived, SurfaceState::Deleted, 1, 0),
            ],
            key_posture: [5; 32],
            databases: vec![root, child],
            held: None,
            audit: [6; 32],
        };
        let erased = proto::Cut { database_id: bytes::Bytes::copy_from_slice(root.as_bytes()), position: 10, time_micros: Some(51) };
        let receipt = purge_receipt(bytes::Bytes::from_static(&[0; 16]), erased.clone(), Timestamp(900), Timestamp(700), Timestamp(800), evidence);
        assert_eq!((receipt.erased, receipt.purged_micros, receipt.target_micros, receipt.deadline_micros), (Some(erased), 900, 700, 800));
        let surfaces: Vec<_> = receipt.surfaces.iter().map(|line| line.surface).collect();
        assert_eq!(surfaces, [proto::PurgeSurface::Pages, proto::PurgeSurface::Log, proto::PurgeSurface::Objects,
            proto::PurgeSurface::Backups, proto::PurgeSurface::Derived].map(|surface| surface as i32));
        assert!(receipt.surfaces.iter().all(|line| line.digest.len() == 32));
        let settled: Vec<_> = receipt.surfaces.iter().map(|line| line.settled_micros).collect();
        assert_eq!(settled, [Some(650), Some(650), None, None, Some(650)], "a pending surface has not settled");
        assert_eq!(receipt.surfaces[3].deleted_count, 2, "the backups line counts the pins the erase reached");
        assert!(matches!(receipt.surfaces[0].status, Some(proto::surface_purge::Status::Deleted(_))));
        assert!(matches!(receipt.surfaces[1].status, Some(proto::surface_purge::Status::Punctured(_))));
        assert!(matches!(receipt.surfaces[2].status, Some(proto::surface_purge::Status::Pending(_))));
        assert_eq!((receipt.surfaces[0].deleted_count, receipt.surfaces[2].punctured_count), (3, 4));
        assert_eq!(receipt.databases, vec![bytes::Bytes::copy_from_slice(root.as_bytes()), bytes::Bytes::copy_from_slice(child.as_bytes())]);
        assert_eq!((receipt.key_posture.len(), receipt.audit.len(), receipt.held), (32, 32, 0));
        assert!(receipt.seal.is_empty(), "the receipt is sealed by the writer call, under its pool signer");
    }
}
