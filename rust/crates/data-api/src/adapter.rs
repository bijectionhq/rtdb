use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::Deref;
use std::sync::Arc;

use arrow_flight::FlightData;
use futures::StreamExt;
use prost::Message;
use rtdb_cell_api::{AdapterHeadsRoute, AdapterLifecycleRoute};
use rtdb_cell_api::adapter::{TypedChangeSource, TypedChangesRead, project_typed_changes, sealed_exactly};
use rtdb_cell_api::protocol::{
    ChangePoll, ChangesBackend, DataSubmitError, DatabaseId, EraseBackend, EraseStatus, FeedHoldRequest, HandoffBackend, HoldBackend, Outcome, ReadStream, RefusalEffect,
    RowChangeResponse, SubmitBackend, SubmitResult, Verb, WatchRequest, WatchSubscription, WriterBinding, anomaly_refusal, heads_exchange,
    lifecycle_exchange, lower_data_submit, watch_bytes_refusal, watch_memory, watch_session_exchange, watch_subscription_refusal,
    proto::{self, ChangesRequest, HandoffRequest, ReadRequest, SubmitRequest, refusal::Reason},
    receipt_submit, typed_rows, typed_wire,
    status::{
        cancelled_status, forbidden_status, invalid_request_status,
        status_from_anomaly, status_from_external, status_from_refusal, unauthorized_status,
        unsupported_status,
    },
};
use rtdb_value::coord::WriterEpoch;
use sha2::{Digest, Sha256};
use rtdb_auth::{Coverage, Principal, Right, TrustRootLookup};
use rtdb_effects::WallClock;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};
use rtdb_cell::AdapterLifecycle;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_session::{Adapter, AdapterAttachment, AdapterLifecycleAttachment};
use rtdb_session::feeds::{AdapterOrigin, AdapterWork, TypedAnswer};
use rtdb_session::feeds::AdapterReadDelivery;
use rtdb_value::error::Anomaly;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};

use rtdb_native_api::flight::{exchange::{ExchangeCall, ExchangeOutput as Output, FlightExchange, WATCH_SESSION_HEADER}, wire};

type Call<D> = Box<dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>>;

use rtdb_session::admission::origin::RequestOrigin;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriterPurpose {
    Serving,
    Erasure,
}

#[async_trait::async_trait]
pub trait AdapterIngress: Debug + Send + Sync {
    fn pool(&self) -> &str;

    async fn reader(&self, name: &str, principal: &Principal) -> rtdb_value::error::Result<Arc<dyn AdapterAttachment>>;

    async fn writer(&self, name: &str, principal: &Principal, origin: RequestOrigin, purpose: WriterPurpose) -> rtdb_value::error::Result<WriterTarget>;
}

pub enum WriterTarget {
    Local { catalog: String, hold: Box<dyn Send + Sync> },
    Peer(Box<dyn rtdb_cell::peer::Transport>),
}

/// The cell-plane adapter commands still served as Flight DoExchange commands: lifecycle, the cell directory reads and
/// the watch session. `rtdb.data.v1` is the gRPC service [`crate::DataService`].
#[derive(Debug, Default)]
pub struct AdapterServer {
    pub lifecycle: Option<Arc<dyn AdapterLifecycleRoute>>,
    pub heads: Option<Arc<dyn AdapterHeadsRoute>>,
    pub trust_roots: Option<Arc<dyn TrustRootLookup>>,
    pub ingress: Option<Arc<dyn AdapterIngress>>,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> FlightExchange<D, Principal, DeliveryGrant, DeliveryCutoff> for AdapterServer {
    fn enabled(&self) -> bool {
        self.heads.is_some() || self.lifecycle.is_some()
    }

    fn authenticates_each_request(&self) -> bool { self.ingress.is_some() }

    fn admission_status(&self, error: Status) -> Status {
        status_from_external(error, RefusalEffect::NotApplied)
    }

    async fn exchange(
        &self, call: Call<D>, request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let writer_epoch = wire::writer_epoch_header(request.metadata())
            .map_err(|error| call.error(status_from_external(error, RefusalEffect::NotApplied)))?;
        let (metadata, _, requests) = request.into_parts();
        self.adapter_exchange(call, writer_epoch, metadata, requests).await
    }
}

#[async_trait::async_trait]
pub trait AdapterRoute<D: AdapterAttachment>: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterReadCall<D>) -> DatabaseId {
        call.database_id()
    }

    async fn read(&self, call: &AdapterReadCall<D>, request: ReadRequest) -> Outcome<AdapterRead>;
}

/// The read route over the attachment's own database: every query answered over its table read whole at one admitted
/// cut, the head or an exact position within the history window, with the plaintext view of the read as its delivery
/// fence. The lineage's erase ledgers apply as they do to every read.
#[derive(Debug)]
pub struct NodeRead;

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterRoute<D> for NodeRead {
    async fn read(&self, call: &AdapterReadCall<D>, request: ReadRequest) -> Outcome<AdapterRead> {
        use rtdb_session::feeds::AdapterReadEvidence;

        let database = call.database_id();
        let queries = request.queries.iter().map(typed_wire::query).collect::<Result<Vec<_>, _>>()
            .map_err(|_| Reason::InvalidPredicate(proto::Empty {}))?;
        let tables = queries.iter().map(|query| query.predicate.table.table_ref()).collect::<Vec<_>>();
        call.admit_every_place(queries.iter().any(|query| query.predicate.every_place()))?;
        let read_evidence = match rtdb_cell_api::protocol::read_seal_kind(&request) {
            Some(proto::SealKind::Exact) => AdapterReadEvidence::Exact,
            Some(proto::SealKind::Covering) => AdapterReadEvidence::Digest,
            None => AdapterReadEvidence::None,
        };
        let (read, view) = call.adapter()
            .adapter_read(queries, request.at, read_evidence, &call.cancellation).await
            .map_err(|error| read_cut_refusal(database, request.at, &error))?;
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
            AdapterReadEvidence::Digest => Some(cut_evidence(read.frame_digest, tip_evidence(call.adapter(), &call.cancellation).await)),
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
async fn tip_evidence(adapter: &dyn Adapter, cancellation: &CancellationToken) -> Option<proto::SealEvidence> {
    let tip = adapter.adapter_tip_seal(cancellation).await.ok()??;
    Some(rtdb_cell_api::protocol::seal_evidence::seal_evidence(&tip.genesis, tip.seal.as_ref(), proto::SealKind::Covering))
}

fn unsealable_cut(cut: proto::Cut) -> Reason {
    Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut) })
}

fn read_cut_refusal(database: DatabaseId, at: Option<u64>, error: &Anomaly) -> Reason {
    let cut = |position| proto::Cut { database_id: database.to_wire(), position, time_micros: None };
    match (error.code.as_str(), at) {
        (rtdb_value::error::CUT_RETIRED, Some(position)) => Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut(position)) }),
        (rtdb_value::error::CUT_UNSEALABLE, _) => at.or_else(|| error.context.get("position").and_then(|value| value.as_u64()))
            .map_or_else(|| refusal_of(error), |position| unsealable_cut(cut(position))),
        (rtdb_session::feeds::UNKNOWN_TABLE, _) => Reason::UnknownTable(proto::Empty {}),
        (rtdb_session::feeds::INVALID_PREDICATE, _) => Reason::InvalidPredicate(proto::Empty {}),
        _ => refusal_of(error),
    }
}

/// The Exact seal of the batch holding `cut`, or a refusal naming the cut.
async fn exact_evidence<D: AdapterAttachment>(call: &AdapterReadCall<D>, cut: &proto::Cut) -> Outcome<proto::SealEvidence> {
    let exact = call.adapter().adapter_exact_seal(cut.position, &call.cancellation).await.map_err(|error| {
        if error.code == rtdb_value::error::CUT_UNSEALABLE { unsealable_cut(cut.clone()) } else { refusal_of(&error) }
    })?;
    sealed_exactly(exact, cut)
}

/// The status of an erase a typed submit recorded, on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterEraseRoute<D: AdapterAttachment>: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterWriteCall<D>) -> DatabaseId {
        call.database_id()
    }

    async fn erase_status(&self, call: &AdapterWriteCall<D>, request: proto::EraseStatusRequest) -> Outcome<EraseStatus>;
}

/// The erase status over the attachment's own database: the erasure id names the batch that recorded the erase, and
/// `AdapterLifecycle::erase_status` reads whether its erase job covered it.
#[derive(Debug)]
pub struct NodeErase;

#[async_trait::async_trait]
impl<D: AdapterLifecycleAttachment> AdapterEraseRoute<D> for NodeErase {
    async fn erase_status(&self, call: &AdapterWriteCall<D>, request: proto::EraseStatusRequest) -> Outcome<EraseStatus> {
        let invalid = || Reason::InvalidRequest(proto::Empty {});
        let erasure: [u8; 16] = request.erasure.as_ref().try_into().map_err(|_| invalid())?;
        let (position, _) = rtdb_tx::adapter_request::erasure_of(erasure).ok_or_else(invalid)?;
        let state = call.lifecycle()
            .erase_status(position.0, &call.cancellation).await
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
                seal_receipt(call, &mut receipt)?;
                EraseStatus::Purged(receipt)
            }
        })
    }
}

/// Seals `receipt` with the pool signer of the capability `call` was admitted under, as row-due tickets are attested.
/// A call under a configured principal, whose deployment has no pool signer, is answered unsealed; a capability call
/// whose pool signer is not open here is refused Unavailable, to retry.
fn seal_receipt<D>(call: &AdapterWriteCall<D>, receipt: &mut proto::PurgeReceipt) -> Outcome<()> {
    let Some(capability) = call.principal.capability() else { return Ok(()) };
    let signer = capability.pool_signer().ok_or(Reason::Unavailable(proto::Empty {}))?;
    rtdb_cell_api::purge_seal::seal(receipt, capability.cell().as_str(), capability.pool().as_str(), &signer)
        .map_err(|error| refusal_of(&error))
}

/// The receipt of a purged erase, from the evidence its erase job recorded, unsealed: [`seal_receipt`] seals it.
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

/// The adapter's feed hold on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterHoldRoute<D: AdapterAttachment>: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterWriteCall<D>) -> DatabaseId {
        call.database_id()
    }

    async fn hold(&self, call: &AdapterWriteCall<D>, request: FeedHoldRequest) -> Outcome<proto::Cut>;

    async fn unhold(&self, call: &AdapterWriteCall<D>, hold_id: u64) -> Outcome<()>;
}

/// The feed hold over the attachment's own database: a history pin from the cursor's batch until the hold's `until`,
/// named by the authenticated principal and the client's hold id, so that a retry names the same pin.
#[derive(Debug)]
pub struct NodeHold;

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

#[async_trait::async_trait]
impl<D: AdapterLifecycleAttachment> AdapterHoldRoute<D> for NodeHold {
    async fn hold(&self, call: &AdapterWriteCall<D>, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        let name = feed_pin_name(&call.principal, request.client_id);
        let recorded = call.lifecycle()
            .hold_feed(name, request.after.0, request.until, &call.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        Ok(proto::Cut {
            database_id: request.database.to_wire(),
            position: recorded.basis.position(),
            time_micros: Some(recorded.system_time.0),
        })
    }

    async fn unhold(&self, call: &AdapterWriteCall<D>, hold_id: u64) -> Outcome<()> {
        let name = feed_pin_name(&call.principal, hold_id);
        call.lifecycle().release_pin(name, &call.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

pub(crate) struct AdmittedHold<D: AdapterAttachment> {
    pub(crate) call: AdapterWriteCall<D>,
    pub(crate) route: Arc<dyn AdapterHoldRoute<D>>,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> HoldBackend for AdmittedHold<D> {
    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        self.call.bound_scope().await?;
        self.route.hold(&self.call, request).await
    }

    async fn unhold(&self, hold_id: u64) -> Outcome<()> {
        self.call.bound_scope().await?;
        self.route.unhold(&self.call, hold_id).await
    }
}

pub(crate) struct AdmittedErase<D: AdapterAttachment> {
    pub(crate) call: AdapterWriteCall<D>,
    pub(crate) route: Arc<dyn AdapterEraseRoute<D>>,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> EraseBackend for AdmittedErase<D> {
    async fn erase_status(&self, request: proto::EraseStatusRequest) -> Outcome<EraseStatus> {
        self.call.bound_scope().await?;
        self.route.erase_status(&self.call, request).await
    }
}

#[async_trait::async_trait]
pub trait AdapterSubmitRoute<D: AdapterAttachment>: Debug + Send + Sync {
    async fn bind_writer(&self, call: &AdapterWriteCall<D>) -> Outcome<WriterBinding>;

    async fn submit(
        &self,
        call: &AdapterWriteCall<D>,
        writer: WriterBinding,
        request: SubmitRequest,
        wire_bytes: usize,
    ) -> Outcome<SubmitResult>;
}

/// The submit route over the attachment's own database: the writer binds its log and writer epoch at
/// admission, and each submission resolves as one adapter operation in its ordered transaction pipeline, under the
/// authenticated principal, refusing `Fenced` once that epoch no longer holds the writer epoch.
///
/// A typed submit carries erases by unit, so the route serves only an attachment with the lifecycle role, the catalog
/// attachment that serves adapter erases: an attachment without that role has no submit route at all.
///
/// ```
/// fn submit_route<D: rtdb_session::AdapterLifecycleAttachment>() -> std::sync::Arc<dyn rtdb_data_api::AdapterSubmitRoute<D>> {
///     std::sync::Arc::new(rtdb_data_api::NodeSubmit)
/// }
/// ```
///
/// ```compile_fail
/// fn submit_route<D: rtdb_session::AdapterAttachment>() -> std::sync::Arc<dyn rtdb_data_api::AdapterSubmitRoute<D>> {
///     std::sync::Arc::new(rtdb_data_api::NodeSubmit)
/// }
/// ```
#[derive(Debug)]
pub struct NodeSubmit;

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

#[async_trait::async_trait]
impl<D: AdapterLifecycleAttachment> AdapterSubmitRoute<D> for NodeSubmit {
    async fn bind_writer(&self, call: &AdapterWriteCall<D>) -> Outcome<WriterBinding> {
        let database = call.database_id();
        let writer = call.adapter()
            .adapter_writer(&call.cancellation).await.map_err(|error| refusal_of(&error))?;
        Ok(WriterBinding { database, db_log: writer.db_log, epoch: WriterEpoch(writer.epoch) })
    }

    async fn submit(&self, call: &AdapterWriteCall<D>, writer: WriterBinding, request: SubmitRequest, wire_bytes: usize) -> Outcome<SubmitResult> {
        let submit = lower_data_submit(&writer, &request, wire_bytes).map_err(|error| match error {
            DataSubmitError::RequiresOrderedControl => Reason::Unsupported(proto::refusal::Unsupported { feature: "ordered-control".into() }),
            DataSubmitError::EnvelopeExceeded => Reason::AppendEnvelopeExceeded(proto::Empty {}),
            DataSubmitError::Malformed(_) => Reason::IncompleteHistory(proto::Empty {}),
        })?;
        call.admit_every_place(submit.all_guards().any(|guard| guard.predicate().every_place()))?;
        let principal = match call.principal.user_id() {
            Some(user) => rtdb_tx::adapter_request::principal_digest(user),
            None => call.principal.receipt_namespace().into_bytes(),
        };
        let kind = request.seal_evidence();
        let seal = match kind {
            proto::SealKind::Covering => rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly,
            proto::SealKind::Exact => rtdb_tx::adapter_request::SubmitSeal::Exact,
        };
        let (receipt, exact) = call.adapter()
            .adapter_submit(writer.epoch.0, principal, submit, seal, submit_grant(&call.principal), &call.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        match receipt_submit(writer.database, &receipt)? {
            SubmitResult::Applied(applied) => {
                let cut = applied.cut.clone().ok_or(Reason::Unavailable(proto::Empty {}))?;
                let sealed = match kind {
                    proto::SealKind::Covering => tip_evidence(call.adapter(), &call.cancellation).await,
                    proto::SealKind::Exact => Some(sealed_exactly(exact, &cut)?),
                };
                Ok(SubmitResult::Applied(proto::Applied { sealed, ..applied }))
            }
            answered => Ok(answered),
        }
    }
}

/// The adapter's writer handoff on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterHandoffRoute<D: AdapterAttachment>: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterWriteCall<D>) -> DatabaseId {
        call.database_id()
    }

    async fn handoff(&self, call: &AdapterWriteCall<D>, request: HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)>;
}

/// What a handoff on this node left for the successor's claim: the head version the departing writer's seat stood at,
/// which the claim's seal expects, and the departing writer's key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HandedOff {
    pub database: DatabaseId,
    pub version: u64,
    pub last_writer: [u8; 32],
}

/// Places the successor's claim once a handoff on this node has fenced and withdrawn its writer. The adapter client
/// never chooses placement; the deployment does, here. The handoff stands whatever the claim's fate: a database whose
/// successor never claims is woken again by the deployment's own timers.
#[async_trait::async_trait]
pub trait AdapterHandoffHook: Debug + Send + Sync {
    async fn handed_off(&self, handed: HandedOff);
}

#[async_trait::async_trait]
impl AdapterHandoffHook for rtdb_cell::handoff::HandToSuccessor {
    async fn handed_off(&self, handed: HandedOff) {
        self.handed_off(handed.database.0, handed.version, handed.last_writer).await;
    }
}

/// The handoff route over the attachment's own database: the departing epoch flushes and publishes its head, fences its
/// segment and stops appending, so a submission still bound to it refuses `Fenced`. The reply names the departing
/// writer's key and the successor's epoch, the head version the claim's seal installs. With a hook
/// ([`NodeHandoff::with_adapter_handoff`]) the deployment places that claim before the reply.
#[derive(Debug, Default)]
pub struct NodeHandoff {
    hook: Option<Arc<dyn AdapterHandoffHook>>,
}

impl NodeHandoff {
    pub fn with_adapter_handoff(mut self, hook: Arc<dyn AdapterHandoffHook>) -> Self {
        self.hook = Some(hook);
        self
    }
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterHandoffRoute<D> for NodeHandoff {
    async fn handoff(&self, call: &AdapterWriteCall<D>, request: HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)> {
        let handed = call.adapter()
            .adapter_handoff(request.from_epoch, &call.cancellation).await
            .map_err(|error| refusal_of(&error))?;
        let successor = handed.version.checked_add(1).ok_or(Reason::EpochExhausted(proto::Empty {}))?;
        if let Some(hook) = &self.hook {
            let database = AdapterHandoffRoute::<D>::database_id(self, call);
            hook.handed_off(HandedOff { database, version: handed.version, last_writer: handed.last_writer }).await;
        }
        Ok((WriterEpoch(handed.epoch), proto::Handoff {
            cut: Some(proto::Cut {
                database_id: request.database_id.clone(),
                position: handed.cut.basis.position(),
                time_micros: (handed.cut.basis.position() > 0).then_some(handed.cut.system_time.0),
            }),
            epoch: successor,
            last_writer: Some(bytes::Bytes::copy_from_slice(&handed.last_writer)),
        }))
    }
}

/// The change feed on one admitted database route.
#[async_trait::async_trait]
pub trait AdapterChangesRoute<D: AdapterAttachment>: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterReadCall<D>) -> DatabaseId {
        call.database_id()
    }

    async fn changes(&self, call: &AdapterReadCall<D>, request: &ChangesRequest, wait: Wait) -> Outcome<ChangePoll>;

    async fn wait_for_changes(&self, call: &AdapterReadCall<D>, request: &ChangesRequest, observed: u64) -> Outcome<()>;
}

/// The typed change feed over the attachment's own database: each selected table's row changes after the cursor, read
/// at the head under the table's definition there, matched against each selection's places and filter, and paged by
/// batch, or the marker of the restore the cursor sits in.
#[derive(Debug)]
pub struct NodeChanges;

/// The attached database's head, as the typed change projection reads it.
struct AttachedChanges<'a> {
    adapter: &'a dyn Adapter,
    database: DatabaseId,
    cancellation: &'a CancellationToken,
}

#[async_trait::async_trait]
impl TypedChangeSource for AttachedChanges<'_> {
    async fn definition(&self, table: &rtdb_tx::typed::model::TableName) -> Outcome<rtdb_tx::typed::model::Defined> {
        self.adapter.adapter_definition(table, self.cancellation).await
            .map_err(|error| read_cut_refusal(self.database, None, &error))
    }

    async fn touches(&self, request: rtdb_session::feeds::AdapterChangesRequest) -> Outcome<rtdb_session::feeds::AdapterChanges> {
        self.adapter.adapter_changes(request, self.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

async fn poll_adapter_changes(
    adapter: &dyn Adapter,
    database: DatabaseId,
    principal: &Principal,
    request: &ChangesRequest,
    wait: Wait,
    cancellation: &CancellationToken,
) -> Outcome<ChangePoll> {
    // The service admits no label-scoped principal to the adapter today; its scope filters the feed should it be.
    let scope = principal.labels_on("").scope().cloned();
    let read = TypedChangesRead {
        selections: &request.selections, after: request.after, through: request.through, limit_groups: request.limit_groups,
    };
    project_typed_changes(&AttachedChanges { adapter, database, cancellation }, database, scope, read, wait).await
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterChangesRoute<D> for NodeChanges {
    async fn changes(&self, call: &AdapterReadCall<D>, request: &ChangesRequest, wait: Wait) -> Outcome<ChangePoll> {
        let database = call.database_id();
        call.admit_every_place(request.selections.iter().any(typed_wire::selects_every_place))?;
        let polled = poll_adapter_changes(call.adapter(), database, &call.principal, request, wait, &call.cancellation).await?;
        let mut page = match polled {
            Poll::Ready(RowChangeResponse::Page(page)) => page,
            other => return Ok(other),
        };
        if request.require_seal_evidence {
            let incomplete = || Reason::IncompleteHistory(proto::Empty {});
            let through = page.through.clone().ok_or_else(incomplete)?;
            page.sealed = match request.seal_evidence() {
                proto::SealKind::Covering => tip_evidence(call.adapter(), &call.cancellation).await,
                proto::SealKind::Exact => Some(exact_evidence(call, &through).await?),
            };
        }
        Ok(Poll::Ready(RowChangeResponse::Page(page)))
    }

    async fn wait_for_changes(&self, call: &AdapterReadCall<D>, _: &ChangesRequest, observed: u64) -> Outcome<()> {
        call.adapter()
            .adapter_wait_applied(observed, &call.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

pub(crate) struct AdmittedChanges<D: AdapterAttachment> {
    pub(crate) call: AdapterReadCall<D>,
    pub(crate) route: Arc<dyn AdapterChangesRoute<D>>,
    /// A pool member answers no subscribing poll.
    pub(crate) pool: bool,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> ChangesBackend for AdmittedChanges<D> {
    fn monotonic(&self) -> &dyn rtdb_effects::Monotonic { self.call.monotonic.as_ref() }

    async fn changes(&self, request: &ChangesRequest, wait: Wait) -> Outcome<ChangePoll> {
        if self.pool && request.wait_millis != 0 {
            return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "subscribe".into() }));
        }
        self.call.bound_scope().await?;
        let page = self.route.changes(&self.call, request, wait).await;
        let snapshot = self.call.monotonic.now();
        self.call.bound_scope_after_snapshot(snapshot).await?;
        page
    }

    async fn wait_for_changes(&self, request: &ChangesRequest, observed: u64) -> Outcome<()> {
        let waited = self.route.wait_for_changes(&self.call, request, observed).await;
        self.call.bound_scope().await?;
        waited
    }
}

pub(crate) struct AdmittedHandoff<D: AdapterAttachment> {
    pub(crate) call: AdapterWriteCall<D>,
    pub(crate) route: Arc<dyn AdapterHandoffRoute<D>>,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> HandoffBackend for AdmittedHandoff<D> {
    async fn handoff(&self, request: HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)> {
        self.call.bound_scope().await?;
        self.route.handoff(&self.call, request).await
    }
}

pub(crate) struct AdmittedSubmit<D: AdapterAttachment> {
    pub(crate) call: AdapterWriteCall<D>,
    pub(crate) route: Arc<dyn AdapterSubmitRoute<D>>,
    pub(crate) binding: Outcome<WriterBinding>,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> SubmitBackend for AdmittedSubmit<D> {
    fn bind_writer(&self) -> Outcome<WriterBinding> {
        self.binding.clone()
    }

    async fn submit(
        &self,
        writer: WriterBinding,
        request: SubmitRequest,
        wire_bytes: usize,
    ) -> Outcome<SubmitResult> {
        self.call.bound_scope().await?;
        self.route.submit(&self.call, writer, request, wire_bytes).await
    }
}

pub type AdapterReadCall<D> = AdapterCall<ReadAttachment<D>>;
pub type AdapterWriteCall<D> = AdapterCall<Arc<D>>;

pub struct AdapterCall<A> {
    pub(crate) monotonic: Arc<dyn rtdb_effects::Monotonic>,
    wall: Arc<dyn WallClock>,
    database: A,
    pub principal: Arc<Principal>,
    pub cancellation: CancellationToken,
    /// The writer epoch the call is bound to; `None` for a call under the database's own
    /// authority.
    pub writer_epoch: Option<u64>,
}

pub enum ReadAttachment<D> {
    Catalog(Arc<D>),
    Reader(Arc<dyn AdapterAttachment>),
}

impl<D> Clone for ReadAttachment<D> {
    fn clone(&self) -> Self {
        match self {
            Self::Catalog(database) => Self::Catalog(Arc::clone(database)),
            Self::Reader(database) => Self::Reader(Arc::clone(database)),
        }
    }
}

impl<D: AdapterAttachment> Deref for ReadAttachment<D> {
    type Target = dyn AdapterAttachment;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Catalog(database) => database.as_ref(),
            Self::Reader(database) => database.as_ref(),
        }
    }
}

impl<D> ReadAttachment<D> {
    /// The catalog attachment a read runs on, which each delivered reply re-checks; a pool reader has none.
    pub(crate) fn catalog(&self) -> Option<&Arc<D>> {
        match self {
            Self::Catalog(database) => Some(database),
            Self::Reader(_) => None,
        }
    }
}

impl<D: AdapterLifecycleAttachment> AdapterWriteCall<D> {
    fn lifecycle(&self) -> &dyn AdapterLifecycle { self.database.lifecycle() }
}

impl AdapterCall<()> {
    /// A call not yet bound to a database.
    pub(crate) fn unbound(
        monotonic: Arc<dyn rtdb_effects::Monotonic>, wall: Arc<dyn WallClock>, principal: Arc<Principal>,
        cancellation: CancellationToken, writer_epoch: Option<u64>,
    ) -> Self {
        Self { monotonic, wall, database: (), principal, cancellation, writer_epoch }
    }

    pub(crate) fn bind<A>(self, database: A, needed: Right) -> rtdb_value::error::Result<AdapterCall<A>>
    where
        A: Deref,
        A::Target: AdapterAttachment,
    {
        let Self { monotonic, wall, database: (), principal, cancellation, writer_epoch } = self;
        if let Some(capability) = principal.capability() {
            let now = wall.now();
            capability.check(now)?;
            if !capability.rights().contains(needed) {
                return Err(Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Forbidden,
                    "rtdb.auth/capability",
                    "The capability does not grant the required right",
                ));
            }
            // A feed-key interval binds to the database the request names: its birth feed key must lie inside it.
            let covered = match capability.coverage() {
                Coverage::Pool => true,
                Coverage::Database { id, .. } => *id == database.database_id(),
                Coverage::KeyRanges { ranges } => {
                    database.feed_key().is_some_and(|key| ranges.iter().any(|range| range.contains(key)))
                }
            };
            if !covered {
                return Err(Anomaly::new(
                    rtdb_value::error::AnomalyCategory::Forbidden,
                    "rtdb.auth/capability",
                    "The capability does not cover this database",
                ));
            }
        }
        Ok(AdapterCall { monotonic, wall, database, principal, cancellation, writer_epoch })
    }
}

impl<A> AdapterCall<A>
where
    A: Deref + Sync,
    A::Target: AdapterAttachment,
{
    pub fn database_id(&self) -> DatabaseId { DatabaseId(self.database.database_id()) }

    /// The attachment the call is bound to.
    pub(crate) fn attachment(&self) -> &A { &self.database }

    fn adapter(&self) -> &dyn Adapter { self.database.adapter() }

    /// Admits a typed read, guard or change feed that selects every place of a table (`every`): only a call bound to
    /// the database's writer epoch reads, guards or follows every place. [`Self::bound_scope`] checks the bound epoch
    /// is current before the route runs, and a submit bound to an epoch other than its writer's is refused `Fenced`;
    /// anyone else is refused `Unauthorized`.
    fn admit_every_place(&self, every: bool) -> Outcome<()> {
        if every && self.writer_epoch.is_none() {
            return Err(Reason::Unauthorized(proto::Empty {}));
        }
        Ok(())
    }

    /// Checks the current scope and reader authority (writer epoch lease and capability or configured credentials).
    pub(crate) async fn bound_scope(&self) -> Outcome<()> {
        if let Some(epoch) = self.writer_epoch {
            self.adapter()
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

pub struct AdapterRead {
    pub chunks: ReadStream,
    pub delivery: Arc<dyn AdapterReadDelivery>,
}

impl AdapterServer {
    async fn adapter_exchange<D: AdapterAttachment>(
        &self,
        call: Call<D>,
        writer_epoch: Option<u64>,
        metadata: MetadataMap,
        mut requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let first = call.cancellation()
            .run_until_cancelled(requests.message())
            .await
            .ok_or_else(|| call.error(cancelled_status(RefusalEffect::NotApplied)))?
            .map_err(|error| call.error(status_from_external(error, RefusalEffect::NotApplied)))?
            .ok_or_else(|| call.error(invalid_request_status("Missing adapter command frame")))?;
        let verb = first
            .flight_descriptor
            .as_ref()
            .and_then(Verb::from_descriptor);
        let watch_session = verb == Some(Verb::WatchSession);
        if watch_session != metadata.contains_key(WATCH_SESSION_HEADER) {
            return Err(call.error(invalid_request_status("Watch sessions require the watch-session header and command")));
        }
        if watch_session && (writer_epoch.is_some() || !call.origin().proof.is_keyed()) {
            return Err(call.error(forbidden_status("Watch sessions require a TLS client certificate and cannot bind a writer epoch")));
        }
        if call.origin().relayed {
            return Err(call.error(forbidden_status("The peer relay serves only rtdb.data.v1 writer calls")));
        }
        if let Some(capability) = call.principal().capability() {
            match verb {
                Some(Verb::GrantRoots) => {}
                Some(Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::WatchSession | Verb::SealsAfter
                    | Verb::ForkFilterOpening | Verb::ConfirmScopes | Verb::ServingScope | Verb::Heads) => {
                    if !capability.rights().contains(Right::Read) {
                        return Err(call.error(forbidden_status("The capability does not grant read access")));
                    }
                }
                _ => return Err(call.error(forbidden_status("The capability does not admit this adapter command"))),
            }
        }
        if verb.is_some_and(Verb::is_lifecycle) {
            return self.adapter_lifecycle_exchange(call, first, requests).await;
        }
        if watch_session {
            return self.adapter_watch_session(call, first, requests);
        }
        if matches!(verb, Some(Verb::Heads | Verb::RestoreChain | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::SealsAfter | Verb::ForkFilterOpening
            | Verb::GrantRoots | Verb::ServingScope | Verb::ConfirmScopes))
        {
            return self.adapter_heads_exchange(call, writer_epoch, first, requests).await;
        }
        Err(call.error(unsupported_status("adapter.command", "rtdb.data.v1 is served by the gRPC service rtdb.data.v1.Data")))
    }

    async fn adapter_lifecycle_exchange<D: AdapterAttachment>(
        &self,
        call: Call<D>,
        first: FlightData,
        requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let route = self.lifecycle.clone().ok_or_else(|| {
            call.error(unsupported_status("adapter.lifecycle", "Flight operation is not supported"))
        })?;
        let backend = route.bind(call.principal()).ok_or_else(|| {
            call.error(unauthorized_status("The adapter lifecycle requires a named principal"))
        })?;
        let post_effect = if first
            .flight_descriptor
            .as_ref()
            .and_then(Verb::from_descriptor)
            .is_some_and(Verb::is_mutating)
        {
            RefusalEffect::MayHaveApplied
        } else {
            RefusalEffect::NotApplied
        };
        let first = retain_frame(first, call.memory(), 32).map_err(|error| call.error(error))?;
        let memory = call.memory().clone();
        let requests: Output<FlightData> = Box::pin(requests.map(move |frame| {
            let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
            retain_frame(frame, &memory, 32)
        }));
        let mut frames =
            lifecycle_exchange(backend, first, requests).map_err(|error| call.error(error))?;
        let headers = call.response_metadata().map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            while let Some(frame) = next_frame(call.as_ref(), &mut frames, post_effect).await? {
                yield retain_frame_with_effect(frame, call.memory(), 1, post_effect)?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    fn adapter_watch_session<D: AdapterAttachment>(
        &self,
        call: Call<D>,
        first: FlightData,
        requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let route = self.heads.clone().ok_or_else(|| {
            call.error(unsupported_status("adapter.heads", "Flight operation is not supported"))
        })?;
        let headers = call.response_metadata().map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let call: Arc<dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>> = Arc::from(call);
        let memory = watch_memory(call.memory());
        let reply_memory = Arc::clone(&memory);
        let credentials = Arc::clone(&call);
        let mut frames = watch_session_exchange(first, requests, memory, move |request, memory| {
            let route = Arc::clone(&route);
            let credentials = Arc::clone(&credentials);
            async move {
                let chain = request.capability_chain();
                let principal = if chain.is_empty() {
                    Arc::clone(credentials.principal())
                } else {
                    credentials.authenticate_subscription(chain).await
                        .map_err(|error| watch_subscription_refusal(&error))?
                };
                let backend = route.bind(principal, None);
                match request {
                    WatchRequest::Database(request) => {
                        let database_id = request.database_id.clone();
                        let events = backend.subscribe(request, memory).await
                            .map_err(|error| watch_subscription_refusal(&error))?;
                        Ok(WatchSubscription::Database { database_id, events })
                    }
                    WatchRequest::PoolFeed { selection, .. } => {
                        backend.subscribe_feed(selection, memory).await.map(WatchSubscription::PoolFeed)
                    }
                }
            }
        }).map_err(|error| call.error(error))?;
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            while let Some(frame) = next_frame(call.as_ref(), &mut frames, RefusalEffect::NotApplied).await? {
                yield retain_frame(frame, &reply_memory, 1)
                    .map_err(|error| if error.code() == tonic::Code::InvalidArgument {
                        status_from_refusal(
                            proto::Refusal::new(watch_bytes_refusal(), RefusalEffect::NotApplied),
                            "Watch-session reply memory limit reached",
                        )
                    } else { error })?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    async fn adapter_heads_exchange<D: AdapterAttachment>(
        &self,
        call: Call<D>,
        writer_epoch: Option<u64>,
        first: FlightData,
        requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let route = self.heads.clone().ok_or_else(|| {
            call.error(unsupported_status("adapter.heads", "Flight operation is not supported"))
        })?;
        let backend = route.bind(call.principal().clone(), writer_epoch);
        let first = retain_frame(first, call.memory(), 32).map_err(|error| call.error(error))?;
        let memory = call.memory().clone();
        let requests: Output<FlightData> = Box::pin(requests.map(move |frame| {
            let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
            retain_frame(frame, &memory, 32)
        }));
        let mut frames = heads_exchange(backend, first, requests).map_err(|error| call.error(error))?;
        let headers = call.response_metadata().map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            while let Some(frame) = next_frame(call.as_ref(), &mut frames, RefusalEffect::NotApplied).await? {
                yield retain_frame(frame, call.memory(), 1)?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

async fn next_frame<D: AdapterAttachment>(
    call: &dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>,
    frames: &mut Output<FlightData>,
    effect: RefusalEffect,
) -> Result<Option<FlightData>, Status> {
    call.cancellation()
        .run_until_cancelled(frames.next())
        .await
        .ok_or_else(|| cancelled_status(effect))
        .and_then(Option::transpose)
        .map_err(|error| call.error(status_from_external(error, effect)))
}

fn retain_frame(
    frame: FlightData,
    memory: &Arc<MemoryBudget>,
    expansion: usize,
) -> Result<FlightData, Status> {
    retain_frame_with_effect(frame, memory, expansion, RefusalEffect::NotApplied)
}

fn retain_frame_with_effect(
    mut frame: FlightData,
    memory: &Arc<MemoryBudget>,
    expansion: usize,
    effect: RefusalEffect,
) -> Result<FlightData, Status> {
    let bytes = wire::add(
        512,
        wire::mul(frame.encoded_len(), expansion).map_err(|error| status_from_external(error, effect))?,
    )
    .map_err(|error| status_from_external(error, effect))?;
    let reservation = memory.reserve(bytes).map_err(|error| status_from_anomaly(error, effect))?;
    frame.data_header = wire::retain(frame.data_header, reservation.clone());
    frame.data_body = wire::retain(frame.data_body, reservation.clone());
    frame.app_metadata = wire::retain(frame.app_metadata, reservation);
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport};
    use rtdb_session::feeds::{AdapterChanges, AdapterChangesRequest, AdapterReadEvidence, AdapterReader, AdapterRows};

    use super::*;

    struct NoHttp;

    #[async_trait::async_trait]
    impl HttpTransport for NoHttp {
        async fn request(&self, _: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
            Err(Anomaly::fault("test/http", "Unexpected HTTP request"))
        }
    }

    /// A database whose writer scope a test revokes.
    #[derive(Debug, Default)]
    struct Scoped {
        revoked: AtomicBool,
    }

    impl Scoped {
        fn revoke(&self) { self.revoked.store(true, Ordering::SeqCst); }
    }

    #[async_trait::async_trait]
    impl AdapterReader for Scoped {
        async fn adapter_read(
            &self, _: Vec<rtdb_tx::typed::query::Query>, _: Option<u64>, _: AdapterReadEvidence, _: &CancellationToken,
        ) -> rtdb_value::error::Result<(AdapterRows, Arc<dyn AdapterReadDelivery>)> {
            unreachable!()
        }

        async fn adapter_changes(&self, _: AdapterChangesRequest, _: &CancellationToken) -> rtdb_value::error::Result<AdapterChanges> {
            unreachable!()
        }

        async fn adapter_definition(
            &self, _: &rtdb_tx::typed::model::TableName, _: &CancellationToken,
        ) -> rtdb_value::error::Result<rtdb_tx::typed::model::Defined> {
            unreachable!()
        }

        async fn adapter_wait_applied(&self, _: u64, _: &CancellationToken) -> rtdb_value::error::Result<()> {
            unreachable!()
        }
    }

    #[async_trait::async_trait]
    impl Adapter for Scoped {
        async fn adapter_writer(&self, _: &CancellationToken) -> rtdb_value::error::Result<rtdb_tx::adapter_request::AdapterWriter> {
            unreachable!()
        }

        async fn adapter_submit(
            &self, _: u64, _: [u8; 32], _: rtdb_tx::adapter_request::Submit, _: rtdb_tx::adapter_request::SubmitSeal,
            _: Option<rtdb_tx::adapter_request::SubmitGrant>, _: &CancellationToken,
        ) -> rtdb_value::error::Result<(rtdb_tx::adapter_request::AdapterReceipt, Option<rtdb_log::writer_seal::WriterSeal>)> {
            unreachable!()
        }

        async fn adapter_handoff(&self, _: Option<u64>, _: &CancellationToken) -> rtdb_value::error::Result<rtdb_tx::adapter_request::AdapterHandoff> {
            unreachable!()
        }

        async fn adapter_tip_seal(&self, _: &CancellationToken) -> rtdb_value::error::Result<Option<rtdb_log::writer_seal::WriterSeal>> {
            Ok(None)
        }

        async fn adapter_exact_seal(&self, _: u64, _: &CancellationToken) -> rtdb_value::error::Result<Option<rtdb_log::writer_seal::WriterSeal>> {
            Ok(None)
        }

        async fn adapter_scope(&self, _: u64, _: Option<&str>) -> rtdb_value::error::Result<()> {
            if self.revoked.load(Ordering::SeqCst) {
                return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Forbidden, "rtdb.test/revoked", "The writer scope was revoked"));
            }
            Ok(())
        }
    }

    impl AdapterAttachment for Scoped {
        fn database_id(&self) -> [u8; 16] { [9; 16] }
        fn adapter(&self) -> &dyn Adapter { self }
        fn feed_key(&self) -> Option<&[u8]> { Some(&[9; 16]) }
    }

    async fn call<A>(database: A) -> AdapterCall<A> {
        let auth = Authenticator::open(
            AuthConfig::default(), MemoryBudget::new(1 << 20), rtdb_effects::system::wall(), Arc::new(NoHttp),
        ).await.unwrap();
        AdapterCall {
            monotonic: rtdb_effects::system::monotonic(),
            wall: rtdb_effects::system::wall(),
            database,
            principal: auth.authenticate_trusted("client").unwrap(),
            cancellation: CancellationToken::new(),
            writer_epoch: Some(1),
        }
    }

    /// A change route whose page is captured before the reader's authority is revoked.
    #[derive(Debug)]
    struct RevokedAfterSnapshot(Arc<Scoped>);

    #[async_trait::async_trait]
    impl AdapterChangesRoute<Scoped> for RevokedAfterSnapshot {
        async fn changes(&self, _: &AdapterReadCall<Scoped>, request: &ChangesRequest, _: Wait) -> Outcome<ChangePoll> {
            self.0.revoke();
            Ok(Poll::Ready(RowChangeResponse::Page(proto::RowChangePage { after: request.after, ..Default::default() })))
        }

        async fn wait_for_changes(&self, _: &AdapterReadCall<Scoped>, _: &ChangesRequest, _: u64) -> Outcome<()> {
            unreachable!()
        }
    }

    #[tokio::test]
    async fn a_typed_change_page_whose_scope_is_revoked_after_its_snapshot_is_not_delivered() {
        let scoped = Arc::new(Scoped::default());
        let changes = AdmittedChanges {
            call: call(ReadAttachment::Catalog(Arc::clone(&scoped))).await,
            route: Arc::new(RevokedAfterSnapshot(Arc::clone(&scoped))),
            pool: false,
        };
        assert!(changes.changes(&ChangesRequest::default(), Wait::Immediate).await.is_err());
    }

    /// A submit route that counts the submits dispatched to it.
    #[derive(Debug, Default)]
    struct CountedSubmit(AtomicUsize);

    #[async_trait::async_trait]
    impl AdapterSubmitRoute<Scoped> for CountedSubmit {
        async fn bind_writer(&self, _: &AdapterWriteCall<Scoped>) -> Outcome<WriterBinding> {
            unreachable!()
        }

        async fn submit(&self, _: &AdapterWriteCall<Scoped>, _: WriterBinding, _: SubmitRequest, _: usize) -> Outcome<SubmitResult> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(Reason::Unavailable(proto::Empty {}))
        }
    }

    fn erase() -> SubmitRequest {
        SubmitRequest {
            database_id: DatabaseId([9; 16]).to_wire(),
            mutations: vec![proto::Mutation {
                op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                    units: vec![bytes::Bytes::from_static(b"subject")],
                    permit_digest: bytes::Bytes::from_static(&[7; 32]),
                    hold: None,
                })),
            }],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_typed_erase_without_writer_scope_is_refused_before_dispatch() {
        let scoped = Arc::new(Scoped::default());
        let route = Arc::new(CountedSubmit::default());
        let writer = WriterBinding {
            database: DatabaseId([9; 16]),
            db_log: rtdb_budget::kernel::DatabaseId([0; 32]),
            epoch: WriterEpoch(1),
        };
        let submit = AdmittedSubmit { call: call(Arc::clone(&scoped)).await, route: route.clone(), binding: Ok(writer) };
        scoped.revoke();
        assert!(submit.submit(writer, erase(), 0).await.is_err());
        assert_eq!(route.0.load(Ordering::SeqCst), 0);
    }

    /// An erase-status route that counts the requests dispatched to it.
    #[derive(Debug, Default)]
    struct CountedEraseStatus(AtomicUsize);

    #[async_trait::async_trait]
    impl AdapterEraseRoute<Scoped> for CountedEraseStatus {
        async fn erase_status(&self, _: &AdapterWriteCall<Scoped>, _: proto::EraseStatusRequest) -> Outcome<EraseStatus> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(Reason::Unavailable(proto::Empty {}))
        }
    }

    #[tokio::test]
    async fn an_erase_status_without_writer_scope_is_refused_before_dispatch() {
        let scoped = Arc::new(Scoped::default());
        let route = Arc::new(CountedEraseStatus::default());
        let status = AdmittedErase { call: call(Arc::clone(&scoped)).await, route: route.clone() };
        scoped.revoke();
        assert!(status.erase_status(proto::EraseStatusRequest::default()).await.is_err());
        assert_eq!(route.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn only_a_call_bound_to_the_writer_epoch_reads_guards_or_follows_every_place() {
        let bound = call(Arc::new(Scoped::default())).await;
        assert!(bound.admit_every_place(true).is_ok());
        let unbound = AdapterCall { writer_epoch: None, ..call(Arc::new(Scoped::default())).await };
        assert!(matches!(unbound.admit_every_place(true), Err(Reason::Unauthorized(_))));
        assert!(unbound.admit_every_place(false).is_ok(), "named places need no writer epoch");
        let every = proto::Selection::default();
        assert!(typed_wire::selects_every_place(&every));
        assert!(!typed_wire::selects_every_place(&proto::Selection { places: vec![bytes::Bytes::from_static(b"home")], ..every.clone() }));
        assert!(!typed_wire::selects_every_place(&proto::Selection { families: vec![bytes::Bytes::from_static(b"tenant")], ..every }));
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
        assert!(receipt.seal.is_empty(), "the receipt is sealed by the route, under the call's pool signer");
    }
}
