use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow_flight::FlightData;
use futures::StreamExt;
use prost::Message;
use rtdb_cell_api::{AdapterHeadsRoute, AdapterLifecycleRoute};
use rtdb_cell_api::adapter::{cursor_expired, sealed_exactly};
use rtdb_cell_api::protocol::{
    ChangePoll, ChangesBackend, DataSubmitError, DatabaseId, EraseBackend, EraseStatus, FeedHoldRequest, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome, ReadStream, RefusalEffect,
    RowChangeResponse, SubmitBackend, SubmitResult, Verb, WatchRequest, WatchSubscription, WriterBinding, anomaly_refusal, changes_exchange, erase_status_exchange, handoff_exchange, heads_exchange, hold_exchange,
    lifecycle_exchange, lower_data_submit, watch_bytes_refusal, watch_memory, watch_session_exchange, watch_subscription_refusal,
    proto::{self, ChangesRequest, HandoffRequest, ReadRequest, SubmitRequest, refusal::Reason},
    read_exchange, receipt_submit, typed_rows, typed_wire,
    status::{
        cancelled_status, forbidden_status, internal_status, invalid_request_status,
        status_from_anomaly, status_from_external, status_from_refusal, unauthorized_status,
        unavailable_status, unsupported_status,
    },
    submit_exchange,
};
use rtdb_value::coord::WriterEpoch;
use sha2::{Digest, Sha256};
use rtdb_auth::{Coverage, Principal, Right, TrustRootLookup};
use rtdb_effects::WallTime;
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};
use rtdb_cell::AdapterLifecycle;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_session::{Adapter, AdapterAttachment, AdapterLifecycleAttachment};
use rtdb_session::feeds::{AdapterOrigin, AdapterWork, TypedAnswer};
use rtdb_session::{feeds::{AdapterReadDelivery, AdapterReadGrant}};
use rtdb_value::error::Anomaly;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};

use rtdb_native_api::flight::{exchange::{ExchangeCall, ExchangeOutput as Output, FlightExchange, WATCH_SESSION_HEADER}, wire};
use rtdb_native_api::deployment::DeploymentLifecycle;

type Call<D> = Box<dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>>;

pub use rtdb_native_api::flight::exchange::RequestOrigin;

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

pub struct AdapterServer<D: AdapterAttachment> {
    pub read: Option<Arc<dyn AdapterRoute<D>>>,
    pub submit: Option<Arc<dyn AdapterSubmitRoute<D>>>,
    pub handoff: Option<Arc<dyn AdapterHandoffRoute<D>>>,
    pub changes: Option<Arc<dyn AdapterChangesRoute<D>>>,
    pub erase: Option<Arc<dyn AdapterEraseRoute<D>>>,
    pub hold: Option<Arc<dyn AdapterHoldRoute<D>>>,
    pub lifecycle: Option<Arc<dyn AdapterLifecycleRoute>>,
    pub heads: Option<Arc<dyn AdapterHeadsRoute>>,
    pub trust_roots: Option<Arc<dyn TrustRootLookup>>,
    pub ingress: Option<Arc<dyn AdapterIngress>>,
}

impl<D: AdapterAttachment> Default for AdapterServer<D> {
    fn default() -> Self {
        Self {
            read: None,
            submit: None,
            handoff: None,
            changes: None,
            erase: None,
            hold: None,
            lifecycle: None,
            heads: None,
            trust_roots: None,
            ingress: None,
        }
    }
}

impl<D: AdapterAttachment> Debug for AdapterServer<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("AdapterServer")
            .field("read", &self.read)
            .field("submit", &self.submit)
            .field("handoff", &self.handoff)
            .field("changes", &self.changes)
            .field("erase", &self.erase)
            .field("hold", &self.hold)
            .field("lifecycle", &self.lifecycle)
            .field("heads", &self.heads)
            .field("trust_roots", &self.trust_roots)
            .field("ingress", &self.ingress)
            .finish()
    }
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> FlightExchange<D, Principal, DeliveryGrant, DeliveryCutoff> for AdapterServer<D> {
    fn enabled(&self) -> bool {
        self.read.is_some() || self.submit.is_some() || self.erase.is_some() || self.hold.is_some()
            || self.changes.is_some() || self.handoff.is_some() || self.heads.is_some() || self.lifecycle.is_some()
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

/// The physical work of a read: a complete scan of each queried table from its catalog, and what the read's whole-table
/// seeks decoded, exactly. Each query may return every version its table's scan holds.
fn preparation(queried: &[rtdb_value::id::TableRef], work: &BTreeMap<rtdb_value::id::TableRef, AdapterWork>) -> proto::PhysicalReadEstimate {
    use proto::{physical_read_estimate::{Compared, Estimate}, work_bound::Bound};

    let unavailable = proto::PhysicalReadEstimate { estimate: Some(Estimate::Unavailable(proto::Empty {})) };
    let mut tables = Vec::with_capacity(work.len());
    for (table, work) in work {
        let Some(rtdb_session::feeds::AdapterScanWork { files, versions: Some(versions) }) = work.scan else { return unavailable };
        tables.push((table, files, versions, work.ordered_pages, work.ordered_versions));
    }
    let files = tables.iter().map(|(_, files, _, _, _)| files).sum::<u64>();
    let versions = tables.iter().try_fold(0u64, |total, (_, _, versions, _, _)| total.checked_add(*versions));
    let Some(versions) = versions else { return unavailable };
    let pages = tables.iter().fold(0u64, |total, (_, _, _, pages, _)| total.saturating_add(*pages));
    let decoded = tables.iter().fold(0u64, |total, (_, _, _, _, versions)| total.saturating_add(*versions));
    let mut rows = 0u64;
    for table in queried {
        let Some((_, _, scanned, _, _)) = tables.iter().find(|(named, _, _, _, _)| *named == table) else { return unavailable };
        rows = rows.saturating_add(*scanned);
    }
    let bound = |bound| Some(proto::WorkBound { bound: Some(bound) });
    let stored = |none_stored: bool| if none_stored { bound(Bound::Exact(0)) } else { bound(Bound::Unknown(proto::Empty {})) };
    let memory = rtdb_session::feeds::ADAPTER_READ_BYTES;
    let retained = |versions: u64| bound(if versions == 0 { Bound::Exact(0) } else { Bound::UpperBound(memory) });
    let scan = proto::PhysicalWork {
        blocks: bound(if files == 0 { Bound::Exact(0) } else { Bound::LowerBound(files) }),
        versions: bound(Bound::Exact(versions)),
        object_requests: stored(files == 0),
        object_bytes: stored(files == 0),
        local_bytes: stored(files == 0),
        peer_bytes: stored(files == 0),
        decoded_bytes: stored(versions == 0),
        retained_bytes: retained(versions),
    };
    let ordered = proto::PhysicalWork {
        blocks: bound(Bound::Exact(pages)),
        versions: bound(Bound::Exact(decoded)),
        object_requests: stored(pages == 0),
        object_bytes: stored(pages == 0),
        local_bytes: stored(pages == 0),
        peer_bytes: stored(pages == 0),
        decoded_bytes: stored(decoded == 0),
        retained_bytes: retained(decoded),
    };
    let compared = Compared { scan: Some(scan), ordered: Some(ordered), row_upper_bound: rows, memory_bytes: memory };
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
            .map_err(|error| match error.category {
                rtdb_value::error::AnomalyCategory::NotFound => Reason::NoDecision(proto::Empty {}),
                _ => refusal_of(&error),
            })?;
        let cut = |erased: rtdb_value::coord::TimedCut| proto::Cut {
            database_id: request.database_id.clone(),
            position: erased.basis.position(),
            time_micros: Some(erased.system_time.0),
        };
        Ok(match state {
            rtdb_cell::ErasureState::Pending { erased, erase_by } => {
                EraseStatus::Pending { erased: cut(erased), erase_by_micros: erase_by.0 }
            }
            rtdb_cell::ErasureState::Purged { erased, observed } => EraseStatus::Purged(proto::PurgeReceipt {
                erasure: request.erasure.clone(),
                erased: Some(cut(erased)),
                purged_micros: observed.0,
                objects_reaped: 0,
                segments_trimmed: 0,
            }),
        })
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

struct AdmittedHold<D: AdapterAttachment> {
    call: AdapterWriteCall<D>,
    route: Arc<dyn AdapterHoldRoute<D>>,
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

struct AdmittedErase<D: AdapterAttachment> {
    call: AdapterWriteCall<D>,
    route: Arc<dyn AdapterEraseRoute<D>>,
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
#[derive(Debug)]
pub struct NodeSubmit;

fn refusal_of(error: &Anomaly) -> Reason {
    anomaly_refusal(error).unwrap_or(Reason::Unavailable(proto::Empty {}))
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterSubmitRoute<D> for NodeSubmit {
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
            .adapter_submit(writer.epoch.0, principal, submit, seal,
                call.principal.capability().map(|cap| rtdb_value::timestamp::Timestamp(cap.expires_at().as_micros())), &call.cancellation).await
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

/// The groups one change page selects when the request names no smaller limit.
const MAX_CHANGE_GROUPS: usize = 1024;

/// The typed change feed over the attachment's own database: each selected table's row changes after the cursor, read
/// at the head under the table's definition there, matched against each selection's places and filter, and paged by
/// batch, or the marker of the restore the cursor sits in.
#[derive(Debug)]
pub struct NodeChanges;

/// One selected event before its group is encoded.
struct Selected {
    selection: u32,
    table: rtdb_tx::typed::model::TableName,
    place: Vec<u8>,
    id: Vec<u8>,
    event: SelectedEvent,
}

enum SelectedEvent {
    Put(rtdb_tx::typed::model::Row),
    Touched,
    Delete,
    Erased,
}

async fn poll_adapter_changes(
    adapter: &dyn Adapter,
    database: DatabaseId,
    principal: &Principal,
    request: &ChangesRequest,
    wait: Wait,
    cancellation: &CancellationToken,
) -> Outcome<ChangePoll> {
    use rtdb_session::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};

    let selections = request.selections.iter().map(typed_wire::selection).collect::<Result<Vec<_>, _>>()
        .map_err(|_| Reason::InvalidPredicate(proto::Empty {}))?;
    // The service admits no label-scoped principal to the adapter today; its scope filters the feed should it be.
    let scope = principal.labels_on("").scope().cloned();
    let mut tables = BTreeMap::new();
    for selection in &selections {
        if tables.contains_key(&selection.table) { continue; }
        let def = adapter.adapter_definition(&selection.table, cancellation).await
            .map_err(|error| read_cut_refusal(database, None, &error))?;
        tables.insert(selection.table.clone(), def);
    }
    let mut seen = u64::MAX;
    let mut through = u64::MAX;
    let mut read = Vec::with_capacity(tables.len());
    let mut times = BTreeMap::new();
    for name in tables.keys() {
        let changes = adapter.adapter_changes(AdapterChangesRequest {
            table: name.table_ref(), ranges: Vec::new(), after: request.after, through: request.through, scope: scope.clone(),
        }, cancellation).await.map_err(|error| refusal_of(&error))?;
        match changes {
            AdapterChanges::Restored { cap, at, cap_time } => {
                return Ok(Poll::Ready(RowChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) }));
            }
            AdapterChanges::Expired { floor, floor_time, last_restore } => {
                let floor = proto::Cut { database_id: database.to_wire(), position: floor, time_micros: floor_time.map(|time| time.0) };
                return Err(cursor_expired(floor, last_restore));
            }
            AdapterChanges::Touches { seen: table_seen, through: table_through, touches, times: table_times } => {
                seen = seen.min(table_seen);
                through = through.min(table_through);
                times.extend(table_times);
                read.push((name, touches));
            }
        }
    }
    if request.through.is_some_and(|requested| requested > seen) {
        return match wait {
            Wait::BeforeDeadline => Ok(Poll::Pending { observed: seen }),
            Wait::Immediate | Wait::Expired => Err(Reason::Unindexed(proto::Empty {})),
        };
    }
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut groups = BTreeMap::<u64, Vec<Selected>>::new();
    for (name, touches) in read {
        let def = &tables[name];
        for touch in touches {
            if touch.at <= request.after || touch.at > through || !touch.visible || touch.withheld { continue; }
            let row = match &touch.change {
                AdapterChange::Put { cells, valid } => {
                    let row = rtdb_tx::typed::cells::row(def, &touch.key, *valid, cells).map_err(|_| incomplete())?;
                    let live = row.expires.is_none_or(|expires| times.get(&touch.at).is_none_or(|time| expires > time.0));
                    if !live { continue; }
                    Some(row)
                }
                AdapterChange::Delete | AdapterChange::Erase { .. } => None,
            };
            for (index, selection) in selections.iter().enumerate().filter(|(_, selection)| selection.table == *name) {
                let event = match (&touch.change, &row) {
                    (AdapterChange::Put { .. }, Some(row)) => {
                        let placed = selection.places.is_empty() || selection.places.contains(&row.place);
                        if !placed || selection.filter.as_ref().is_some_and(|filter| !filter.matches(row)) { continue; }
                        if selection.ids_only { SelectedEvent::Touched } else { SelectedEvent::Put(row.clone()) }
                    }
                    (AdapterChange::Put { .. }, None) => continue,
                    (AdapterChange::Delete | AdapterChange::Erase { .. }, _) => {
                        let placed = touch.place.as_ref().is_some_and(|place| selection.places.is_empty() || selection.places.contains(place));
                        if !placed { continue; }
                        if matches!(touch.change, AdapterChange::Delete) { SelectedEvent::Delete } else { SelectedEvent::Erased }
                    }
                };
                groups.entry(touch.at).or_default().push(Selected {
                    selection: u32::try_from(index).expect("at most 64 selections"),
                    table: name.clone(),
                    place: touch.place.clone().unwrap_or_default(),
                    id: touch.key.clone(),
                    event,
                });
            }
        }
    }
    let limit = std::num::NonZeroUsize::new(request.limit_groups as usize).map_or(MAX_CHANGE_GROUPS, |limit| limit.get().min(MAX_CHANGE_GROUPS));
    if groups.len() > limit {
        let last = *groups.keys().nth(limit - 1).expect("a group within the limit");
        groups.retain(|at, _| *at <= last);
        through = last;
    }
    if groups.is_empty() && request.through.is_none() && through == request.after && wait == Wait::BeforeDeadline {
        return Ok(Poll::Pending { observed: seen });
    }
    let time = times.get(&through).ok_or_else(incomplete)?;
    let groups = groups.into_iter().map(|(at, selected)| encode_group(at, selected, &tables)).collect::<Outcome<Vec<_>>>()?;
    let page = proto::RowChangePage {
        after: request.after,
        through: Some(proto::Cut { database_id: database.to_wire(), position: through, time_micros: (through > 0).then_some(time.0) }),
        groups,
        sealed: None,
    };
    Ok(Poll::Ready(RowChangeResponse::Page(page)))
}

/// One batch's selected events, with its put rows as one Arrow stream per table in event order.
fn encode_group(
    at: u64, selected: Vec<Selected>, tables: &BTreeMap<rtdb_tx::typed::model::TableName, rtdb_tx::typed::model::TableDef>,
) -> Outcome<proto::RowChangeGroup> {
    use proto::row_event::Event;

    let mut rows = BTreeMap::<rtdb_tx::typed::model::TableName, Vec<rtdb_tx::typed::model::Row>>::new();
    let mut order = Vec::new();
    let mut events = Vec::with_capacity(selected.len());
    for Selected { selection, table, place, id, event } in selected {
        let event = match event {
            SelectedEvent::Put(row) => {
                let table_rows = rows.entry(table.clone()).or_insert_with(|| { order.push(table.clone()); Vec::new() });
                table_rows.push(row);
                Event::Put(u32::try_from(table_rows.len() - 1).unwrap_or(u32::MAX))
            }
            SelectedEvent::Touched => Event::Touched(proto::Empty {}),
            SelectedEvent::Delete => Event::Delete(proto::Empty {}),
            SelectedEvent::Erased => Event::Erased(proto::Empty {}),
        };
        events.push(proto::RowEvent {
            selection,
            table: Some(typed_wire::table_to_wire(&table)),
            place: place.into(),
            id: id.into(),
            event: Some(event),
        });
    }
    let rows = order.into_iter().map(|table| {
        let arrow_ipc = typed_rows::encode(&tables[&table], &rows[&table], None).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
        Ok(proto::TableRows { table: Some(typed_wire::table_to_wire(&table)), arrow_ipc })
    }).collect::<Outcome<Vec<_>>>()?;
    Ok(proto::RowChangeGroup { at, events, rows })
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterChangesRoute<D> for NodeChanges {
    async fn changes(&self, call: &AdapterReadCall<D>, request: &ChangesRequest, wait: Wait) -> Outcome<ChangePoll> {
        let database = call.database_id();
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

