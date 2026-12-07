use rtdb_auth::GrantKind;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow_flight::FlightData;
use futures::StreamExt;
use prost::Message;
use crate::protocol::{
    ChangePoll, ChangeResponse, ChangesBackend, ChangesManyBackend, DataSubmitError, DatabaseId, EraseBackend, FeedHoldRequest, FeedValue, HandoffBackend, HeadsBackend, HoldBackend, LifecycleBackend, Outcome, ReadStream, RefusalEffect, Rows,
    SubmitBackend, SubmitResult, Verb, WatchRequest, WatchSubscription, WriterBinding, anomaly_refusal, changes_exchange, changes_many_exchange, erase_exchange, handoff_exchange, heads_exchange, hold_exchange,
    lifecycle_exchange, lower_data_submit, watch_bytes_refusal, watch_memory, watch_session_exchange, watch_subscription_refusal,
    proto::{self, ChangesRequest, EraseRecorded, EraseRequest, HandoffRequest, ReadRequest, SubmitRequest, refusal::Reason},
    read_exchange, receipt_submit, select_changes,
    status::{
        cancelled_status, forbidden_status, internal_status, invalid_request_status,
        status_from_anomaly, status_from_external, status_from_refusal, unauthorized_status,
        unavailable_status, unsupported_status,
    },
    submit_exchange,
};
use rtdb_value::coord::WriterEpoch;
use sha2::{Digest, Sha256};
use rtdb_auth::{Principal, ServingAdmission, ServingGrantRoute, VerifiedWorkloadGrant, WorkloadScopeLookup};
use rtdb_effects::{WallClock, WallTime};
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::feeds::retained_changes::{GroupAdmission, Retained, feed::{Effect, KeyRange, Poll, Wait}};
use rtdb_cell::AdapterLifecycle;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_session::{Adapter, AdapterAttachment, AdapterLifecycleAttachment};
use rtdb_auth::{DatabaseAccess, SessionIdentity};
use rtdb_session::feeds::{AdapterRow, AdapterWork};
use rtdb_session::{feeds::{AdapterReadDelivery, AdapterReadGrant}};
use rtdb_value::error::Anomaly;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};

use rtdb_native_api::flight::{exchange::{ExchangeCall, ExchangeOutput as Output, FlightExchange, WATCH_SESSION_HEADER}, wire};
use rtdb_native_api::deployment::DeploymentLifecycle;

type Call<D> = Box<dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>>;

pub use rtdb_cell::agent::residency::ErasePreflight;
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

    async fn erase_preflight(
        &self, name: &str, principal: &Principal, request: &rtdb_tx::adapter_erase::EraseRows,
    ) -> rtdb_value::error::Result<(rtdb_value::lineage::LineageDbId, rtdb_value::error::Result<ErasePreflight>)> {
        let _ = (name, principal, request);
        Ok((rtdb_value::lineage::LineageDbId(uuid::Uuid::nil()), Ok(ErasePreflight::Proceed)))
    }

    async fn resident_reader(
        &self, database_id: uuid::Uuid, principal: &Principal,
    ) -> rtdb_value::error::Result<ResidentAttachment> {
        let _ = (database_id, principal);
        Ok(ResidentAttachment::NotResident { node: None, addr: None })
    }
}

/// Outcome of resolving a database for a stateless multi-database change wait without waking it.
pub enum ResidentAttachment {
    /// The database is resident on this node and the principal is authorized to read it.
    Local(Arc<dyn AdapterAttachment>),
    /// The database is not resident on this node; `node` and `addr` carry the routing hint when known.
    NotResident { node: Option<String>, addr: Option<String> },
    /// The database is gone (moved pools, dropped, rebound, lost, or unknown).
    Gone(rtdb_cell::head_evidence::NameGone),
    /// The principal is not authorized to read this database.
    Unauthorized,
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
    pub workload_scope: Option<Arc<dyn WorkloadScopeLookup>>,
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
            workload_scope: None,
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
            .field("workload_scope", &self.workload_scope)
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

/// The rows a bounded adapter read returns per range when the request names no limit.
const DEFAULT_READ_LIMIT: std::num::NonZeroUsize = std::num::NonZeroUsize::new(1024).unwrap();

/// The rows one range's page returns at most, `None` for every row of the range.
fn page_limit(limit: u32, stream_all: bool) -> Option<std::num::NonZeroUsize> {
    match limit {
        0 if stream_all => None,
        0 => Some(DEFAULT_READ_LIMIT),
        limit => std::num::NonZeroUsize::new(limit as usize),
    }
}

/// The read route over the attachment's own database: every requested range sought by key at one admitted cut, the head or an
/// exact position within the history window, through the node's range read, with the plaintext view of the read as its
/// delivery fence. The lineage's erase ledgers apply as they do to every read.
#[derive(Debug)]
pub struct NodeRead;

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterRoute<D> for NodeRead {
    async fn read(&self, call: &AdapterReadCall<D>, request: ReadRequest) -> Outcome<AdapterRead> {
        let database = call.database_id();
        let ranges = request.ranges.iter().map(|read| {
            let range = read.range.as_ref().ok_or(Reason::InvalidPredicate(proto::Empty {}))?;
            let table = range.table.as_ref().ok_or(Reason::UnknownTable(proto::Empty {}))?;
            Ok(rtdb_session::feeds::AdapterRange {
                table: rtdb_value::id::TableRef::new(&table.schema, &table.name),
                start: range.start.to_vec(),
                end: range.end.as_ref().map(|end| end.to_vec()),
                after: read.after.as_ref().map(|after| after.to_vec()),
                reverse: read.reverse,
                limit: page_limit(read.limit, request.stream_all),
            })
        }).collect::<Outcome<Vec<_>>>()?;
        use rtdb_session::feeds::AdapterReadEvidence;

        let read_evidence = match crate::protocol::read_seal_kind(&request) {
            Some(proto::SealKind::Exact) => AdapterReadEvidence::Exact,
            Some(proto::SealKind::Covering) => AdapterReadEvidence::Digest,
            None => AdapterReadEvidence::None,
        };
        let (read, view) = call.adapter()
            .adapter_read(ranges, request.at, read_evidence, &call.cancellation).await
            .map_err(|error| read_cut_refusal(database, request.at, &error))?;
        let position = read.cut.basis.position();
        let cut = proto::Cut {
            database_id: database.to_wire(),
            position,
            time_micros: (position > 0).then_some(read.cut.system_time.0),
        };
        let mut pages = Vec::with_capacity(read.ranges.len());
        let mut selected = Vec::new();
        for page in read.ranges {
            pages.push(proto::RangePage {
                rows: u32::try_from(page.rows.len()).unwrap_or(u32::MAX),
                resume: page.resume.map(bytes::Bytes::from),
            });
            selected.extend(page.rows);
        }
        let rows = read_rows(&selected, request.keys_only).map_err(|_| Reason::Unavailable(proto::Empty {}))?;
        let evidence = match read_evidence {
            AdapterReadEvidence::Exact => {
                let seal = if position == 0 { None } else { Some(sealed_exactly(read.exact_seal, &cut)?) };
                Some(cut_evidence(read.frame_digest, seal))
            }
            AdapterReadEvidence::Digest => Some(cut_evidence(read.frame_digest, tip_evidence(call.adapter(), &call.cancellation).await)),
            AdapterReadEvidence::None => None,
        };
        let origins = match request.require_row_origins {
            true => selected.iter().map(|(_, _, origin)| proto::RowOrigin {
                database_id: origin.database.map(|database| bytes::Bytes::copy_from_slice(&database)),
                position: origin.position,
            }).collect(),
            false => Vec::new(),
        };
        let preparation = request.preparation_estimate.then(|| preparation(&request, &read.work));
        let page = proto::ReadPage {
            cut: Some(cut),
            pages,
            complete: true,
            evidence,
            origins,
            preparation,
            register_version: read.register.version(),
            register_digest: bytes::Bytes::copy_from_slice(&read.register.digest()),
        };
        let chunks: ReadStream = Box::pin(futures::stream::iter([Ok((page, rows))]));
        Ok(AdapterRead { chunks, delivery: view })
    }
}

/// The physical work of a read: a complete scan of each requested table from its catalog, and what the read's key-ordered
/// seeks decoded, exactly. The page limits bound the rows below the versions a scan holds.
fn preparation(request: &ReadRequest, work: &BTreeMap<rtdb_value::id::TableRef, AdapterWork>) -> proto::PhysicalReadEstimate {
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
    for read in &request.ranges {
        let table = read.range.as_ref().and_then(|range| range.table.as_ref())
            .map(|table| rtdb_value::id::TableRef::new(&table.schema, &table.name));
        let Some((_, _, scanned, _, _)) = tables.iter().find(|(named, _, _, _, _)| Some(*named) == table.as_ref()) else { return unavailable };
        let limit = page_limit(read.limit, request.stream_all).map_or(u64::MAX, |limit| limit.get() as u64);
        rows = rows.saturating_add((*scanned).min(limit));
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

fn read_rows(rows: &[AdapterRow], keys_only: bool) -> Result<Rows, arrow_schema::ArrowError> {
    use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};
    use rtdb_tx::adapter_request::Value;

    let keys = BinaryArray::from_iter_values(rows.iter().map(|(key, _, _)| key.as_slice()));
    let values = BinaryArray::from_iter(rows.iter().map(|(_, value, _)| match value {
        Value::Bytes(bytes) if !keys_only => Some(bytes.as_ref()),
        _ => None,
    }));
    let counters = Int64Array::from_iter(rows.iter().map(|(_, value, _)| match value {
        Value::Counter(counter) if !keys_only => Some(*counter),
        _ => None,
    }));
    let batch = RecordBatch::try_new(Rows::schema(), vec![Arc::new(keys) as ArrayRef, Arc::new(values), Arc::new(counters)])?;
    Rows::new(batch).ok_or_else(|| arrow_schema::ArrowError::SchemaError("not the adapter row schema".into()))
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
    Some(crate::protocol::seal_evidence::seal_evidence(&tip.genesis, tip.seal.as_ref(), proto::SealKind::Covering))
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

/// `exact` as a reply carries it, its genesis inlined so that it verifies with nothing else, or `SealUnavailable`.
pub(crate) fn sealed_exactly(exact: Option<rtdb_log::writer_seal::WriterSeal>, cut: &proto::Cut) -> Outcome<proto::SealEvidence> {
    let unavailable = || Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) });
    let exact = exact.filter(|exact| exact.seal.is_some()).ok_or_else(unavailable)?;
    Ok(crate::protocol::seal_evidence::seal_evidence(&exact.genesis, exact.seal.as_ref(), proto::SealKind::Exact))
}

/// The adapter's erase action on an admitted database route.
#[async_trait::async_trait]
pub trait AdapterEraseRoute<D: AdapterAttachment>: Debug + Send + Sync {
    /// The database the route binds the call to; a request naming another is refused `Gone{REBOUND}`.
    fn database_id(&self, call: &AdapterWriteCall<D>) -> DatabaseId {
        call.database_id()
    }

    async fn erase(&self, call: &AdapterWriteCall<D>, request: EraseRequest) -> Outcome<EraseRecorded>;
}

/// The erase route over the attachment's own database: one call into `AdapterLifecycle::erase_rows`.
/// The retry key is scoped to the authenticated principal before it becomes the erase's transaction key.
#[derive(Debug)]
pub struct NodeErase;

fn lower_erase(principal: &Principal, request: &EraseRequest) -> Result<rtdb_tx::adapter_erase::EraseRows, Reason> {
    use proto::{EraseReach, erase_request::Selector};

    let table = request.table.as_ref().ok_or(Reason::UnknownTable(proto::Empty {}))?;
    let permit_digest = request.permit_digest.as_ref().try_into().map_err(|_| Reason::Unavailable(proto::Empty {}))?;
    let selector = match &request.selector {
        Some(Selector::Keys(keys)) => rtdb_tx::adapter_erase::EraseSelector::Keys(
            keys.keys.iter().map(|key| rtdb_tx::adapter_erase::EraseKey::Bytes(key.to_vec()))
                .chain(keys.ids.iter().map(erase_id).collect::<Result<Vec<_>, _>>()?.into_iter().map(rtdb_tx::adapter_erase::EraseKey::Id))
                .collect(),
        ),
        Some(Selector::Predicate(predicate)) => rtdb_tx::adapter_erase::EraseSelector::predicate_over_keys(
            predicate.ranges.iter().map(|range| (range.start.to_vec(), range.end.as_ref().map(|end| end.to_vec()))),
        ).map_err(|_| Reason::InvalidPredicate(proto::Empty {}))?,
        None => return Err(Reason::InvalidPredicate(proto::Empty {})),
    };
    let reach = match request.scope() {
        EraseReach::IssuerAndDescendants => rtdb_tx::adapter_erase::EraseReach::IssuerAndDescendants,
        EraseReach::Family => rtdb_tx::adapter_erase::EraseReach::Family,
    };
    let expected_head = request.expected_head.as_ref().map(|cut| rtdb_tx::adapter_erase::ExpectedHead {
        position: cut.position,
        time_micros: cut.time_micros,
    });
    let mut key = Sha256::new();
    key.update(b"rtdb.adapter.v1.erase\0");
    key.update(principal.user_id().unwrap_or_default().as_bytes());
    key.update(b"\0");
    key.update(&request.retry_key);
    Ok(rtdb_tx::adapter_erase::EraseRows {
        table: rtdb_value::id::TableRef::new(&table.schema, &table.name),
        key: key.finalize().to_vec(),
        permit_digest,
        selector,
        reach,
        expected_head,
    })
}

fn format_erase_recorded(database_id: &bytes::Bytes, erased: rtdb_tx::adapter_erase::ErasedRows) -> Outcome<EraseRecorded> {
    let position = erased.basis.position();
    let cut = proto::Cut {
        database_id: database_id.clone(),
        position,
        time_micros: (position > 0).then_some(erased.system_time.0),
    };
    let sealed = match erased.seal {
        rtdb_tx::adapter_erase::EraseSeal::NothingCommitted => None,
        rtdb_tx::adapter_erase::EraseSeal::Exact(seal) => Some(sealed_exactly(Some(seal), &cut)?),
        rtdb_tx::adapter_erase::EraseSeal::Unavailable => Some(sealed_exactly(None, &cut)?),
    };
    Ok(EraseRecorded {
        cut: Some(cut),
        erase_by_micros: erased.erase_by.0,
        resolved: erased.resolved,
        unmatched: erased.unmatched.into_iter().map(unmatched_key).collect(),
        evidence: Some(cut_evidence(erased.frame_digest, sealed)),
        inflight_micros: u64::try_from(erased.inflight.as_micros()).unwrap_or(u64::MAX),
    })
}

#[async_trait::async_trait]
impl<D: AdapterLifecycleAttachment> AdapterEraseRoute<D> for NodeErase {
    async fn erase(&self, call: &AdapterWriteCall<D>, request: EraseRequest) -> Outcome<EraseRecorded> {
        let erase = lower_erase(&call.principal, &request)?;
        let erased = call.lifecycle()
            .erase_rows(erase, &call.cancellation).await
            .map_err(|error| anomaly_refusal(&error).unwrap_or(Reason::Unavailable(proto::Empty {})))?;
        format_erase_recorded(&request.database_id, erased)
    }
}

struct PreflightErase(Mutex<Option<Outcome<EraseRecorded>>>);

#[async_trait::async_trait]
impl EraseBackend for PreflightErase {
    async fn erase(&self, _: EraseRequest) -> Outcome<EraseRecorded> {
        self.0.lock().unwrap().take().unwrap_or(Err(Reason::Unavailable(proto::Empty {})))
    }
}

/// The entity id `id` names, refusing `InvalidPredicate` for one with no id or a uuid not of 16 bytes.
fn erase_id(id: &proto::EraseId) -> Result<rtdb_value::id::EntityId, Reason> {
    use proto::erase_id::Id;
    use rtdb_value::id::EntityId;
    Ok(match id.id.as_ref().ok_or(Reason::InvalidPredicate(proto::Empty {}))? {
        Id::Integer(integer) => EntityId::Integer(*integer),
        Id::String(string) => EntityId::String(string.clone()),
        Id::Uuid(uuid) => EntityId::Uuid(uuid.as_ref().try_into().map_err(|_| Reason::InvalidPredicate(proto::Empty {}))?),
        Id::Keyword(keyword) => EntityId::Keyword(rtdb_value::id::Keyword::from_name(keyword)),
        Id::Binary(binary) => EntityId::Binary(binary.to_vec()),
    })
}

fn unmatched_key(key: rtdb_tx::adapter_erase::EraseKey) -> proto::UnmatchedKey {
    use proto::{erase_id::Id, unmatched_key::Key};
    use rtdb_value::id::EntityId;
    let key = match key {
        rtdb_tx::adapter_erase::EraseKey::Bytes(bytes) => Key::Bytes(bytes.into()),
        rtdb_tx::adapter_erase::EraseKey::Id(id) => Key::Id(proto::EraseId {
            id: Some(match id {
                EntityId::Integer(integer) => Id::Integer(integer),
                EntityId::String(string) => Id::String(string),
                EntityId::Uuid(uuid) => Id::Uuid(uuid.to_vec().into()),
                EntityId::Keyword(keyword) => Id::Keyword(keyword.as_str().to_owned()),
                EntityId::Binary(binary) => Id::Binary(binary.into()),
            }),
        }),
    };
    proto::UnmatchedKey { key: Some(key) }
}

/// The adapter's lifecycle actions, which name no admitted database: the route hands each authenticated principal a
/// backend that forwards to the control plane, which authorizes and acts. It also serves `rtdb.admin.v1`'s
/// CreateDeployment and DeleteDeployment, which reach the same control plane.
pub trait AdapterLifecycleRoute: DeploymentLifecycle + Debug {
    /// The backend for `principal`, or `None` when the principal names no one the control plane can vouch for.
    fn bind(&self, principal: &Principal) -> Option<Box<dyn LifecycleBackend>>;
}

/// The adapter's batched head read, which names its databases itself: the route hands each authenticated principal a
/// backend that authorizes every database it answers as a read of that database.
pub trait AdapterHeadsRoute: Debug + Send + Sync {
    fn bind(&self, principal: Arc<Principal>, writer_epoch: Option<u64>) -> Box<dyn HeadsBackend>;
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
    name.update(principal.user_id().unwrap_or_default().as_bytes());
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
    async fn erase(&self, request: EraseRequest) -> Outcome<EraseRecorded> {
        self.call.bound_scope().await?;
        self.route.erase(&self.call, request).await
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
        rows: Rows,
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

    async fn submit(&self, call: &AdapterWriteCall<D>, writer: WriterBinding, request: SubmitRequest, rows: Rows) -> Outcome<SubmitResult> {
        let submit = lower_data_submit(&writer, &request, &rows).map_err(|error| match error {
            DataSubmitError::RequiresOrderedControl => Reason::Unsupported(proto::refusal::Unsupported { feature: "ordered-control".into() }),
            DataSubmitError::EnvelopeExceeded => Reason::AppendEnvelopeExceeded(proto::Empty {}),
            DataSubmitError::Malformed(_) => Reason::IncompleteHistory(proto::Empty {}),
        })?;
        let principal = rtdb_tx::adapter_request::principal_digest(&call.principal.user_id().unwrap_or_default());
        let kind = request.seal_evidence();
        let seal = match kind {
            proto::SealKind::Covering => rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly,
            proto::SealKind::Exact => rtdb_tx::adapter_request::SubmitSeal::Exact,
        };
        let (receipt, exact) = call.adapter()
            .adapter_submit(writer.epoch.0, principal, submit, seal,
                call.serving_admission.as_ref().map(ServingAdmission::expires_at), &call.cancellation).await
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

/// The change feed over the attachment's own database: the touches of the requested ranges after the cursor, read at
/// the head and selected by the feed kernel, or the marker of the restore the cursor sits in.
#[derive(Debug)]
pub struct NodeChanges;

async fn poll_adapter_changes(
    adapter: &dyn Adapter,
    database: DatabaseId,
    principal: &Principal,
    request: &ChangesRequest,
    wait: Wait,
    cancellation: &CancellationToken,
) -> Outcome<ChangePoll> {
    use rtdb_session::feeds::{AdapterChanges, AdapterChangesRequest};

    let table = request.table.as_ref().ok_or(Reason::UnknownTable(proto::Empty {}))?;
    let ranges = request.ranges.iter().map(|range| (range.start.to_vec(), range.end.as_ref().map(|end| end.to_vec()))).collect();
    // The service admits no label-scoped principal to the adapter today; its scope filters the feed should it be.
    let scope = principal.label_scope().map(|scope| scope.labels().clone());
    let read = AdapterChangesRequest {
        table: rtdb_value::id::TableRef::new(&table.schema, &table.name), ranges, after: request.after, through: request.through, scope,
    };
    let changes = adapter
        .adapter_changes(read, cancellation)
        .await
        .map_err(|error| refusal_of(&error))?;
    let (seen, through, touches, times) = match changes {
        AdapterChanges::Restored { cap, at, cap_time } => {
            return Ok(Poll::Ready(ChangeResponse::Restored { cap, at, cap_time_micros: cap_time.map(|time| time.0) }));
        }
        AdapterChanges::Expired { floor, floor_time, last_restore } => {
            let floor = proto::Cut { database_id: database.to_wire(), position: floor, time_micros: floor_time.map(|time| time.0) };
            return Err(cursor_expired(floor, last_restore));
        }
        AdapterChanges::Touches { seen, through, touches, times } => (seen, through, touches, times),
    };
    if request.through.is_some_and(|requested| requested > seen) {
        return match wait {
            Wait::BeforeDeadline => Ok(Poll::Pending { observed: seen }),
            Wait::Immediate | Wait::Expired => Err(Reason::Unindexed(proto::Empty {})),
        };
    }
    let (page, rows) = match project_adapter_changes(database, table, request, seen, through, &touches, &times, wait)? {
        Poll::Ready(selected) => selected,
        Poll::Pending { observed } => return Ok(Poll::Pending { observed }),
    };
    Ok(Poll::Ready(ChangeResponse::Page(page, rows)))
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> AdapterChangesRoute<D> for NodeChanges {
    async fn changes(&self, call: &AdapterReadCall<D>, request: &ChangesRequest, wait: Wait) -> Outcome<ChangePoll> {
        let database = call.database_id();
        let polled = poll_adapter_changes(
            call.adapter(),
            database,
            &call.principal,
            request,
            wait,
            &call.cancellation,
        )
        .await?;
        let (mut page, rows) = match polled {
            Poll::Ready(ChangeResponse::Page(page, rows)) => (page, rows),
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
        Ok(Poll::Ready(ChangeResponse::Page(page, rows)))
    }

    async fn wait_for_changes(&self, call: &AdapterReadCall<D>, _: &ChangesRequest, observed: u64) -> Outcome<()> {
        call.adapter()
            .adapter_wait_applied(observed, &call.cancellation).await.map_err(|error| refusal_of(&error))
    }
}

fn not_resident(node: Option<String>, addr: Option<String>) -> Reason {
    let hint = (node.is_some() || addr.is_some()).then_some(proto::refusal::Redirect { node, addr });
    Reason::NotResident(proto::refusal::NotResident { hint })
}

fn entry_as_changes_request(entry: &proto::ChangesManyEntry, limit: u32) -> ChangesRequest {
    let projection = match entry.projection() {
        proto::ChangeProjection::FirstTouch => proto::ChangeProjection::FirstTouch,
        proto::ChangeProjection::Full | proto::ChangeProjection::Unspecified => proto::ChangeProjection::Full,
    };
    ChangesRequest {
        database_id: entry.database_id.clone(),
        after: entry.after,
        through: None,
        ranges: entry.ranges.clone(),
        projection: projection.into(),
        wait_millis: 0,
        limit_groups: limit,
        table: entry.table.clone(),
        require_seal_evidence: false,
        seal_evidence: proto::SealKind::Covering.into(),
    }
}

enum ChangesManySource<D: AdapterAttachment> {
    Pool(Arc<dyn AdapterIngress>),
    Local(Arc<D>),
}

struct NodeChangesMany<D: AdapterAttachment> {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    principal: Arc<Principal>,
    cancellation: CancellationToken,
    source: ChangesManySource<D>,
    resident: Mutex<BTreeMap<uuid::Uuid, Arc<dyn AdapterAttachment>>>,
}

impl<D: AdapterAttachment> NodeChangesMany<D> {
    async fn resolve(&self, database_id: &[u8]) -> Outcome<(DatabaseId, Arc<dyn AdapterAttachment>)> {
        let uuid = uuid::Uuid::from_slice(database_id).map_err(|_| Reason::InvalidRequest(proto::Empty {}))?;
        let db = DatabaseId(*uuid.as_bytes());
        if let Some(attachment) = self.resident.lock().unwrap().get(&uuid).cloned() {
            return Ok((db, attachment));
        }
        match &self.source {
            ChangesManySource::Pool(ingress) => {
                let resident = ingress
                    .resident_reader(uuid, &self.principal)
                    .await
                    .map_err(|error| refusal_of(&error))?;
                match resident {
                    ResidentAttachment::Local(attachment) => {
                        self.resident.lock().unwrap().insert(uuid, Arc::clone(&attachment));
                        Ok((db, attachment))
                    }
                    ResidentAttachment::NotResident { node, addr } => Err(not_resident(node, addr)),
                    ResidentAttachment::Gone(gone) => Err(crate::heads::name_gone(gone)),
                    ResidentAttachment::Unauthorized => Err(Reason::Unauthorized(proto::Empty {})),
                }
            }
            ChangesManySource::Local(attachment) => {
                if attachment.database_id() == db.0 {
                    let attachment: Arc<dyn AdapterAttachment> = Arc::clone(attachment);
                    self.resident.lock().unwrap().insert(uuid, Arc::clone(&attachment));
                    Ok((db, attachment))
                } else {
                    Err(not_resident(None, None))
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> ChangesManyBackend for NodeChangesMany<D> {
    fn clock(&self) -> &dyn rtdb_budget::runtime::HostClock { self.clock }

    async fn poll_entry(&self, entry: &proto::ChangesManyEntry, limit: u32, wait: Wait) -> Outcome<ChangePoll> {
        let (db, attachment) = self.resolve(&entry.database_id).await?;
        let request = entry_as_changes_request(entry, limit);
        poll_adapter_changes(attachment.adapter(), db, &self.principal, &request, wait, &self.cancellation).await
    }

    async fn wait_entry(&self, entry: &proto::ChangesManyEntry, observed: u64) -> Outcome<()> {
        let (_, attachment) = self.resolve(&entry.database_id).await?;
        attachment
            .adapter()
            .adapter_wait_applied(observed, &self.cancellation)
            .await
            .map_err(|error| refusal_of(&error))
    }
}

/// Applies visibility, custody withholding, and erase masking through the retained-changes kernel before paging.
pub(crate) fn project_adapter_changes(
    database: DatabaseId,
    table: &proto::Table,
    request: &ChangesRequest,
    seen: u64,
    through: u64,
    touches: &[rtdb_session::feeds::AdapterTouch],
    times: &BTreeMap<u64, rtdb_value::timestamp::Timestamp>,
    wait: Wait,
) -> Outcome<Poll<(proto::ChangePage, Rows)>> {
    use rtdb_session::feeds::AdapterChange;

    let after = request.after;
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut entries: Vec<Option<Vec<Effect<'_, FeedValue<'_>>>>> =
        (after..through).map(|_| None).collect();
    // A touch the scope cannot see is left out of the history, as the kernel would skip it; every other admission
    // field is the key's own, so the kernel's admission looks it up by key without erase-range aliasing.
    let mut admissions = BTreeMap::<&[u8], GroupAdmission>::new();
    let mut erase_withheld = false;
    for touch in touches {
        let Some(offset) = touch.at.checked_sub(after + 1).filter(|_| touch.at <= through && touch.visible) else { continue };
        let effect = match &touch.change {
            AdapterChange::Put(bytes) => {
                admissions.insert(&touch.key, GroupAdmission { visible: true, withheld: touch.withheld, latest_erasure: touch.latest_erasure });
                Effect::Key { key: &touch.key, group: FeedValue::Put(bytes) }
            }
            AdapterChange::Counter(counter) => {
                admissions.insert(&touch.key, GroupAdmission { visible: true, withheld: touch.withheld, latest_erasure: touch.latest_erasure });
                Effect::Key { key: &touch.key, group: FeedValue::Counter(*counter) }
            }
            AdapterChange::Delete => {
                admissions.insert(&touch.key, GroupAdmission { visible: true, withheld: touch.withheld, latest_erasure: touch.latest_erasure });
                Effect::Key { key: &touch.key, group: FeedValue::Delete }
            }
            AdapterChange::Erase { end } => {
                erase_withheld |= touch.withheld;
                Effect::Erase {
                    scope: KeyRange::new(&touch.key, end.as_deref()).ok_or_else(incomplete)?,
                }
            }
        };
        entries[offset as usize].get_or_insert_with(Vec::new).push(effect);
    }
    let history = Retained { trimmed_through: after, history_floor: after, entries: &entries };
    let mut bounded = request.clone();
    bounded.through = Some(through);
    let max_groups = std::num::NonZeroUsize::new(MAX_CHANGE_GROUPS).expect("a positive group limit");
    let page = match select_changes(history, &bounded, through, wait, max_groups, |_, effect| match effect {
        Effect::Key { key, .. } => admissions.get(*key).copied().unwrap_or(GroupAdmission { visible: false, withheld: false, latest_erasure: None }),
        Effect::Erase { .. } => GroupAdmission { visible: true, withheld: erase_withheld, latest_erasure: None },
    })? {
        Poll::Ready(page) => page,
        Poll::Pending { .. } => return Ok(Poll::Pending { observed: seen }),
    };
    let inspected = page.inspected_through();
    let time = times.get(&inspected).ok_or_else(incomplete)?;
    let cut = proto::Cut { database_id: database.to_wire(), position: inspected, time_micros: (inspected > 0).then_some(time.0) };
    let (mut page, rows) = page.into_wire(table, cut)?;
    page.seen = seen;
    Ok(Poll::Ready((page, rows)))
}

/// The refusal of a cursor below the floor, with the newest restore it missed, or the confirmation that it missed none.
pub(crate) fn cursor_expired(floor: proto::Cut, last_restore: Option<rtdb_session::feeds::ExpiredRestore>) -> Reason {
    use proto::refusal::cursor_expired::Restores;
    let restores = match last_restore {
        Some(restore) => Restores::LastRestore(proto::ChangesRestored {
            cap: Some(restore.cap),
            at: Some(restore.at),
            cap_time_micros: restore.cap_time.map(|time| time.0),
        }),
        None => Restores::NoRestore(proto::Empty {}),
    };
    Reason::CursorExpired(proto::refusal::CursorExpired { floor: Some(floor), restores: Some(restores), keeper_feed_floor: None })
}

struct AdmittedChanges<D: AdapterAttachment> {
    call: AdapterReadCall<D>,
    route: Arc<dyn AdapterChangesRoute<D>>,
    pool: bool,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> ChangesBackend for AdmittedChanges<D> {
    fn clock(&self) -> &dyn rtdb_budget::runtime::HostClock { self.call.clock }

    async fn changes(&self, request: &ChangesRequest, wait: Wait) -> Outcome<ChangePoll> {
        if self.pool && request.wait_millis != 0 {
            return Err(Reason::Unsupported(proto::refusal::Unsupported { feature: "subscribe".into() }));
        }
        self.call.bound_scope().await?;
        let page = self.route.changes(&self.call, request, wait).await;
        let snapshot = self.call.clock.runtime_now();
        self.call.bound_scope_after_snapshot(snapshot).await?;
        page
    }

    async fn wait_for_changes(&self, request: &ChangesRequest, observed: u64) -> Outcome<()> {
        let waited = self.route.wait_for_changes(&self.call, request, observed).await;
        self.call.bound_scope().await?;
        waited
    }
}

struct AdmittedHandoff<D: AdapterAttachment> {
    call: AdapterWriteCall<D>,
    route: Arc<dyn AdapterHandoffRoute<D>>,
}

#[async_trait::async_trait]
impl<D: AdapterAttachment> HandoffBackend for AdmittedHandoff<D> {
    async fn handoff(&self, request: HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)> {
        self.call.bound_scope().await?;
        self.route.handoff(&self.call, request).await
    }
}

struct AdmittedSubmit<D: AdapterAttachment> {
    call: AdapterWriteCall<D>,
    route: Arc<dyn AdapterSubmitRoute<D>>,
    binding: Outcome<WriterBinding>,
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
        rows: Rows,
    ) -> Outcome<SubmitResult> {
        self.call.bound_scope().await?;
        self.route.submit(&self.call, writer, request, rows).await
    }
}

enum RegisteredRoute<D: AdapterAttachment> {
    Read(ReadRoute<D>),
    Write(WriteRoute<D>),
}

enum ReadRoute<D: AdapterAttachment> {
    Read(Arc<dyn AdapterRoute<D>>),
    Changes(Arc<dyn AdapterChangesRoute<D>>),
}

enum WriteRoute<D: AdapterAttachment> {
    Submit(Arc<dyn AdapterSubmitRoute<D>>),
    Erase(Arc<dyn AdapterEraseRoute<D>>),
    Hold(Arc<dyn AdapterHoldRoute<D>>),
    Handoff(Arc<dyn AdapterHandoffRoute<D>>),
}

impl<D: AdapterAttachment> RegisteredRoute<D> {
    fn access(&self) -> DatabaseAccess {
        match self {
            Self::Read(_) => DatabaseAccess::Read,
            Self::Write(_) => DatabaseAccess::Write,
        }
    }
}

pub type AdapterReadCall<D> = AdapterCall<ReadAttachment<D>>;
pub type AdapterWriteCall<D> = AdapterCall<Arc<D>>;

pub struct AdapterCall<A> {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    database: A,
    pub principal: Arc<Principal>,
    pub cancellation: CancellationToken,
    serving_admission: Option<ServingAdmission>,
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

impl<D: AdapterAttachment> ReadAttachment<D> {
    fn check(&self, call: &dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>) -> Result<(), Status> {
        match self {
            Self::Catalog(database) => call.check_attachment(database),
            Self::Reader(_) => Ok(()),
        }
    }
}

impl<D: AdapterLifecycleAttachment> AdapterWriteCall<D> {
    fn lifecycle(&self) -> &dyn AdapterLifecycle { self.database.lifecycle() }
}

impl AdapterCall<()> {
    fn bind<A>(self, database: A) -> rtdb_value::error::Result<AdapterCall<A>>
    where
        A: Deref,
        A::Target: AdapterAttachment,
    {
        let Self { clock, database: (), principal, cancellation, serving_admission, writer_epoch } = self;
        if let Some(admission) = &serving_admission {
            admission.check(database.database_id(), WallTime::from_system_time(clock.wall_now()))?;
        }
        Ok(AdapterCall { clock, database, principal, cancellation, serving_admission, writer_epoch })
    }
}

impl<A> AdapterCall<A>
where
    A: Deref + Sync,
    A::Target: AdapterAttachment,
{
    pub fn database_id(&self) -> DatabaseId { DatabaseId(self.database.database_id()) }

    fn adapter(&self) -> &dyn Adapter { self.database.adapter() }

    /// Checks the current scope for a call that names a writer epoch.
    async fn bound_scope(&self) -> Outcome<()> {
        let Some(epoch) = self.writer_epoch else { return Ok(()) };
        self.adapter()
            .adapter_scope(epoch, self.serving_admission.as_ref().map(ServingAdmission::pool)).await.map_err(|error| refusal_of(&error))?;
        if let Some(admission) = &self.serving_admission {
            admission.check(self.database.database_id(), WallTime::from_system_time(self.clock.wall_now())).map_err(|error| refusal_of(&error))?;
        }
        Ok(())
    }

    async fn bound_scope_after_snapshot(&self, snapshot: Instant) -> Outcome<()> {
        // The scope check can use a segment head lease. Its linearization point follows the captured data.
        assert!(snapshot <= self.clock.runtime_now(), "the data snapshot precedes the final scope check");
        self.bound_scope().await
    }
}

pub struct AdapterRead {
    pub chunks: ReadStream,
    pub delivery: Arc<dyn AdapterReadDelivery>,
}

impl<D: AdapterAttachment> AdapterServer<D> {
    async fn adapter_exchange(
        &self,
        mut call: Call<D>,
        writer_epoch: Option<u64>,
        metadata: MetadataMap,
        mut requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let pre = |error| status_from_external(error, RefusalEffect::NotApplied);
        let pre_anomaly = |error| status_from_anomaly(error, RefusalEffect::NotApplied);
        let first = call.cancellation()
            .run_until_cancelled(requests.message())
            .await
            .ok_or_else(|| call.error(cancelled_status(RefusalEffect::NotApplied)))?
            .map_err(|error| call.error(pre(error)))?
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
        if call.origin().relayed && !matches!(verb, Some(Verb::Submit | Verb::Erase | Verb::Hold | Verb::Unhold | Verb::Handoff)) {
            return Err(call.error(forbidden_status("The peer relay serves only writer exchanges")));
        }
        if matches!(verb, Some(Verb::RetainedFootprint | Verb::LogicalCensus)) {
            return self.adapter_heads_exchange(call, None, first, requests).await;
        }
        let principal = call.principal().clone();
        let workload = principal.workload_grant();
        let scoped = workload.is_some();
        let serving_admission = match verb {
            _ if workload.is_some_and(|grant| grant.kind() == GrantKind::Footprint) =>
                return Err(call.error(forbidden_status("The workload grant admits only footprint commands"))),
            Some(Verb::GrantRoots | Verb::Capabilities) => None,
            _ if workload.is_some_and(|grant| matches!(grant.kind(), GrantKind::PlacementFence(_))) =>
                return Err(call.error(forbidden_status("The workload grant does not admit this adapter command"))),
            Some(verb @ (Verb::Read | Verb::Submit | Verb::Changes)) if scoped || self.workload_scope.is_some() => {
                let route = match verb {
                    Verb::Read => ServingGrantRoute::AdapterRead,
                    Verb::Changes => ServingGrantRoute::AdapterChanges,
                    _ => ServingGrantRoute::AdapterSubmit,
                };
                let epoch = wire::require_writer_epoch(writer_epoch).map_err(|error| call.error(pre(error)))?;
                struct HostWall(&'static dyn rtdb_budget::runtime::HostClock);
                impl WallClock for HostWall {
                    fn now(&self) -> WallTime { WallTime::from_system_time(self.0.wall_now()) }
                }
                Some(VerifiedWorkloadGrant::admit_serving(
                    &principal, self.workload_scope.as_deref(), call.database_name(), epoch, route, &HostWall(call.runtime_clock()),
                ).await.map_err(|error| call.error(pre_anomaly(error)))?)
            }
            Some(Verb::ChangesMany | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::WatchSession | Verb::SealedChanges | Verb::PendingRowDues) if principal.workload_grant().is_some_and(|grant| matches!(grant.kind(), GrantKind::Feed | GrantKind::Direct)) => None,
            Some(Verb::SealsAfter) if principal.workload_grant().is_some_and(|grant| {
                matches!(grant.kind(), GrantKind::Serving | GrantKind::Feed | GrantKind::Direct)
            }) => None,
            Some(Verb::ForkFilterOpening) if workload.is_some_and(|grant| matches!(grant.kind(), GrantKind::Serving | GrantKind::Feed | GrantKind::Direct)) => None,
            Some(Verb::ConfirmScopes) if principal.workload_grant().is_some_and(|grant| {
                matches!(grant.kind(), GrantKind::Serving | GrantKind::Feed | GrantKind::Direct)
            }) => None,
            _ if scoped => return Err(call.error(forbidden_status("The workload grant does not admit this adapter command"))),
            _ => None,
        };
        if verb.is_some_and(Verb::is_lifecycle) {
            return self.adapter_lifecycle_exchange(call, first, requests).await;
        }
        if watch_session {
            return self.adapter_watch_session(call, first, requests);
        }
        if verb == Some(Verb::ChangesMany) {
            return self.adapter_changes_many_exchange(call, principal, first, requests).await;
        }
        if matches!(verb, Some(Verb::Heads | Verb::RestoreChain | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::SealsAfter | Verb::SealedChanges | Verb::PendingRowDues | Verb::ForkFilterOpening
            | Verb::GrantRoots | Verb::Capabilities | Verb::ServingScope | Verb::ConfirmScopes))
        {
            return self.adapter_heads_exchange(call, writer_epoch, first, requests).await;
        }
        let route = match verb {
            Some(Verb::Read) => self.read
                .clone()
                .map(|route| RegisteredRoute::Read(ReadRoute::Read(route))),
            Some(Verb::Submit) => self.submit
                .clone()
                .map(|route| RegisteredRoute::Write(WriteRoute::Submit(route))),
            Some(Verb::Erase) => self.erase
                .clone()
                .map(|route| RegisteredRoute::Write(WriteRoute::Erase(route))),
            Some(Verb::Hold | Verb::Unhold) => self.hold
                .clone()
                .map(|route| RegisteredRoute::Write(WriteRoute::Hold(route))),
            Some(Verb::Handoff) => self.handoff
                .clone()
                .map(|route| RegisteredRoute::Write(WriteRoute::Handoff(route))),
            Some(Verb::Changes) => self.changes
                .clone()
                .map(|route| RegisteredRoute::Read(ReadRoute::Changes(route))),
            _ => None,
        }
        .ok_or_else(|| call.error(unsupported_status("adapter.command", "Flight operation is not supported")))?;
        if serving_admission.is_none() {
            principal.authorize_database(call.database_name(), route.access())
                .map_err(|error| call.error(pre_anomaly(error)))?;
        }
        let first = retain_frame(first, call.memory(), 32).map_err(|error| call.error(error))?;
        if let Some(ingress) = &self.ingress {
            crate::protocol::verb_from_frame(&first).map_err(|error| call.error(error))?;
            if !metadata.contains_key("x-xtdb-database") {
                return Err(call.error(invalid_request_status("A pool adapter request requires x-xtdb-database")));
            }
            if serving_admission.as_ref().is_some_and(|scope| scope.pool() != ingress.pool()) {
                return Err(call.error(forbidden_status("The workload grant names another pool")));
            }
        }
        let unbound = AdapterCall {
            clock: call.runtime_clock(),
            database: (),
            principal,
            cancellation: call.cancellation().clone(),
            serving_admission,
            writer_epoch,
        };
        let memory = call.memory().clone();
        let retain_requests = |requests: Streaming<FlightData>| -> Output<FlightData> {
            Box::pin(requests.map(move |frame| {
                let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
                retain_frame(frame, &memory, 32)
            }))
        };
        match route {
            RegisteredRoute::Read(route) => {
                let database = match &self.ingress {
                    Some(ingress) => ReadAttachment::Reader(ingress.reader(call.database_name(), &unbound.principal).await
                        .map_err(|error| call.error(pre_anomaly(error)))?),
                    None => ReadAttachment::Catalog(call.attachment().map_err(pre)?),
                };
                let admitted = unbound.bind(database).map_err(|error| call.error(pre_anomaly(error)))?;
                let requests = retain_requests(requests);
                match route {
                    ReadRoute::Read(route) => self.adapter_read_exchange(call, route, admitted, first, requests).await,
                    ReadRoute::Changes(route) => self.adapter_changes_exchange(call, route, admitted, first, requests).await,
                }
            }
            RegisteredRoute::Write(route) => {
                let mut requests = requests;
                let mut prefetched = None;
                if matches!(route, WriteRoute::Erase(_)) && unbound.writer_epoch.is_none()
                    && let Some(ingress) = &self.ingress
                {
                    if crate::protocol::verb_from_frame(&first).map_err(|error| call.error(error))? != Verb::Erase {
                        return Err(call.error(unsupported_status("adapter.command", "expected adapter Erase command")));
                    }
                    let Some(frame) = requests.message().await.map_err(|error| call.error(pre(error)))? else {
                        return Err(call.error(invalid_request_status("missing adapter Erase request")));
                    };
                    let request_frame = retain_frame(frame, call.memory(), 32).map_err(|error| call.error(error))?;
                    let decoded = proto::EraseRequest::decode(request_frame.app_metadata.as_ref())
                        .map_err(|error| call.error(invalid_request_status(format!("invalid adapter control message: {error}"))))?;
                    let decoded_db = uuid::Uuid::from_slice(&decoded.database_id).map(|id| DatabaseId(*id.as_bytes())).unwrap_or(DatabaseId([0; 16]));
                    let short_circuit = match lower_erase(&unbound.principal, &decoded) {
                        Ok(erase) => match ingress.erase_preflight(call.database_name(), &unbound.principal, &erase).await {
                            Ok((_, Ok(ErasePreflight::Proceed))) => None,
                            Ok((db_id, Ok(ErasePreflight::Settled(erased)))) => {
                                Some((DatabaseId(*db_id.0.as_bytes()), format_erase_recorded(&decoded.database_id, erased)))
                            }
                            Ok((db_id, Err(error))) => Some((DatabaseId(*db_id.0.as_bytes()), Err(refusal_of(&error)))),
                            Err(error) => return Err(call.error(pre_anomaly(error))),
                        },
                        Err(reason) => Some((decoded_db, Err(reason))),
                    };
                    if let Some((bound, outcome)) = short_circuit {
                        let rest: Output<FlightData> = Box::pin(
                            futures::stream::once(std::future::ready(Ok(request_frame))).chain(retain_requests(requests)),
                        );
                        let mut frames = erase_exchange(bound, PreflightErase(Mutex::new(Some(outcome))), first, rest)
                            .map_err(|error| call.error(error))?;
                        let headers = call.response_metadata().map_err(pre)?;
                        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
                            while let Some(frame) = next_frame(call.as_ref(), &mut frames, RefusalEffect::NotApplied).await? {
                                yield retain_frame(frame, call.memory(), 1)?;
                            }
                        });
                        let mut response = Response::new(stream);
                        *response.metadata_mut() = headers;
                        return Ok(response);
                    }
                    prefetched = Some(request_frame);
                }
                let (database, hold) = if let Some(ingress) = &self.ingress {
                    let purpose = match route {
                        WriteRoute::Erase(_) if unbound.writer_epoch.is_none() => WriterPurpose::Erasure,
                        _ => WriterPurpose::Serving,
                    };
                    match ingress.writer(call.database_name(), &unbound.principal, call.origin(), purpose).await
                        .map_err(|error| call.error(pre_anomaly(error)))?
                    {
                        WriterTarget::Local { catalog, hold } => (call.attachment_named(&catalog).map_err(pre)?, Some(hold)),
                        WriterTarget::Peer(peer) => {
                            let mut prefix = vec![first];
                            if let Some(frame) = prefetched { prefix.push(frame); }
                            return relay_exchange(call, peer, metadata, prefix, requests).await;
                        }
                    }
                } else {
                    (call.attachment().map_err(pre)?, None)
                };
                let admitted = unbound.bind(database).map_err(|error| call.error(pre_anomaly(error)))?;
                let requests: Output<FlightData> = match prefetched {
                    Some(frame) => Box::pin(futures::stream::once(std::future::ready(Ok(frame))).chain(retain_requests(requests))),
                    None => retain_requests(requests),
                };
                let response = match route {
                    WriteRoute::Submit(route) => self.adapter_submit_exchange(call, route, admitted, first, requests).await,
                    WriteRoute::Erase(route) => self.adapter_erase_exchange(call, route, admitted, first, requests).await,
                    WriteRoute::Hold(route) => self.adapter_hold_exchange(call, route, admitted, first, requests).await,
                    WriteRoute::Handoff(route) => self.adapter_handoff_exchange(call, route, admitted, first, requests).await,
                }?;
                Ok(response.map(|stream| -> Output<FlightData> {
                    Box::pin(stream.map(move |frame| {
                        let _hold = &hold;
                        frame
                    }))
                }))
            }
        }
    }

    async fn adapter_read_exchange(
        &self,
        call: Call<D>,
        route: Arc<dyn AdapterRoute<D>>,
        admitted: AdapterReadCall<D>,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted);
        // The protocol encoder consumes one checked page per frame. Its custody view goes to the same frame.
        let delivery = Arc::new(Mutex::new(None));
        let published_delivery = delivery.clone();
        let scoped = admitted.writer_epoch.is_some();
        let reading = Arc::new(admitted);
        let mut frames = read_exchange(
            bound,
            move |request| async move {
                reading.bound_scope().await?;
                let read = match route.read(&reading, request).await {
                    Ok(read) => read,
                    Err(reason) => {
                        reading.bound_scope().await?;
                        return Err(reason);
                    }
                };
                let view = read.delivery;
                let chunks = read.chunks.then(move |chunk| {
                    let reading = Arc::clone(&reading);
                    let view = Arc::clone(&view);
                    let published_delivery = Arc::clone(&published_delivery);
                    async move {
                        let snapshot = reading.clock.runtime_now();
                        reading.bound_scope_after_snapshot(snapshot).await?;
                        let page = chunk?;
                        *published_delivery.lock().unwrap() = Some(view);
                        Ok(page)
                    }
                });
                Ok(Box::pin(chunks) as ReadStream)
            },
            first,
            requests,
        )
        .map_err(|error| call.error(error))?;

        let read_ext = |error| status_from_external(error, RefusalEffect::NotApplied);
        let schema = next_frame(call.as_ref(), &mut frames, RefusalEffect::NotApplied)
            .await?
            .ok_or_else(|| call.error(internal_status("Missing adapter reply schema", RefusalEffect::NotApplied)))?;
        let first = next_frame(call.as_ref(), &mut frames, RefusalEffect::NotApplied)
            .await?
            .ok_or_else(|| call.error(internal_status("Missing adapter read reply", RefusalEffect::NotApplied)))?;
        let first_view = delivery.lock().unwrap().take();
        let (headers, cutoff, first_grant) = match &first_view {
            Some(view) => {
                let grant = read_grant(call.as_ref(), view.as_ref()).await?;
                let (headers, cutoff) = call
                    .delivery_headers(grant.transport(), true)
                    .map_err(|error| call.error(read_ext(error)))?;
                (headers, cutoff, Some(grant))
            }
            None => (call.response_metadata().map_err(read_ext)?, None, None),
        };
        let raw = async_stream::try_stream! {
            yield retain_frame(schema, call.memory(), 1)?;
            if first_grant.is_some() || !scoped {
                database.check(call.as_ref())?;
            }
            if let Some(grant) = first_grant {
                call.handoff(grant.into_transport(), cutoff)?;
            }
            yield retain_frame(first, call.memory(), 1)?;
            while let Some(frame) = next_frame(call.as_ref(), &mut frames, RefusalEffect::NotApplied).await? {
                let view = delivery.lock().unwrap().take();
                if let Some(view) = view {
                    let grant = read_grant(call.as_ref(), view.as_ref()).await?;
                    database.check(call.as_ref())?;
                    call.handoff(grant.into_transport(), cutoff)?;
                }
                yield retain_frame(frame, call.memory(), 1)?;
            }
        };
        let stream: Output<FlightData> = Box::pin(
            raw.map(|item| item.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))),
        );
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    async fn adapter_submit_exchange(
        &self,
        call: Call<D>,
        route: Arc<dyn AdapterSubmitRoute<D>>,
        admitted: AdapterWriteCall<D>,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        crate::protocol::verb_from_frame(&first).map_err(|error| call.error(error))?;
        let database = admitted.database.clone();
        let binding = call.cancellation()
            .run_until_cancelled(async {
                admitted.bound_scope().await?;
                let binding = route.bind_writer(&admitted).await;
                admitted.bound_scope().await?;
                let binding = binding?;
                match admitted.writer_epoch {
                    Some(epoch) if epoch != binding.epoch.0 => {
                        Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced { epoch: Some(binding.epoch.0) }))
                    }
                    _ => Ok(binding),
                }
            })
            .await
            .ok_or_else(|| call.error(cancelled_status(RefusalEffect::NotApplied)))?;
        let backend = AdmittedSubmit {
            call: admitted,
            route,
            binding,
        };
        let frames =
            submit_exchange(backend, first, requests).map_err(|error| call.error(error))?;
        self.checked_response(call, move |call| call.check_attachment(&database), frames, RefusalEffect::MayHaveApplied)
    }
}

impl<D: AdapterAttachment> AdapterServer<D> {
    async fn adapter_erase_exchange(
        &self,
        call: Call<D>,
        route: Arc<dyn AdapterEraseRoute<D>>,
        admitted: AdapterWriteCall<D>,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted);
        let backend = AdmittedErase { call: admitted, route };
        let frames =
            erase_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
        self.checked_response(call, move |call| call.check_attachment(&database), frames, RefusalEffect::MayHaveApplied)
    }
}

impl<D: AdapterAttachment> AdapterServer<D> {
    async fn adapter_lifecycle_exchange(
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

    fn adapter_watch_session(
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
                    credentials.authenticate_subscription(chain)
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

    async fn adapter_heads_exchange(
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

    async fn adapter_hold_exchange(
        &self,
        call: Call<D>,
        route: Arc<dyn AdapterHoldRoute<D>>,
        admitted: AdapterWriteCall<D>,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted);
        let backend = AdmittedHold { call: admitted, route };
        let frames =
            hold_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
        self.checked_response(call, move |call| call.check_attachment(&database), frames, RefusalEffect::MayHaveApplied)
    }
}

impl<D: AdapterAttachment> AdapterServer<D> {
    async fn adapter_handoff_exchange(
        &self,
        call: Call<D>,
        route: Arc<dyn AdapterHandoffRoute<D>>,
        admitted: AdapterWriteCall<D>,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted);
        let backend = AdmittedHandoff { call: admitted, route };
        let frames =
            handoff_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
        self.checked_response(call, move |call| call.check_attachment(&database), frames, RefusalEffect::MayHaveApplied)
    }

    async fn adapter_changes_exchange(
        &self,
        call: Call<D>,
        route: Arc<dyn AdapterChangesRoute<D>>,
        admitted: AdapterReadCall<D>,
        first: FlightData,
        requests: Output<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = admitted.database.clone();
        let bound = route.database_id(&admitted);
        let backend = AdmittedChanges { call: admitted, route, pool: self.ingress.is_some() };
        let frames =
            changes_exchange(bound, backend, first, requests).map_err(|error| call.error(error))?;
        self.checked_response(call, move |call| database.check(call), frames, RefusalEffect::NotApplied)
    }

    async fn adapter_changes_many_exchange(
        &self,
        mut call: Call<D>,
        principal: Arc<Principal>,
        first: FlightData,
        requests: Streaming<FlightData>,
    ) -> Result<Response<Output<FlightData>>, Status> {
        if self.changes.is_none() {
            return Err(call.error(unsupported_status("adapter.command", "Flight operation is not supported")));
        }
        let pre = |error| status_from_external(error, RefusalEffect::NotApplied);
        let pre_anomaly = |error| status_from_anomaly(error, RefusalEffect::NotApplied);
        let first = retain_frame(first, call.memory(), 32).map_err(|error| call.error(error))?;
        let (source, local_check) = match &self.ingress {
            Some(ingress) => (ChangesManySource::Pool(Arc::clone(ingress)), None),
            None => {
                principal
                    .authorize_database(call.database_name(), DatabaseAccess::Read)
                    .map_err(|error| call.error(pre_anomaly(error)))?;
                let database = call.attachment().map_err(pre)?;
                (ChangesManySource::Local(Arc::clone(&database)), Some(database))
            }
        };
        let memory = call.memory().clone();
        let requests: Output<FlightData> = Box::pin(requests.map(move |frame| {
            let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
            retain_frame(frame, &memory, 32)
        }));
        let backend = NodeChangesMany {
            clock: call.runtime_clock(),
            principal,
            cancellation: call.cancellation().clone(),
            source,
            resident: Mutex::new(BTreeMap::new()),
        };
        let frames = changes_many_exchange(backend, first, requests).map_err(|error| call.error(error))?;
        self.checked_response(
            call,
            move |call| match &local_check {
                Some(database) => call.check_attachment(database),
                None => Ok(()),
            },
            frames,
            RefusalEffect::NotApplied,
        )
    }

    fn checked_response(
        &self,
        call: Call<D>,
        check: impl Fn(&dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>) -> Result<(), Status> + Send + 'static,
        mut frames: futures::stream::BoxStream<'static, Result<FlightData, Status>>,
        post_effect: RefusalEffect,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let headers = call.response_metadata().map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            while let Some(frame) = next_frame(call.as_ref(), &mut frames, post_effect).await? {
                check(call.as_ref()).map_err(|error| call.error(status_from_external(error, post_effect)))?;
                yield retain_frame_with_effect(frame, call.memory(), 1, post_effect)?;
            }
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

async fn relay_exchange<D: AdapterAttachment>(
    call: Call<D>, peer: Box<dyn rtdb_cell::peer::Transport>, metadata: MetadataMap,
    prefix: Vec<FlightData>, mut requests: Streaming<FlightData>,
) -> Result<Response<Output<FlightData>>, Status> {
    use arrow_flight::flight_service_client::FlightServiceClient;
    use hyper_util::rt::TokioIo;
    use tonic::transport::Endpoint;

    let connector = std::sync::Mutex::new(Some(peer));
    let channel = Endpoint::from_static("http://adapter-relay")
        .connect_with_connector(tower::service_fn(move |_| {
            let peer = connector.lock().expect("relay connector lock").take();
            std::future::ready(peer.map(TokioIo::new).ok_or_else(|| std::io::Error::other("The relay closed")))
        })).await.map_err(|_| call.error(unavailable_status("The writer relay did not connect", RefusalEffect::NotApplied)))?;
    let memory = Arc::clone(call.memory());
    let frames = async_stream::stream! {
        for frame in prefix {
            yield frame;
        }
        while let Ok(Some(frame)) = requests.message().await {
            let Ok(frame) = retain_frame(frame, &memory, 1) else { break };
            yield frame;
        }
    };
    let mut request = Request::new(frames);
    for header in ["authorization", rtdb_auth::CAPABILITY_CHAIN_HEADER, "x-xtdb-database", wire::WRITER_EPOCH_HEADER] {
        if let Some(value) = metadata.get(header) {
            request.metadata_mut().insert(header, value.clone());
        }
    }
    let mut flight = FlightServiceClient::new(channel);
    let response = call.cancellation().run_until_cancelled(flight.do_exchange(request)).await
        .ok_or_else(|| call.error(cancelled_status(RefusalEffect::MayHaveApplied)))?
        .map_err(|error| call.error(status_from_external(error, RefusalEffect::MayHaveApplied)))?;
    Ok(response.map(|frames| -> Output<FlightData> {
        Box::pin(frames.map(move |frame| {
            let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::MayHaveApplied))?;
            retain_frame_with_effect(frame, call.memory(), 1, RefusalEffect::MayHaveApplied)
        }))
    }))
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

async fn read_grant<D: AdapterAttachment>(
    call: &dyn ExchangeCall<D, Principal, DeliveryGrant, DeliveryCutoff>,
    view: &dyn AdapterReadDelivery,
) -> Result<AdapterReadGrant, Status> {
    let grant = call.cancellation()
        .run_until_cancelled(view.grant(call.cancellation()))
        .await
        .ok_or_else(|| call.error(cancelled_status(RefusalEffect::NotApplied)))?
        .map_err(|error| call.error(status_from_anomaly(error, RefusalEffect::NotApplied)))?;
    if !grant.is_bounded() {
        return Err(call.error(unavailable_status(
            "The adapter read has no delivery fence",
            RefusalEffect::NotApplied,
        )));
    }
    Ok(grant)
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
    use crate::protocol::read_refusal_frame;
    use rtdb_tx::adapter_request::Value;

    use super::*;

    #[test]
    fn an_expired_cursor_names_the_last_restore_below_the_floor_or_confirms_there_was_none() {
        use proto::refusal::cursor_expired::Restores;

        let restore = rtdb_session::feeds::ExpiredRestore { cap: 3, at: 10, cap_time: Some(rtdb_value::timestamp::Timestamp(300)) };
        let floor = proto::Cut { database_id: bytes::Bytes::from_static(&[1; 16]), position: 12, time_micros: Some(1_200) };
        let Reason::CursorExpired(missed) = cursor_expired(floor.clone(), Some(restore)) else { panic!("a cursor below the floor expires") };
        assert_eq!(missed.floor, Some(floor.clone()), "the floor's cut carries its batch time");
        assert_eq!(missed.restores, Some(Restores::LastRestore(proto::ChangesRestored {
            cap: Some(3), at: Some(10), cap_time_micros: Some(300),
        })));
        let Reason::CursorExpired(none) = cursor_expired(floor, None) else { panic!("a cursor below the floor expires") };
        assert_eq!(none.restores, Some(Restores::NoRestore(proto::Empty {})), "a confirmed absence is not a missing answer");
    }

    #[test]
    fn an_unwritten_cut_and_a_pending_seal_have_distinct_wire_refusals() {
        let database = DatabaseId([3; 16]);
        let cut = proto::Cut { database_id: database.to_wire(), position: 7, time_micros: None };
        let error = Anomaly::new(rtdb_value::error::AnomalyCategory::NotFound, rtdb_value::error::CUT_UNSEALABLE, "Unwritten cut")
            .with_context("position", cut.position.into());
        let wire_reason = |reason| {
            let frame = read_refusal_frame(database, reason).unwrap();
            let reply = proto::ReadReply::decode(frame.app_metadata).unwrap();
            let Some(proto::read_reply::Outcome::Refusal(refused)) = reply.outcome else { panic!("expected refusal") };
            refused.reason.unwrap()
        };
        for at in [Some(cut.position), None] {
            assert_eq!(wire_reason(read_cut_refusal(database, at, &error)),
                Reason::CutUnsealable(proto::refusal::CutUnsealable { cut: Some(cut.clone()) }));
        }
        assert_eq!(wire_reason(sealed_exactly(None, &cut).unwrap_err()),
            Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut) }));
    }

    #[test]
    fn a_read_estimate_reports_the_seeks_decoded_work_beside_a_complete_scan() {
        use proto::{physical_read_estimate::Estimate, work_bound::Bound};

        let table = rtdb_value::id::TableRef::new("public", "bytes");
        let ranged = |limit| proto::ReadRange {
            range: Some(proto::KeyRange {
                table: Some(proto::Table { schema: "public".into(), name: "bytes".into() }),
                start: bytes::Bytes::new(),
                end: None,
            }),
            after: None,
            reverse: false,
            limit,
        };
        let request = ReadRequest { ranges: vec![ranged(2), ranged(0)], preparation_estimate: true, ..Default::default() };
        let work = |versions| AdapterWork {
            scan: Some(rtdb_session::feeds::AdapterScanWork { files: 2, versions }),
            ordered_pages: 1,
            ordered_versions: 3,
        };
        let scanned = BTreeMap::from([(table.clone(), work(Some(5)))]);
        let Some(Estimate::Compared(compared)) = preparation(&request, &scanned).estimate else { panic!("the catalog counts every version") };
        assert_eq!(compared.row_upper_bound, 2 + 5, "a limit of two, then the versions an unlimited page can return at most");
        let scan = compared.scan.unwrap();
        assert_eq!(scan.versions.unwrap().bound, Some(Bound::Exact(5)));
        assert_eq!(scan.blocks.unwrap().bound, Some(Bound::LowerBound(2)), "each file has at least one page");
        assert_eq!(scan.object_bytes.unwrap().bound, Some(Bound::Unknown(proto::Empty {})), "residency is not guessed");
        let ordered = compared.ordered.unwrap();
        assert_eq!(ordered.blocks.unwrap().bound, Some(Bound::Exact(1)), "the pages the seeks decoded");
        assert_eq!(ordered.versions.unwrap().bound, Some(Bound::Exact(3)), "the versions those pages and the live segments hold");
        assert_eq!(ordered.retained_bytes.unwrap().bound, Some(Bound::UpperBound(rtdb_session::feeds::ADAPTER_READ_BYTES)));

        let uncounted = BTreeMap::from([(table, work(None))]);
        assert_eq!(preparation(&request, &uncounted).estimate, Some(Estimate::Unavailable(proto::Empty {})));
    }

    #[test]
    fn a_zero_limit_takes_the_default_page_or_the_whole_range_when_streaming() {
        assert_eq!(page_limit(0, false), Some(DEFAULT_READ_LIMIT));
        assert_eq!(page_limit(0, true), None);
        assert_eq!(page_limit(3, true), std::num::NonZeroUsize::new(3));
    }

    #[test]
    fn keys_only_rows_carry_no_payload() {
        let origin = rtdb_session::feeds::AdapterOrigin { database: None, position: 1 };
        let batch = read_rows(&[(b"k".to_vec(), Value::Counter(3), origin)], true).unwrap();
        let row = batch.get(0).unwrap();
        assert_eq!((row.key, row.value, row.counter), (b"k".as_slice(), None, None));
        let full = read_rows(&[(b"k".to_vec(), Value::Counter(3), origin)], false).unwrap();
        assert_eq!(full.get(0).unwrap().counter, Some(3));
    }

    #[tokio::test]
    async fn node_read_page_carries_the_observed_census_register_version_and_digest() {
        use rtdb_auth::{AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport};
        use rtdb_format::census::{CensusGroup, CensusRegister};
        use rtdb_value::coord::TimedCut as Cut;
        use rtdb_session::feeds::{
            AdapterChanges, AdapterChangesRequest, AdapterRange, AdapterReadEvidence, AdapterReader, AdapterRows,
        };
        use rtdb_value::{coord::Cut as Basis, timestamp::Timestamp};

        struct NoHttp;
        #[async_trait::async_trait]
        impl HttpTransport for NoHttp {
            async fn request(&self, _: HttpRequest) -> rtdb_value::error::Result<HttpResponse> {
                Err(Anomaly::fault("test/http", "Unexpected HTTP request"))
            }
        }

        struct NoDelivery;
        #[async_trait::async_trait]
        impl AdapterReadDelivery for NoDelivery {
            async fn grant(&self, _: &CancellationToken) -> rtdb_value::error::Result<AdapterReadGrant> {
                unreachable!()
            }
        }

        struct FixedRegister {
            database: [u8; 16],
            register: CensusRegister,
        }

        #[async_trait::async_trait]
        impl AdapterReader for FixedRegister {
            async fn adapter_read(
                &self, _: Vec<AdapterRange>, _: Option<u64>, _: AdapterReadEvidence, _: &CancellationToken,
            ) -> rtdb_value::error::Result<(AdapterRows, Arc<dyn AdapterReadDelivery>)> {
                let rows = AdapterRows {
                    cut: Cut { basis: Basis::new(self.database, 4), system_time: Timestamp(400) },
                    register: self.register.clone(),
                    ranges: Vec::new(),
                    frame_digest: None,
                    exact_seal: None,
                    work: BTreeMap::new(),
                };
                Ok((rows, Arc::new(NoDelivery)))
            }

            async fn adapter_changes(&self, _: AdapterChangesRequest, _: &CancellationToken) -> rtdb_value::error::Result<AdapterChanges> {
                unreachable!()
            }

            async fn adapter_wait_applied(&self, _: u64, _: &CancellationToken) -> rtdb_value::error::Result<()> {
                unreachable!()
            }
        }

        #[async_trait::async_trait]
        impl Adapter for FixedRegister {
            async fn adapter_writer(&self, _: &CancellationToken) -> rtdb_value::error::Result<rtdb_tx::adapter_request::AdapterWriter> {
                unreachable!()
            }
            async fn adapter_submit(
                &self, _: u64, _: [u8; 32], _: rtdb_tx::adapter_request::Submit, _: rtdb_tx::adapter_request::SubmitSeal,
                _: Option<Timestamp>, _: &CancellationToken,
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
                Ok(())
            }
        }

        impl AdapterAttachment for FixedRegister {
            fn database_id(&self) -> [u8; 16] { self.database }
            fn adapter(&self) -> &dyn Adapter { self }
        }

        let register = CensusRegister::new(5, vec![
            CensusGroup { name: "alpha".into(), prefix: b"a/".to_vec() },
            CensusGroup { name: "beta".into(), prefix: b"b/".to_vec() },
        ]).unwrap();
        let auth = Authenticator::open(
            AuthConfig::default(), MemoryBudget::new(1 << 20), Arc::new(rtdb_testkit::TestHostClock), Arc::new(NoHttp),
        ).await.unwrap();
        let call = AdapterCall {
            clock: &rtdb_testkit::TestHostClock,
            database: ReadAttachment::Catalog(Arc::new(FixedRegister { database: [9; 16], register: register.clone() })),
            principal: auth.authenticate_trusted("reader").unwrap(),
            cancellation: CancellationToken::new(),
            serving_admission: None,
            writer_epoch: None,
        };
        let mut read = NodeRead.read(&call, ReadRequest::default()).await.unwrap();
        let (page, _) = read.chunks.next().await.unwrap().unwrap();
        assert_eq!(page.register_version, register.version());
        assert_eq!(page.register_digest.as_ref(), &register.digest());
    }
}
