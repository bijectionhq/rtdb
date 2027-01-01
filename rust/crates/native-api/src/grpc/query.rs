//! Stateless `rtdb.v1` query execution and streaming delivery.

use rtdb_grpc::flight::arrow as wire;
use rtdb_grpc::{attempt::AttemptError, status};
use std::sync::Arc;

use arrow_buffer::Buffer;
use futures::TryStreamExt as _;
use prost::Message;
use rtdb_auth::Right;
use rtdb_budget::memory::MemoryBudget;
use rtdb_database::{held_read::HeldRead, read_progress::InflightBasis};
use rtdb_adapter_feeds::read_tokens::{ReadTokenIssuer, ReadTokens};
use rtdb_columnar::{FundedBatch, arguments::{ArgumentBatch, ArgumentLimits}};
use rtdb_history::attachment::read_selector::ReadSelector;
use rtdb_domain::claim::{evidence::{ClaimEvidence}, footprint::ClaimFootprint};
use rtdb_adapter_feeds::read_capture::ReadCut;
use rtdb_session::{
    Admitted, AdmittedQuery, HeldJudgement, ResultCursor, SharedPlans, StatementAdmission, StatementTime,
    node_runtime::Database,
    restart::{LostFile, Snapshot, loss_judged_by, on_newest_root},
};
use {rtdb_storage_encoding::coord::{Cut as Basis, PageToken}, rtdb_value::{error::{Anomaly, Result as ValueResult}, timestamp::Timestamp}, rtdb_domain::scope::{ScopeFilter}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use tonic::{Response, Status};

use rtdb_wire::told::field::{present, Refused};
use rtdb_adapter_api::v1 as proto;
use rtdb_adapter_api::v1::query_request::{Identity, Selector};

use crate::{
    capability_names::{CLEAR_RANK_INPUT, RANKED_ARTEFACT_READINESS},
    grpc::cursor_expired,
    grpc::{
        replica::ExactReplicaAttachment,
        session_service::{NativeCall, NativeService, Output, placement_changed, query_ipc},
    },
    transact::lost,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_cut;
use page_cut::{PageCut, page_cut};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query_step;
use query_step::{ClaimSource, LateStatus, PageRows};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query_w29_step;
use query_w29_step::RankRefusal;
mod sent_rows;
use sent_rows::SentRows;

fn decode_query_arguments(bytes: Buffer, memory: &Arc<MemoryBudget>) -> ValueResult<ArgumentBatch> {
    let stream = rtdb_ipc::OwnedStream::read_buffer(bytes, memory)?;
    let [batch] = stream.pages() else {
        return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_REQUEST, "Parameters require exactly one Arrow batch"));
    };
    if !query_step::is_single_row(batch.as_record_batch().num_rows()) {
        return Err(Anomaly::from_code(crate::errors::RTDB_INVALID_REQUEST, "Parameters require exactly one row"));
    }
    ArgumentBatch::from_funded(batch.clone(), memory, ArgumentLimits::single_row())
}

/// What a reader has proved before a ranked read. A request says each of them, because a lost one would ask for less proof.
#[derive(Clone, Copy)]
struct RankChecks {
    clear_input: bool,
    artefacts: bool,
}

impl RankChecks {
    fn of(query: &rtdb_adapter_api::v1::QueryRequest) -> Result<Self, Refused> {
        Ok(Self {
            clear_input: present("query.require_clear_rank_input", query.require_clear_rank_input)?,
            artefacts: present("query.verify_ranked_artefacts", query.verify_ranked_artefacts)?,
        })
    }
}

fn statement_text(queries: &[proto::tables::Query]) -> Result<&str, Status> {
    proto::tables::Query::statement_text(queries).ok_or_else(|| status::incorrect("Expected a single SQL statement"))
}

fn fingerprint(query: &rtdb_adapter_api::v1::QueryRequest) -> [u8; 32] {
    let mut hash = Sha256::new();
    let target = rtdb_adapter_api::v1::QueryRequest {
        identity: query.identity.clone(),
        selector: query.selector.clone(),
        ..Default::default()
    };
    hash.update(Sha256::digest(target.encode_to_vec()));
    for item in &query.queries { hash.update(Sha256::digest(item.encode_to_vec())); }
    if let Some(params) = &query.params_ipc {
        hash.update(Sha256::digest(params));
    }
    hash.update([query.track.into()]);
    hash_flags(&mut hash, query);
    hash.finalize().into()
}

fn hash_flags(hash: &mut Sha256, query: &proto::QueryRequest) {
    let (clear, position, ranked) = query_step::fingerprint_flags(
        query.require_clear_rank_input, query.observe_applied_position, query.verify_ranked_artefacts,
    );
    if clear { hash.update(b"clear-rank-input"); }
    if position { hash.update(b"observe-applied-position"); }
    if ranked { hash.update(b"ranked-artefact-readiness"); }
}

enum QueryTarget {
    Catalog(Arc<Database>),
    ExactReplica(ExactReplicaAttachment),
}

impl QueryTarget {
    fn resources(&self, call: &NativeCall) -> (Arc<MemoryBudget>, Option<&rtdb_database::serving::HostedDatabase>) {
        match self {
            Self::Catalog(database) => (Arc::clone(call.memory()), Some(database.serving().placed().as_ref())),
            Self::ExactReplica(replica) => (Arc::clone(&replica.memory), None),
        }
    }

    /// Whether an execution that has no page to hand on may still hold the rows it read under `inflight`.
    async fn check_erased_since(&self, inflight: &InflightBasis, cancellation: &CancellationToken) -> ValueResult<()> {
        match self {
            Self::Catalog(database) => database.serving().placed().check_erased_since(inflight, cancellation).await.map(drop),
            Self::ExactReplica(replica) => replica.read.clear_erased_since(inflight, cancellation).await.map(drop),
        }
    }

    /// Whether the newest root still reads the file that a read lost. An exact replica serves one cut and knows no newer root.
    async fn still_reads(&self, lost: LostFile) -> ValueResult<bool> {
        match self {
            Self::Catalog(database) => rtdb_session::restart::still_reads(database.serving().placed().handle(), &lost).await,
            Self::ExactReplica(_) => Ok(true),
        }
    }
}

/// The selection and authority obtained from the request and its continuation, before admitting the read.
struct CatalogStart {
    scope: uuid::Uuid,
    request_hash: [u8; 32],
    limit: u64,
    issuer: Option<ReadTokenIssuer>,
    continuation: Option<PageToken>,
    exact: bool,
}

/// The statement and the evidence captured from the same admitted view.
struct CatalogStatement {
    context: StatementAdmission,
    shared_plans: Option<Arc<SharedPlans>>,
    page: PageToken,
    view_cut: ReadCut,
    inflight: InflightBasis,
    held: HeldJudgement,
}

struct OpenedQuery {
    cursor: ResultCursor,
    target: QueryTarget,
    issuer: Option<ReadTokenIssuer>,
    page: PageToken,
    limit: u64,
    trailer: proto::QueryTrailer,
    inflight: InflightBasis,
    held: HeldJudgement,
}

impl OpenedQuery {
    async fn check_output(&mut self, service: &NativeService, call: &NativeCall) -> Result<(), Status> {
        check_issuer(self.issuer.as_ref()).await?;
        self.cursor.check_context().await.map_err(rtdb_wire::grpc::anomaly)?;
        service.check_target_delivery(call, &self.target, &self.inflight).await
    }

    async fn finish_page(&mut self, skip: u64, service: &NativeService, call: &NativeCall) -> Result<(), Status> {
        query_step::page_end(skip).ok_or_else(cursor_expired)?;
        self.check_output(service, call).await
    }

    fn frame_database(&self) -> bytes::Bytes {
        query_step::frame_identity(&self.trailer.basis, self.page.basis.database_id())
            .map_or_else(bytes::Bytes::new, |id| bytes::Bytes::copy_from_slice(&id))
    }
}

/// The running cut and row digest belong to one response, including its prefetched batch.
struct PageEncoder {
    database_id: bytes::Bytes,
    schema: wire::OwnedSchema,
    memory: Arc<MemoryBudget>,
    encoder: wire::Encoder,
    skip: u64,
    remaining: u64,
    passed: Option<SentRows>,
    first: Option<Option<FundedBatch>>,
}

impl PageEncoder {
    fn start(
        opened: &OpenedQuery, first: Option<FundedBatch>, schema: wire::OwnedSchema,
        memory: Arc<MemoryBudget>, encoder: wire::Encoder,
    ) -> Self {
        Self {
            database_id: opened.frame_database(), schema, memory, encoder, skip: opened.page.offset, remaining: opened.limit,
            passed: query_step::is_paged(opened.limit).then(SentRows::default),
            first: Some(first),
        }
    }

    fn encode(&mut self, batch: &FundedBatch, expected: &[u8; 32]) -> Result<(Vec<rtdb_adapter_api::v1::QueryFrame>, bool), Status> {
        let PageCut { discard, take, skip, remaining, arrives, more } = page_cut(batch.num_rows() as u64, self.skip, self.remaining);
        self.skip = skip;
        self.remaining = remaining;
        self.check_prefix(batch, discard, arrives, expected)?;
        if take == 0 { return Ok((Vec::new(), more)); }
        let slice = batch.slice(discard as usize, take as usize).map_err(rtdb_wire::grpc::anomaly)?;
        let declared = rtdb_columnar::conform_batch(slice, &self.schema, &self.memory).map_err(rtdb_wire::grpc::anomaly)?;
        if let Some(passed) = &mut self.passed { passed.pass(declared.batch()).map_err(rtdb_wire::grpc::anomaly)?; }
        let data = self.encoder.declared_batch(&declared, &self.memory).map_err(status::map_status)?
            .into_iter().map(|frame| query_ipc(self.database_id.clone(), frame, &self.memory)).collect::<Result<Vec<_>, Status>>()?;
        Ok((data, more))
    }

    fn check_prefix(&mut self, batch: &FundedBatch, discard: u64, arrives: bool, expected: &[u8; 32]) -> Result<(), Status> {
        let Some(passed) = query_step::digest_prefix(self.passed.as_mut(), discard) else { return Ok(()) };
        let earlier = batch.slice(0, discard as usize).map_err(rtdb_wire::grpc::anomaly)?;
        let earlier = rtdb_columnar::conform_batch(earlier, &self.schema, &self.memory).map_err(rtdb_wire::grpc::anomaly)?;
        passed.pass(earlier.batch()).map_err(rtdb_wire::grpc::anomaly)?;
        if query_step::order_changed(arrives.then(|| passed.digest() == *expected)) { return Err(page_order_changed()); }
        Ok(())
    }

    async fn next_encoded(
        &mut self, opened: &mut OpenedQuery, service: &NativeService, call: &NativeCall,
    ) -> Result<Option<(Vec<rtdb_adapter_api::v1::QueryFrame>, bool)>, Status> {
        let OpenedQuery { cursor, target, inflight, held, page, .. } = opened;
        let (target, inflight) = (&*target, &*inflight);
        service.check_target_attachment(call, target)?;
        let first = self.first.take();
        let encode = |batch: &FundedBatch| self.encode(batch, &page.sent);
        let encoded = match first {
            Some(batch) => {
                let encoded = batch.as_ref().map(|batch| cursor.encode(batch, encode)).transpose()?;
                cursor.check_context().await.map_err(rtdb_wire::grpc::anomaly)?;
                encoded
            }
            None => match held.while_served(cursor.encode_next_batch(encode), || target.check_erased_since(inflight, &call.cancellation)).await {
                Ok(encoded) => encoded.transpose()?,
                Err(lost) => return Err(rtdb_wire::grpc::anomaly(loss_judged_by(lost, &cursor.statement_read(), |lost| target.still_reads(lost)).await)),
            },
        };
        // A page may pass over many batches before it sends one.
        if query_step::pause_after_batch(encoded.as_ref().map(|(data, _)| data.len())) { rtdb_effects::yield_now().await; }
        Ok(encoded)
    }

    async fn continuation(&mut self, opened: &mut OpenedQuery, service: &NativeService) -> Result<Vec<u8>, Status> {
        // page_cut reports more only once the page has filled.
        let offset = query_step::next_offset(opened.page.offset, opened.limit).ok_or_else(|| status::incorrect("Page offset overflow"))?;
        let next = PageToken { offset, sent: self.passed.as_ref().map_or(opened.page.sent, SentRows::digest), ..opened.page };
        let issuer = opened.issuer.as_ref().ok_or_else(|| status::unsupported("query.page"))?;
        issuer.seal_page_in(&next, service.page_token_expiry()).await.map_err(rtdb_wire::grpc::anomaly)
    }
}

async fn check_issuer(issuer: Option<&ReadTokenIssuer>) -> Result<(), Status> {
    if let Some(issuer) = issuer { issuer.check_readable().await.map_err(rtdb_wire::grpc::anomaly)?; }
    Ok(())
}

fn retold_status(error: Status) -> Status {
    let typed = rtdb_wire::grpc::decode_status_anomaly(&error);
    let cause = match query_step::late_status(typed, error.code() == tonic::Code::Cancelled) {
        LateStatus::Typed(error) => error,
        LateStatus::BareCancellation => Anomaly::from_code(rtdb_session::errors::CONNECTION_CANCELLED, error.message()),
        LateStatus::Unchanged => return error,
    };
    rtdb_wire::grpc::anomaly(StatementTime::retold(cause))
}

/// A slow reader can resume after the deadline, even when the next frame is already buffered.
fn timed_frames<T: Send + 'static>(time: StatementTime, mut frames: Output<T>) -> Output<T> {
    Box::pin(async_stream::try_stream! {
        while let Some(frame) = time.run_retold_with(retold_status, frames.try_next()).await? {
            time.check().map_err(rtdb_wire::grpc::anomaly)?;
            yield frame;
        }
    })
}

impl NativeService {
    pub async fn v1_query(
        &self,
        mut call: NativeCall,
        request: rtdb_adapter_api::v1::QueryRequest,
    ) -> Result<Response<Output<rtdb_adapter_api::v1::QueryFrame>>, Status> {
        let time = call.begin_statement(self.node());
        let continues = request.page.as_ref().is_some_and(|page| query_step::resumes(page.after.len()));
        let (opened, first) = time.run_retold_with(retold_status, self.open_first_batch(&call, request)).await
            .map_err(|error| status::page_status(continues, error, rtdb_database::read_progress::page_refusal))?;
        let (memory, witnessed) = opened.target.resources(&call);
        let schema = wire::OwnedSchema::of_fields(opened.cursor.schema().fields().iter().map(|field| (field.name.as_str(), &field.data_type)), &memory).map_err(status::map_status)?;
        time.run_retold(opened.cursor.check_context()).await.map_err(rtdb_wire::grpc::anomaly)?;
        let headers = time.run_retold_with(retold_status, call.delivery_headers(witnessed)).await.map_err(status::map_status)?;
        time.check().map_err(rtdb_wire::grpc::anomaly)?;
        let stream = self.clone().query_stream(call, opened, first, schema, memory);
        let stream: Output<rtdb_adapter_api::v1::QueryFrame> = Box::pin(timed_frames(time, stream).map_err(move |error| status::page_status(continues, error, rtdb_database::read_progress::page_refusal)));
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    fn query_stream(
        self, call: NativeCall, mut opened: OpenedQuery, first: Option<FundedBatch>,
        schema: wire::OwnedSchema, memory: Arc<MemoryBudget>,
    ) -> Output<proto::QueryFrame> {
        Box::pin(async_stream::try_stream! {
            let encoder = wire::Encoder::new(&schema, &memory).map_err(status::map_status)?;
            let schema_frame = query_ipc(opened.frame_database(), wire::schema_data(&schema, &memory).map_err(status::map_status)?, &memory)?;
            self.check_target_delivery(&call, &opened.target, &opened.inflight).await?;
            yield schema_frame;
            let mut rows = PageEncoder::start(&opened, first, schema, memory, encoder);
            while let Some((data, more)) = rows.next_encoded(&mut opened, &self, &call).await? {
                for item in data {
                    opened.check_output(&self, &call).await?;
                    yield item;
                }
                if more {
                    opened.trailer.next = Some(rows.continuation(&mut opened, &self).await?);
                    break;
                }
            }
            opened.finish_page(rows.skip, &self, &call).await?;
            yield proto::QueryFrame { database_id: opened.frame_database(), outcome: Some(proto::query_frame::Outcome::Trailer(opened.trailer)) };
        })
    }

    /// Opens the query and pulls its first batch, opening it again on the newest root while a file it reads has gone.
    /// Nothing is delivered before the first batch, so a restart never shows the caller part of an answer.
    async fn open_first_batch(
        &self,
        call: &NativeCall,
        request: rtdb_adapter_api::v1::QueryRequest,
    ) -> Result<(OpenedQuery, Option<FundedBatch>), Status> {
        let request = &request;
        on_newest_root((), |()| Snapshot::Renewed, |()| async move { ((), AttemptError::judged(self.first_batch_once(call, request.clone()).await)) })
            .await
            .map_err(rtdb_wire::grpc::anomaly)?
    }

    async fn first_batch_once(
        &self,
        call: &NativeCall,
        request: rtdb_adapter_api::v1::QueryRequest,
    ) -> Result<(OpenedQuery, Option<FundedBatch>), AttemptError> {
        let mut opened = self.open_v1_query(call, request).await?;
        let OpenedQuery { cursor, target, inflight, held, .. } = &mut opened;
        let (target, inflight) = (&*target, &*inflight);
        let first = match held.while_served(cursor.next_batch(), || target.check_erased_since(inflight, &call.cancellation)).await {
            Ok(first) => first,
            Err(lost) => return Err(loss_judged_by(lost, &cursor.statement_read(), |lost| target.still_reads(lost)).await.into()),
        };
        Ok((opened, first))
    }

    fn check_target_attachment(&self, call: &NativeCall, target: &QueryTarget) -> Result<(), Status> {
        match target {
            QueryTarget::Catalog(database) => self.check_attachment(call, database),
            QueryTarget::ExactReplica(replica) => {
                let current = self.exact_replica(call).ok_or_else(|| status::map_status(placement_changed()))?;
                if !query_step::same_enrollment(current.target == replica.target, Arc::ptr_eq(&current.read, &replica.read)) {
                    return Err(status::map_status(placement_changed()));
                }
                self.admit_exact_replica(call, &current).map(drop)
            }
        }
    }

    /// The closure check of one page of `target`'s answer and its release, asked for last: no wait lies between the rights of
    /// the caller and the page that leaves under them.
    async fn check_target_delivery(
        &self,
        call: &NativeCall,
        target: &QueryTarget,
        inflight: &InflightBasis,
    ) -> Result<(), Status> {
        match target {
            QueryTarget::Catalog(database) => {
                let _closure = database.serving().placed().clear_erased_since(inflight, &call.cancellation).await.map_err(rtdb_wire::grpc::anomaly)?;
                self.renew_caller(call).await?;
                self.check_query_delivery(call, database)
            }
            QueryTarget::ExactReplica(replica) => {
                self.check_target_attachment(call, target)?;
                let _closure = replica.read.clear_erased_since(inflight, &call.cancellation).await.map_err(rtdb_wire::grpc::anomaly)?;
                self.renew_caller(call).await?;
                self.check_target_attachment(call, target)?;
                self.admit_exact_replica(call, replica)?.check_page().map_err(rtdb_wire::grpc::anomaly)
            }
        }
    }

    fn page_token_expiry(&self) -> Timestamp {
        Timestamp(query_step::token_lapse(self.node().now().0, self.page_token_ttl.as_micros()))
    }

    /// Refuses a caller whose account or chain was withdrawn since the call was admitted.
    pub(crate) async fn renew_caller(&self, call: &NativeCall) -> Result<(), Status> {
        call.run(async { call.caller.principal.revalidate(self.node().now()).await.map_err(rtdb_wire::grpc::anomaly) }).await
    }

    /// The release of one page of `database`'s answer, once its read is still deliverable to the caller. A page that
    /// leaves after a wait renews the caller first.
    pub(crate) fn check_query_delivery(
        &self,
        call: &NativeCall,
        database: &Arc<Database>,
    ) -> Result<(), Status> {
        self.admit_attached(call, database, Right::Read)?
            .check_page()
            .map_err(rtdb_wire::grpc::anomaly)
    }

    async fn open_exact_replica_query(
        &self,
        call: &NativeCall,
        request: rtdb_adapter_api::v1::QueryRequest,
        checks: RankChecks,
        replica: ExactReplicaAttachment,
    ) -> Result<OpenedQuery, AttemptError> {
        let reader_scope = *self.admit_exact_replica(call, &replica)?.reader_scope();
        let selection = replica_selection(reader_scope, &request, checks)?;
        let request_hash = fingerprint(&request);
        let (limit, after) = page_window(request.page.as_ref())?;
        let authority = request.page.is_some().then(|| replica.read.read_tokens());
        let (continuation, issuer) = self.continued_page(authority, after, request_hash).await?;
        let now = self.node().now();
        let exact = query_step::reads_at_cut(continuation.is_some(), matches!(selection, Some(Selector::At(_))));
        let (at, clock, offset) = applied_at(&request, continuation, now)?;
        let read = replica.read.admit(at, now, &call.cancellation).await?;
        let read_cut = read.cut();
        let cut = query_step::recorded_cut(read_cut.recorded_time.map(|time| time.0), Timestamp::MIN.0);
        let clock = Timestamp(query_step::statement_clock(exact, cut, clock.0));
        let erasure = continued_erasure(continuation.as_ref(), &read)?;
        let inflight = InflightBasis::of(&read);
        let held = HeldJudgement::new(self.node().monotonic());
        let cursor = self.open_replica_statement(call, request, &replica, read, reader_scope, clock).await?;
        let page = PageToken {
            basis: read_cut.basis, clock, offset, request: request_hash, erasure, sent: continued_rows(continuation.as_ref()),
        };
        let trailer = proto::QueryTrailer { basis: Some(page.basis.into()), system_time_micros: cut, ..Default::default() };
        Ok(OpenedQuery { cursor, target: QueryTarget::ExactReplica(replica), issuer, page, limit, trailer, inflight, held })
    }

    /// Runs the statement of `request` over `read`, which the replica admitted for `reader_scope`.
    async fn open_replica_statement(
        &self,
        call: &NativeCall,
        request: rtdb_adapter_api::v1::QueryRequest,
        replica: &ExactReplicaAttachment,
        read: HeldRead,
        reader_scope: ScopeFilter,
        clock: Timestamp,
    ) -> Result<ResultCursor, AttemptError> {
        let context = self.node().admit_cell_statement(
            &call.database,
            &replica.storage,
            read,
            Arc::clone(&replica.memory),
            clock,
            &call.caller.principal,
            reader_scope,
            replica.cpu.as_ref(),
            &call.cancellation,
        )
        .await?;
        let context = context.with_traffic_lane(call.lane);
        let parameters = request
            .params_ipc
            .map(|bytes| decode_query_arguments(Buffer::from(call.retain_request_bytes(bytes)), context.memory()))
            .transpose()?;
        let types = parameters.as_ref().map_or(&[][..], ArgumentBatch::types);
        let scope = uuid::Uuid::from_bytes(replica.target.id);
        let prepared = self.plans.prepare(scope, statement_text(&request.queries)?, &context, types, None)?;
        let (cursor, _) = context
            .execute_query(&prepared, parameters.as_ref(), false)
            .await?;
        Ok(cursor)
    }

    /// The page that a query goes on from, and who seals the next one. A query without a page has neither.
    async fn continued_page(
        &self,
        authority: Option<ReadTokens>,
        after: &[u8],
        request: [u8; 32],
    ) -> Result<(Option<PageToken>, Option<ReadTokenIssuer>), AttemptError> {
        let Some(authority) = authority else { return Ok((None, None)) };
        if !query_step::resumes(after.len()) {
            return Ok((None, Some(authority.issuer().await?)));
        }
        let (page, issuer) = authority
            .resume_page_in(after, self.node().now())
            .await?;
        if page.request != request {
            return Err(status::incorrect("Continuation belongs to a different query").into());
        }
        Ok((Some(page), Some(issuer)))
    }

    async fn open_v1_query(
        &self,
        call: &NativeCall,
        request: rtdb_adapter_api::v1::QueryRequest,
    ) -> Result<OpenedQuery, AttemptError> {
        let checks = RankChecks::of(&request).map_err(lost)?;
        // A database this node does not write is read on the exact replica enrolled under its name.
        if self.node().catalog().database(&call.database).is_err()
            && let Some(replica) = self.exact_replica(call)
        {
            return self.open_exact_replica_query(call, request, checks, replica).await;
        }
        self.open_catalog_query(call, request, checks).await
    }

    async fn open_catalog_query(
        &self, call: &NativeCall, request: proto::QueryRequest, checks: RankChecks,
    ) -> Result<OpenedQuery, AttemptError> {
        let selection = stated_selection(&request)?;
        if request.scoped_hold.is_some() {
            return Err(status::unsupported("row-visibility.exact-hold").into());
        }
        let database = self.wire_attachment(call, Right::Read)?;
        let admitted = self.admit_attached(call, &database, Right::Read)?;
        let progress = catalog_access(&admitted, &request, selection, checks)?;
        let start = self.catalog_start(&database, &request, selection).await?;
        let CatalogStatement { context, shared_plans, page, view_cut, inflight, held } =
            self.catalog_statement(call, &database, &admitted, &request, &start).await?;
        let CatalogStart { scope, issuer, limit, .. } = start;
        let source = query_step::claim_source(request.track);
        let (cursor, footprint) = self.execute_catalog(call, request, context, scope, shared_plans.as_ref()).await?;
        let claim = catalog_claim(source, page, footprint, issuer.as_ref()).await?;
        let trailer = catalog_trailer(progress, view_cut, claim);
        Ok(OpenedQuery {
            cursor, target: QueryTarget::Catalog(database), issuer, page, limit, trailer, inflight, held,
        })
    }

    async fn catalog_start(
        &self, database: &Database, request: &rtdb_adapter_api::v1::QueryRequest, selection: Option<&Selector>,
    ) -> Result<CatalogStart, AttemptError> {
        let authority = if query_step::needs_tokens(request.track, request.page.is_some()) {
            Some(database.read_tokens())
        } else {
            None
        };
        let scope = uuid::Uuid::from_bytes(database.database_id());
        let request_hash = fingerprint(request);
        let (limit, after) = page_window(request.page.as_ref())?;
        let (continuation, issuer) = self.continued_page(authority, after, request_hash).await?;
        let exact = query_step::reads_at_cut(continuation.is_some(), matches!(selection, Some(Selector::At(_))));
        Ok(CatalogStart { scope, request_hash, limit, issuer, continuation, exact })
    }

    async fn catalog_statement(
        &self, call: &NativeCall, database: &Arc<Database>, admitted: &Admitted<'_>, request: &rtdb_adapter_api::v1::QueryRequest,
        start: &CatalogStart,
    ) -> Result<CatalogStatement, AttemptError> {
        let CatalogStart { continuation, exact, request_hash, .. } = *start;
        let now = self.node().now();
        let (at, clock, offset) = applied_at(request, continuation, now)?;
        let AdmittedQuery { read, cut: view_cut, .. } = admitted.query(at, now).await?;
        let cut = view_cut.recorded_time.unwrap_or(Timestamp::MIN);
        let erasure = continued_erasure(continuation.as_ref(), &read)?;
        let inflight = InflightBasis::of(&read);
        let held = HeldJudgement::new(self.node().monotonic());
        let clock = Timestamp(query_step::statement_clock(exact, cut.0, clock.0));
        let shared_plans = Some(self.node().shared_plans().clone());
        let context = self.main_statement(call, database, read, clock).await?;
        let page = PageToken {
            basis: view_cut.basis,
            clock,
            offset,
            request: request_hash,
            erasure,
            sent: continued_rows(continuation.as_ref()),
        };
        Ok(CatalogStatement { context, shared_plans, page, view_cut, inflight, held })
    }

    async fn main_statement(
        &self, call: &NativeCall, database: &Arc<Database>, read: HeldRead, clock: Timestamp,
    ) -> Result<StatementAdmission, AttemptError> {
        let context = call
            .cancellation
            .run_until_cancelled(self.node().wire_query_at_read(
                &call.database,
                call.caller.principal.as_ref(),
                read,
                clock.into(),
                &call.cancellation,
            ))
            .await
            .ok_or_else(status::cancelled)
            .map_err(status::map_status)??;
        self.check_attachment(call, database)?;
        Ok(context)
    }

    async fn execute_catalog(
        &self, call: &NativeCall, request: rtdb_adapter_api::v1::QueryRequest, context: StatementAdmission,
        scope: uuid::Uuid, shared_plans: Option<&Arc<SharedPlans>>,
    ) -> Result<(ResultCursor, ClaimFootprint), AttemptError> {
        let context = context.with_traffic_lane(call.lane);
        let parameters = request
            .params_ipc
            .map(|bytes| decode_query_arguments(Buffer::from(call.retain_request_bytes(bytes)), context.memory()))
            .transpose()?;
        let types = parameters.as_ref().map_or(&[][..], ArgumentBatch::types);
        let prepared = self.plans.prepare(scope, statement_text(&request.queries)?, &context, types, shared_plans)?;
        let (cursor, footprint) = context
            .execute_query(&prepared, parameters.as_ref(), request.track)
            .await?;
        Ok((cursor, footprint))
    }
}

fn catalog_access(
    admitted: &Admitted<'_>, request: &rtdb_adapter_api::v1::QueryRequest, selection: Option<&Selector>, checks: RankChecks,
) -> Result<query_step::Progress, Status> {
    let progress = query_step::query_progress(
        *admitted.reader_scope() == ScopeFilter::Database,
        request.track, request.page.is_some(), request.observe_applied_position,
        matches!(selection, Some(Selector::Latest(_))),
    ).ok_or_else(|| status::unsupported(rtdb_trust::principal::ROW_VISIBILITY))?;
    let lacks_input = query_step::lacks_clear_input(
        checks.clear_input, request.track, matches!(selection, Some(Selector::At(_))),
    );
    require_rank_proof(query_w29_step::rank_refusal(lacks_input, checks.artefacts))?;
    Ok(progress)
}

async fn catalog_claim(
    source: ClaimSource, page: PageToken, footprint: ClaimFootprint, issuer: Option<&ReadTokenIssuer>,
) -> Result<Option<proto::Claim>, AttemptError> {
    let clock = page.clock;
    Ok(match source {
        ClaimSource::Untracked => None,
        ClaimSource::Issuer => {
            let issuer = issuer.ok_or_else(|| status::unsupported("query.track"))?;
            let evidence = ClaimEvidence {
                basis: page.basis,
                footprint,
                binding: rtdb_domain::claim::evidence::ClaimBinding::Unbound,
                // RTDB judges lifetimes at the captured head (`rtdb_query_scan::expiry_instant`), whatever the clock says.
                live_at: None,
                valid_at: Some(clock),
            };
            let claim = issuer.seal_claim(&evidence).await?;
            Some(proto::Claim { value: claim.into_bytes() })
        }
    })
}

fn catalog_trailer(progress: query_step::Progress, view_cut: ReadCut, claim: Option<proto::Claim>) -> proto::QueryTrailer {
    let (basis, system_time_micros, applied_position) = query_step::trailer_progress(
        progress, view_cut.basis, view_cut.recorded_time.unwrap_or(Timestamp::MIN).0,
        view_cut.basis.position(),
    );
    proto::QueryTrailer {
        basis: basis.map(Into::into), system_time_micros, claim, next: None, applied_position,
    }
}

fn stated_selection(request: &rtdb_adapter_api::v1::QueryRequest) -> Result<Option<&Selector>, Status> {
    use query_step::StatementIdentity;
    let identity = match &request.identity {
        None => StatementIdentity::Missing,
        Some(Identity::ByName(_)) => StatementIdentity::ByName,
        Some(Identity::DatabaseId(id)) => StatementIdentity::DatabaseId(id.len()),
    };
    let selection = request.selector.as_ref();
    let point = read_point(selection);
    if !query_step::admits_selection(identity, point) {
        return Err(status::incorrect("A statement names its database id for a position and reads by name otherwise"));
    }
    Ok(selection)
}

fn read_point(selection: Option<&Selector>) -> query_step::ReadPoint {
    use query_step::ReadPoint;
    match selection {
        None | Some(Selector::Latest(_)) => ReadPoint::Current,
        Some(Selector::AsOfMicros(_)) => ReadPoint::AsOf,
        Some(Selector::At(_) | Selector::MinCut(_)) => ReadPoint::Position,
        Some(Selector::Speculative(_)) => ReadPoint::Speculative,
    }
}

/// Check visibility before opening a selector or consulting the replica's page token authority.
fn replica_selection(
    reader_scope: ScopeFilter, request: &proto::QueryRequest, checks: RankChecks,
) -> Result<Option<&Selector>, Status> {
    let unrestricted = reader_scope == ScopeFilter::Database;
    if !unrestricted {
        return Err(status::unsupported(rtdb_trust::principal::ROW_VISIBILITY));
    }
    let selection = stated_selection(request)?;
    if !query_step::serves_exact_read(
        unrestricted,
        matches!(selection, Some(Selector::At(_) | Selector::MinCut(_))),
        request.track, request.scoped_hold.is_some(), request.observe_applied_position,
        query_w29_step::asks_rank_proof(checks.clear_input, checks.artefacts),
    ) {
        return Err(status::unsupported("query.exact-read"));
    }
    Ok(selection)
}

/// Names the capability that a refused proof of a ranked read lacks.
fn require_rank_proof(refused: Option<RankRefusal>) -> Result<(), Status> {
    match refused {
        None => Ok(()),
        Some(RankRefusal::ClearInput) => Err(status::unsupported(CLEAR_RANK_INPUT)),
        Some(RankRefusal::Artefacts) => Err(status::unsupported(RANKED_ARTEFACT_READINESS)),
    }
}

/// The most rows of a page of the answer, and the token that the page goes on from. A query without a page gets every row.
fn page_window(page: Option<&proto::Page>) -> Result<(u64, &[u8]), Status> {
    let limit = match query_step::page_rows(page.map(|page| page.limit), rtdb_storage_encoding::MAX_ANSWER_ROWS) {
        PageRows::Whole => u64::MAX,
        PageRows::Rows(rows) => rows,
        PageRows::Outside => return Err(status::incorrect("Query page limit is outside Capabilities limits")),
    };
    Ok((limit, page.map_or(&[][..], |page| page.after.as_slice())))
}

/// The erasure state a page of this query is read under: a continuation's must equal the one its first page sealed,
/// refused before the statement reads a row, in the one word of [`status::page_status`].
fn continued_erasure(continuation: Option<&PageToken>, read: &HeldRead) -> Result<[u8; 32], AttemptError> {
    if let Some(page) = continuation {
        read.require_erasure(page.erasure)?;
    }
    Ok(read.erasure_fingerprint())
}

/// The digest of the rows that the pages before this one sent.
fn continued_rows(continuation: Option<&PageToken>) -> [u8; 32] {
    continuation.map_or_else(|| SentRows::default().digest(), |page| page.sent)
}

fn page_order_changed() -> Status {
    rtdb_wire::grpc::anomaly(Anomaly::from_code(
        crate::errors::PAGE_ORDER_CHANGED,
        "The query answers in another order than its earlier pages; start it again, with an ORDER BY that tells every row apart",
    ))
}

fn applied_at(
    request: &rtdb_adapter_api::v1::QueryRequest,
    continuation: Option<PageToken>,
    now: Timestamp,
) -> Result<(ReadSelector, Timestamp, u64), Status> {
    use query_step::ReadStart;
    match query_step::read_start(continuation, request.selector.as_ref()) {
        ReadStart::Resume(page) => Ok((ReadSelector::exact(page.basis), page.clock, page.offset)),
        ReadStart::Linearizable => Ok((ReadSelector::linearizable(), now, 0)),
        ReadStart::Stated(selector) => stated_read(selector, request.identity.as_ref(), now),
    }
}

fn read_basis(identity: Option<&Identity>, position: u64) -> Result<Basis, Status> {
    let Some(Identity::DatabaseId(id)) = identity else {
        return Err(status::incorrect("A query position requires a database id"));
    };
    let database = id.as_ref().try_into().map_err(|_| status::incorrect("A database id holds 16 bytes"))?;
    Ok(Basis::new(database, position))
}

fn stated_read(selector: &Selector, identity: Option<&Identity>, now: Timestamp) -> Result<(ReadSelector, Timestamp, u64), Status> {
    match selector {
        Selector::Latest(_) => Ok((ReadSelector::latest(), now, 0)),
        Selector::MinCut(position) => Ok((ReadSelector::at_least(read_basis(identity, *position)?), now, 0)),
        Selector::At(position) => Ok((ReadSelector::exact(read_basis(identity, *position)?), now, 0)),
        Selector::AsOfMicros(time) => Ok((ReadSelector::as_of(Timestamp(*time)), Timestamp(*time), 0)),
        Selector::Speculative(_) => Err(status::incorrect("A statement cannot read a speculative head")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};

    #[test]
    fn expired_query_withholds_buffered_rows_without_cancelling_the_transport() {
        use futures::FutureExt as _;

        let clock = rtdb_effects::system::monotonic();
        let transport = CancellationToken::new();
        let time = StatementTime::start(Some(std::time::Duration::ZERO), clock.now(), clock, transport.child_token());
        let mut frames = timed_frames(time, Box::pin(futures::stream::iter([Ok(7)])));
        let error = frames.try_next().now_or_never().unwrap().unwrap_err();
        assert_eq!(rtdb_wire::grpc::decode_status_anomaly(&error).unwrap().code, rtdb_session::errors::STATEMENT_TIMEOUT);
        assert!(!transport.is_cancelled());
    }

    #[test]
    fn late_native_cancellation_is_retold_but_unrelated_status_survives() {
        for error in [status::cancelled(), Status::cancelled("cancelled")] {
            let typed = rtdb_wire::grpc::decode_status_anomaly(&retold_status(error)).unwrap();
            assert_eq!(typed.code, rtdb_session::errors::STATEMENT_TIMEOUT);
        }
        assert_eq!(retold_status(Status::unavailable("lost")).code(), tonic::Code::Unavailable);
    }

    #[test]
    fn late_cancellation_preserves_a_more_specific_typed_refusal() {
        let refusal = status::incorrect("invalid query");
        let mut cancelled = Status::cancelled("cancelled");
        *cancelled.metadata_mut() = refusal.metadata().clone();
        let cause = rtdb_wire::grpc::decode_status_anomaly(&retold_status(cancelled)).unwrap();
        assert_eq!(cause.code, rtdb_wire::grpc::decode_status_anomaly(&refusal).unwrap().code);
    }

    #[test]
    fn only_a_full_database_id_can_name_a_statement_position() {
        for (selector, named, positioned) in [
            (None, true, false),
            (Some(Selector::Latest(proto::tables::Empty {})), true, false),
            (Some(Selector::AsOfMicros(-1)), true, false),
            (Some(Selector::At(0)), false, true),
            (Some(Selector::MinCut(1)), false, true),
            (Some(Selector::Speculative(proto::tables::Empty {})), false, false),
        ] {
            let mut request = proto::QueryRequest { selector, ..Default::default() };
            assert!(stated_selection(&request).is_err());
            request.identity = Some(Identity::ByName(proto::tables::Empty {}));
            assert_eq!(stated_selection(&request).is_ok(), named);
            for bytes in [15, 16, 17] {
                request.identity = Some(Identity::DatabaseId(vec![7; bytes].into()));
                assert_eq!(stated_selection(&request).is_ok(), positioned && bytes == 16);
            }
        }
    }

    #[test]
    fn a_replica_page_cannot_move_to_a_replacement_target_or_read_handle() {
        assert!(query_step::same_enrollment(true, true));
        assert!(!query_step::same_enrollment(true, false));
        assert!(!query_step::same_enrollment(false, true));
        assert!(!query_step::same_enrollment(false, false));
    }

    #[test]
    fn exact_replica_refuses_denied_readers_before_disclosing_progress_or_resuming_pages() {
        let checks = RankChecks { clear_input: false, artefacts: false };
        for selector in [Selector::At(42), Selector::MinCut(42)] {
            let mut request = proto::QueryRequest {
                identity: Some(Identity::DatabaseId(vec![7; 16].into())),
                selector: Some(selector),
                queries: vec![proto::tables::Query::statement("SELECT 1")],
                ..Default::default()
            };
            let hash = fingerprint(&request);
            for page in [None, Some(proto::Page { limit: 1, after: vec![] }), Some(proto::Page { limit: 1, after: vec![3] })] {
                request.page = page;
                assert_eq!(fingerprint(&request), hash);
                assert!(replica_selection(ScopeFilter::Database, &request, checks).is_ok());
                let refused = replica_selection(ScopeFilter::Denied, &request, checks).unwrap_err();
                assert_eq!(refused.code(), tonic::Code::Unimplemented);
                let error = rtdb_wire::grpc::decode_status_anomaly(&refused).unwrap();
                assert_eq!(error.context.get("feature").and_then(|v| v.as_str()), Some(rtdb_trust::principal::ROW_VISIBILITY));
                assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::NotApplied);
            }
        }
    }

    #[test]
    fn exact_replica_requires_database_scope_even_for_a_fixed_untracked_read() {
        assert!(!query_step::serves_exact_read(false, true, false, false, false, false));
        assert!(query_step::serves_exact_read(true, true, false, false, false, false));
    }

    #[test]
    fn restricted_latest_reads_hide_all_progress_and_refuse_progress_requests() {
        let hidden = query_step::query_progress(false, false, false, false, true).unwrap();
        assert_eq!(query_step::trailer_progress(hidden, 7u64, 12, 7), (None, 0, None));
        for (track, paged, observe, latest) in [
            (true, false, false, true), (false, true, false, true),
            (false, false, true, true), (false, false, false, false),
        ] {
            assert_eq!(query_step::query_progress(false, track, paged, observe, latest), None);
        }
        let visible = query_step::query_progress(true, false, false, true, true).unwrap();
        assert_eq!(query_step::trailer_progress(visible, 7u64, 12, 7), (Some(7), 12, Some(7)));
    }

    #[test]
    fn frame_identity_follows_basis_visibility_even_without_an_applied_position() {
        use query_step::Progress;

        let database = [0x73; 16];
        for (progress, expected) in [
            (Progress::Hidden, None),
            (Progress::Basis, Some(database)),
            (Progress::Position, Some(database)),
        ] {
            let (basis, _, _) = query_step::trailer_progress(progress, 7u64, 12, 7);
            assert_eq!(query_step::frame_identity(&basis, database), expected);
        }
    }

    #[test]
    fn native_query_rejects_multiple_parameter_rows_and_releases_the_batch() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
        let ipc = rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let Err(error) = decode_query_arguments(Buffer::from_vec(ipc), &memory) else {
            panic!("native query requires a single argument row");
        };
        assert_eq!(error.code.name, "rtdb/invalid-request");
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_query_that_does_not_say_which_rank_checks_it_asks_for_is_refused() {
        let said = rtdb_adapter_api::v1::QueryRequest {
            require_clear_rank_input: Some(true), verify_ranked_artefacts: Some(false), ..Default::default()
        };
        assert!(RankChecks::of(&said).is_ok_and(|checks| checks.clear_input && !checks.artefacts));
        for query in [
            rtdb_adapter_api::v1::QueryRequest { require_clear_rank_input: None, ..said.clone() },
            rtdb_adapter_api::v1::QueryRequest { verify_ranked_artefacts: None, ..said },
        ] {
            assert!(RankChecks::of(&query).is_err());
        }
    }

    #[test]
    fn continuation_fingerprint_binds_the_source_and_the_sql_but_not_the_page() {
        let mut request = rtdb_adapter_api::v1::QueryRequest {
            queries: vec![rtdb_adapter_api::v1::tables::Query::statement("SELECT _id FROM items ORDER BY _id")],
            database: "items".into(),
            ..Default::default()
        };
        let first = fingerprint(&request);
        request.page = Some(proto::Page { limit: 1, after: vec![3] });
        assert_eq!(first, fingerprint(&request));
        request.selector = Some(Selector::At(42));
        assert_ne!(first, fingerprint(&request));
        request.selector = None;
        request.queries = vec![rtdb_adapter_api::v1::tables::Query::statement("SELECT _id FROM items ORDER BY _id DESC")];
        assert_ne!(first, fingerprint(&request));
    }

    #[test]
    fn parameter_values_keep_their_input_allocation_and_both_charges() {
        let batch =
            RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![42])) as ArrayRef)])
                .unwrap();
        let bytes = rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))
            .unwrap();
        let start = bytes.as_ptr() as usize;
        let input = start..start + bytes.len();
        let input_memory = MemoryBudget::new(1 << 20);
        let decode_memory = MemoryBudget::new(1 << 20);
        let bytes = wire::retain(bytes, input_memory.reserve(4096).unwrap());
        let arguments = decode_query_arguments(Buffer::from(bytes), &decode_memory).unwrap();
        let array = arguments.batch().as_record_batch().column(0);
        let values = array.as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert!(input.contains(&(values.as_ptr() as usize)));
        assert_eq!(values.as_ref(), &[42]);
        assert_eq!(input_memory.used_bytes(), 4096);
        assert!(decode_memory.used_bytes() > 0);
        drop(arguments);
        assert_eq!(input_memory.used_bytes(), 0);
        assert_eq!(decode_memory.used_bytes(), 0);
    }
}
