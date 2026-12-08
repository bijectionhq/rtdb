//! Session-backed `rtdb.v1` query execution and streaming delivery.

use std::sync::Arc;

use arrow_buffer::Buffer;
use arrow_flight::FlightData;
use prost::Message;
use rtdb_auth::{LabelCoverage, Right};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::{read_progress::InflightBasis, read_tokens::ReadTokenIssuer};
use rtdb_columnar::{FundedBatch, arguments::{ArgumentBatch, ArgumentLimits}};
use rtdb_cell::database_handle::read_selector::ReadSelector;
use rtdb_keys::claims::ClaimEvidence;
use rtdb_session::{
    Admitted, AdmittedQuery, ROW_VISIBILITY, ReaderScope, ResultCursor, StatementRead,
    node_runtime::Database,
    restart::{ReadRestarts, after_delivery},
};
use rtdb_value::{
    coord::{Cut as Basis, PageToken},
    error::{Anomaly, Result as ValueResult},
    labels::LabelScope,
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
use tonic::{Response, Status};

use crate::{
    capability_names::{CLEAR_RANK_INPUT, RANKED_ARTEFACT_READINESS, RANKED_IVF},
    error::{self, cursor_expired},
    flight::wire,
    grpc::{
        replica::ExactReplicaAttachment,
        session_service::{MAX_PAGE_ROWS, NativeCall, NativeSessionService, Output, placement_changed, trailer},
    },
    transact::require_main_source,
    v1::{self as proto, at::Selection},
};

const APPLIED_POSITION: &str = "query.applied-position";

fn decode_query_arguments(bytes: Buffer, memory: &Arc<MemoryBudget>) -> ValueResult<ArgumentBatch> {
    let stream = rtdb_format::ipc::OwnedStream::read_buffer(bytes, memory)?;
    let [batch] = stream.pages() else {
        return Err(Anomaly::incorrect(
            "rtdb/invalid-request",
            "Parameters require exactly one Arrow batch",
        ));
    };
    if batch.as_record_batch().num_rows() != 1 {
        return Err(Anomaly::incorrect(
            "rtdb/invalid-request",
            "Parameters require exactly one row",
        ));
    }
    ArgumentBatch::from_funded(batch.clone(), memory, ArgumentLimits::single_row())
}

fn fingerprint(query: &proto::QueryRequest) -> [u8; 32] {
    let mut hash = Sha256::new();
    if let Some(source) = &query.source {
        hash.update(Sha256::digest(source.encode_to_vec()));
    }
    hash.update(Sha256::digest(query.sql.as_bytes()));
    if let Some(params) = &query.params_ipc {
        hash.update(Sha256::digest(params));
    }
    hash.update([query.track.into()]);
    if let Some(read) = &query.exact_read_scope {
        hash.update(b"exact-read");
        hash.update(read);
    }
    if query.require_clear_rank_input {
        hash.update(b"clear-rank-input");
    }
    if query.observe_applied_position {
        hash.update(b"observe-applied-position");
    }
    if query.verify_ranked_artefacts {
        hash.update(b"ranked-artefact-readiness");
    }
    if let Some(ranked) = &query.ranked_ivf {
        hash.update(b"ranked-ivf");
        hash.update(Sha256::digest(ranked.encode_to_vec()));
    }
    hash.finalize().into()
}

enum QueryTarget {
    Catalog(Arc<Database>),
    ExactReplica(ExactReplicaAttachment),
}

struct OpenedQuery {
    cursor: ResultCursor,
    target: QueryTarget,
    issuer: Option<ReadTokenIssuer>,
    labels: Option<LabelScope>,
    page: PageToken,
    limit: u64,
    trailer: proto::QueryTrailer,
    key_generation: Option<u64>,
    inflight: Option<InflightBasis>,
}

impl NativeSessionService {
    async fn admit_query(
        &self,
        admitted: &Admitted<'_>,
        at: ReadSelector,
        request: &proto::QueryRequest,
        now: Timestamp,
    ) -> Result<AdmittedQuery, Status> {
        admitted.query(at, &request.sql, request.track, now).await.map_err(error::anomaly)
    }

    pub async fn v1_query(
        &self,
        call: NativeCall,
        request: proto::QueryRequest,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let (opened, first) = self.open_first_batch(&call, request).await.map_err(|status| call.error(status))?;
        let OpenedQuery { mut cursor, target, issuer, labels, page, limit, trailer: mut trailer_msg, key_generation, inflight } = opened;
        let memory = match &target {
            QueryTarget::Catalog(_) => call.memory().clone(),
            QueryTarget::ExactReplica(replica) => Arc::clone(&replica.memory),
        };
        let schema = wire::plan_schema(cursor.schema(), &memory).map_err(error::map_status)?;
        let initial = cursor.delivery_grant().await.map_err(error::anomaly)?;
        let (headers, cutoff) = call
            .delivery_headers(&initial, true)
            .map_err(error::map_status)?;
        let service = self.clone();
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let mut encoder = wire::Encoder::new(&schema, &memory).map_err(error::map_status)?;
            let schema_frame = wire::schema_data(&schema, &memory).map_err(error::map_status)?;
            service.check_target_delivery(&call, &target, page.basis, key_generation, inflight.as_ref()).await?;
            call.handoff(initial, cutoff.clone()).map_err(error::map_status)?;
            yield schema_frame;
            let mut skip = page.offset;
            let mut remaining = limit;
            let mut sent = 0_u64;
            let mut first = Some(first);
            loop {
                service.check_target_attachment(&call, &target)?;
                let encode = |batch: &FundedBatch| -> Result<_, Status> {
                    let rows = batch.num_rows() as u64;
                    let discard = rows.min(skip);
                    skip -= discard;
                    let rows = rows - discard;
                    let take = rows.min(remaining);
                    remaining -= take;
                    sent += take;
                    let data = if take == 0 { Vec::new() } else {
                        let slice = batch.slice(discard as usize, take as usize).map_err(error::anomaly)?;
                        let declared = rtdb_columnar::conform_batch(slice, &schema, &memory).map_err(error::anomaly)?;
                        encoder.declared_batch(&declared, &memory).map_err(error::map_status)?
                    };
                    Ok((data, rows > take))
                };
                let encoded = match first.take() {
                    Some(batch) => {
                        let encoded = batch.as_ref().map(encode).transpose()?;
                        cursor.delivery_grant().await.map_err(error::anomaly)?;
                        encoded
                    }
                    None => cursor.encode_next_batch(encode).await.map_err(|lost| error::anomaly(after_delivery(lost)))?.transpose()?,
                };
                let Some((data, more)) = encoded else { break; };
                for item in data {
                    if let Some(issuer) = &issuer { issuer.check_readable().await.map_err(error::anomaly)?; }
                    let grant = cursor.delivery_grant().await.map_err(error::anomaly)?;
                    service.check_target_delivery(&call, &target, page.basis, key_generation, inflight.as_ref()).await?;
                    call.handoff(grant, cutoff.clone()).map_err(error::map_status)?;
                    yield item;
                }
                if more {
                    let next = PageToken { offset: page.offset.checked_add(sent).ok_or_else(|| error::incorrect("Page offset overflow"))?, ..page };
                    let issuer = issuer.as_ref().ok_or_else(|| error::unsupported("query.page"))?;
                    trailer_msg.next = Some(issuer.seal_page_in(&next, labels.as_ref(), service.page_token_expiry()).await.map_err(error::anomaly)?);
                    break;
                }
            }
            if skip != 0 { Err(cursor_expired())?; }
            if let Some(issuer) = &issuer { issuer.check_readable().await.map_err(error::anomaly)?; }
            let grant = cursor.delivery_grant().await.map_err(error::anomaly)?;
            service.check_target_delivery(&call, &target, page.basis, key_generation, inflight.as_ref()).await?;
            call.handoff(grant, cutoff).map_err(error::map_status)?;
            yield trailer(trailer_msg);
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    /// Opens the query and pulls its first batch, opening it again on the newest root while a file it reads has gone.
    /// Nothing is delivered before the first batch, so a restart never shows the caller part of an answer.
    async fn open_first_batch(
        &self,
        call: &NativeCall,
        request: proto::QueryRequest,
    ) -> Result<(OpenedQuery, Option<FundedBatch>), Status> {
        let mut restarts = ReadRestarts::default();
        loop {
            let attempt = async {
                let mut opened = self.open_v1_query(call, request.clone()).await?;
                let first = opened.cursor.next_batch().await.map_err(error::anomaly)?;
                Ok::<_, Status>((opened, first))
            }.await;
            match attempt {
                Err(status) => match error::decode_status_anomaly(&status) {
                    Some(decoded) => match restarts.retry(decoded) {
                        Ok(()) => continue,
                        Err(final_err) => return Err(error::anomaly(final_err)),
                    },
                    None => return Err(status),
                },
                opened => return opened,
            }
        }
    }

    fn check_target_attachment(&self, call: &NativeCall, target: &QueryTarget) -> Result<(), Status> {
        match target {
            QueryTarget::Catalog(database) => self.check_attachment(call, database),
            QueryTarget::ExactReplica(replica) => {
                let current = self.exact_replica(call)?;
                if Arc::ptr_eq(&current.read, &replica.read) && current.instance == replica.instance {
                    Ok(())
                } else {
                    Err(error::map_status(placement_changed()))
                }
            }
        }
    }

    async fn check_target_delivery(
        &self,
        call: &NativeCall,
        target: &QueryTarget,
        basis: Basis,
        generation: Option<u64>,
        inflight: Option<&InflightBasis>,
    ) -> Result<(), Status> {
        match target {
            QueryTarget::Catalog(database) => {
                self.check_query_delivery(call, database, basis, generation).await?;
                if let Some(inflight) = inflight {
                    database.serving().query().check_erased_since(inflight, &call.cancellation).await.map_err(error::anomaly)?;
                }
                self.check_attachment(call, database)
            }
            QueryTarget::ExactReplica(replica) => {
                self.check_target_attachment(call, target)?;
                replica.read.check_read_delivery(generation, &call.cancellation).await.map_err(error::anomaly)?;
                if let Some(inflight) = inflight {
                    replica.read.check_erased_since(inflight, &call.cancellation).await.map_err(error::anomaly)?;
                }
                self.check_target_attachment(call, target)
            }
        }
    }

    fn page_token_expiry(&self) -> Timestamp {
        let ttl = i64::try_from(self.page_token_ttl.as_micros()).unwrap_or(i64::MAX);
        Timestamp(self.host.node().now().0.saturating_add(ttl))
    }

    pub(crate) async fn check_query_delivery(
        &self,
        call: &NativeCall,
        database: &Arc<Database>,
        basis: Basis,
        generation: Option<u64>,
    ) -> Result<(), Status> {
        self.admit_attached(call, database, Right::Read)?
            .check_query_delivery(basis, generation)
            .await
            .map_err(error::anomaly)
    }

    async fn open_exact_replica_query(
        &self,
        call: &NativeCall,
        request: proto::QueryRequest,
    ) -> Result<OpenedQuery, Status> {
        let source = request
            .source
            .as_ref()
            .ok_or_else(|| error::incorrect("Query requires a Source"))?;
        let layer = proto::Layer::try_from(source.layer)
            .map_err(|_| error::incorrect("Unknown source layer"))?;
        require_main_source(layer)?;
        let selection = source.at.as_ref().and_then(|at| at.selection.as_ref());
        if source.at.is_some() && selection.is_none() {
            return Err(error::incorrect("Empty At selector"));
        }
        if !matches!(selection, Some(Selection::Exactly(_) | Selection::AtLeast(_)))
            || request.track
            || request.scoped_hold.is_some()
            || request.observe_applied_position
            || request.require_clear_rank_input
            || request.verify_ranked_artefacts
            || request.ranked_ivf.is_some()
            || request.exact_read_scope.is_some()
        {
            return Err(error::unsupported("query.exact-read"));
        }
        call.caller
            .principal
            .authorize_right(&call.database, Right::Read)
            .map_err(error::anomaly)?;
        let replica = self.exact_replica(call)?;
        let authority = if request.page.is_some() {
            Some(replica.read.read_tokens())
        } else {
            None
        };
        let request_hash = fingerprint(&request);
        let (limit, after) = match &request.page {
            Some(page) if (1..=MAX_PAGE_ROWS).contains(&page.limit) => {
                (u64::from(page.limit), page.after.as_slice())
            }
            Some(_) => {
                return Err(error::incorrect("Query page limit is outside Capabilities limits"));
            }
            None => (u64::MAX, &[][..]),
        };
        let (continuation, issuer) = match authority {
            Some(authority) if !after.is_empty() => {
                let (page, issuer) = authority
                    .resume_page_in(after, None, self.host.node().now())
                    .await
                    .map_err(error::anomaly)?;
                if page.request != request_hash {
                    return Err(error::incorrect("Continuation belongs to a different query"));
                }
                (Some(page), Some(issuer))
            }
            Some(authority) => (None, Some(authority.issuer().await.map_err(error::anomaly)?)),
            None => (None, None),
        };
        let now = self.host.node().now();
        let exact = continuation.is_none() && matches!(selection, Some(Selection::Exactly(_)));
        let (at, clock, offset) = applied_at(selection, continuation, now)?;
        let AdmittedQuery { read, cut: read_cut, key_generation, .. } = replica
            .read
            .admit_sql(at, &call.database, &request.sql, now, &call.cancellation)
            .await
            .map_err(error::anomaly)?;
        let cut = read_cut.system_time;
        let clock = if exact { cut } else { clock };
        let inflight = InflightBasis::of(&read);
        let context = StatementRead::admitted(
            &call.database,
            &replica.storage,
            read,
            Arc::clone(&replica.memory),
            clock,
            ReaderScope::Unrestricted,
            self.host.node().wire_observation(replica.cpu.as_ref()),
            &call.cancellation,
        )
        .map_err(error::anomaly)?;
        let parameters = request
            .params_ipc
            .map(|bytes| {
                decode_query_arguments(Buffer::from(call.retain_request_bytes(bytes)), context.memory())
                    .map_err(error::anomaly)
            })
            .transpose()?;
        let types = parameters.as_ref().map_or(&[][..], ArgumentBatch::types);
        let scope = uuid::Uuid::from_bytes(replica.read.database_id());
        let prepared = self
            .plans
            .prepare(scope, &request.sql, &context, types, None)
            .map_err(error::anomaly)?;
        let (cursor, _) = context
            .execute_query(&prepared, parameters.as_ref(), false)
            .await
            .map_err(error::anomaly)?;
        let page = PageToken {
            basis: read_cut.basis,
            clock,
            offset,
            request: request_hash,
        };
        let trailer = proto::QueryTrailer {
            basis: Some(page.basis.into()),
            system_time_micros: cut.0,
            ..Default::default()
        };
        Ok(OpenedQuery {
            cursor,
            target: QueryTarget::ExactReplica(replica),
            issuer,
            labels: None,
            page,
            limit,
            trailer,
            key_generation,
            inflight: Some(inflight),
        })
    }

    async fn open_v1_query(
        &self,
        call: &NativeCall,
        request: proto::QueryRequest,
    ) -> Result<OpenedQuery, Status> {
        if call.exact_replica.is_some() {
            return self.open_exact_replica_query(call, request).await;
        }
        let source = request
            .source
            .as_ref()
            .ok_or_else(|| error::incorrect("Query requires a Source"))?;
        let layer = proto::Layer::try_from(source.layer)
            .map_err(|_| error::incorrect("Unknown source layer"))?;
        require_main_source(layer)?;
        let selection = source.at.as_ref().and_then(|at| at.selection.as_ref());
        if source.at.is_some() && selection.is_none() {
            return Err(error::incorrect("Empty At selector"));
        }
        if request.scoped_hold.is_some() {
            return Err(error::unsupported("row-visibility.exact-hold"));
        }
        if call.exact_read_only
            && (!matches!(selection, Some(Selection::Exactly(_) | Selection::AtLeast(_)))
                || request.track
                || request.observe_applied_position
                || request.require_clear_rank_input
                || request.verify_ranked_artefacts
                || request.ranked_ivf.is_some()
                || request.exact_read_scope.is_some())
        {
            return Err(error::unsupported("query.exact-read"));
        }
        if request.exact_read_scope.is_some() {
            return Err(error::unsupported("query.exact-scope"));
        }
        let database = self.wire_database(call, layer, Right::Read).await?;
        let admitted = self.admit_attached(call, &database, Right::Read)?;
        if request.require_clear_rank_input
            && (!request.track
                || !matches!(selection, Some(Selection::Exactly(_)))
                || admitted.scope().is_some())
        {
            return Err(error::unsupported(CLEAR_RANK_INPUT));
        }
        if request.verify_ranked_artefacts {
            return Err(error::unsupported(RANKED_ARTEFACT_READINESS));
        }
        if request.ranked_ivf.is_some() {
            return Err(error::unsupported(RANKED_IVF));
        }
        if request.observe_applied_position && (admitted.scope().is_some() || call.fresh_replica) {
            return Err(error::unsupported(APPLIED_POSITION));
        }
        let authority = if request.track || request.page.is_some() {
            Some(database.read_tokens())
        } else {
            None
        };
        let raw_scope = uuid::Uuid::from_bytes(database.database_id());
        let scope = admitted.scope().map_or(raw_scope, |scope| {
            uuid::Uuid::from_bytes(scope.labels.main_read_database_id(*raw_scope.as_bytes()))
        });
        let request_hash = fingerprint(&request);
        let (limit, after) = match &request.page {
            Some(page) if (1..=MAX_PAGE_ROWS).contains(&page.limit) => {
                (u64::from(page.limit), page.after.as_slice())
            }
            Some(_) => {
                return Err(error::incorrect("Query page limit is outside Capabilities limits"));
            }
            None => (u64::MAX, &[][..]),
        };
        let (continuation, issuer) = match authority {
            Some(authority) if !after.is_empty() => {
                let (page, issuer) = authority
                    .resume_page_in(
                        after,
                        admitted.scope().map(|scope| &scope.labels),
                        self.host.node().now(),
                    )
                    .await
                    .map_err(error::anomaly)?;
                if page.request != request_hash {
                    return Err(error::incorrect("Continuation belongs to a different query"));
                }
                (Some(page), Some(issuer))
            }
            Some(authority) => (None, Some(authority.issuer().await.map_err(error::anomaly)?)),
            None => (None, None),
        };
        let now = self.host.node().now();
        let exact = continuation.is_none() && matches!(selection, Some(Selection::Exactly(_)));
        let (at, clock, offset) = applied_at(selection, continuation, now)?;
        let AdmittedQuery { read, cut: view_cut, claim: view_claim, reader_scope, key_generation } =
            self.admit_query(&admitted, at, &request, now).await?;
        let cut = view_cut.system_time;
        let inflight = InflightBasis::of(&read);
        let mut shared_plans = None;
        let (context, clock) = if admitted.scope().is_some() {
            let clock = continuation.map_or(now, |page| page.clock);
            let context = StatementRead::admitted(
                &call.database,
                database.storage(),
                read,
                Arc::clone(call.memory()),
                clock,
                reader_scope,
                self.host.node().wire_observation(None),
                &call.cancellation,
            )
            .map_err(error::anomaly)?;
            (context, clock)
        } else {
            let clock = if exact { cut } else { clock };
            shared_plans = Some(self.host.shared_plans().clone());
            if matches!(call.caller.principal.labels_on(&call.database), LabelCoverage::Only(_)) {
                return Err(error::unsupported(ROW_VISIBILITY));
            }
            let context = call
                .cancellation
                .run_until_cancelled(self.host.node().wire_query_context_at_read(
                    &call.database,
                    call.caller.principal.as_ref(),
                    read,
                    clock.into(),
                    reader_scope,
                    &call.cancellation,
                ))
                .await
                .ok_or_else(crate::flight::error::cancelled)
                .map_err(error::map_status)?
                .map_err(error::anomaly)?;
            self.check_attachment(call, &database)?;
            (context, clock)
        };
        let page = PageToken {
            basis: view_cut.basis,
            clock,
            offset,
            request: request_hash,
        };
        let parameters = request
            .params_ipc
            .map(|bytes| {
                decode_query_arguments(Buffer::from(call.retain_request_bytes(bytes)), context.memory())
                    .map_err(error::anomaly)
            })
            .transpose()?;
        let types = parameters.as_ref().map_or(&[][..], ArgumentBatch::types);
        let prepared = self
            .plans
            .prepare(scope, &request.sql, &context, types, shared_plans.as_ref())
            .map_err(error::anomaly)?;
        let (cursor, footprint) = context
            .execute_query(&prepared, parameters.as_ref(), request.track)
            .await
            .map_err(error::anomaly)?;
        let claim = if admitted.scope().is_some() && request.track {
            let claim = view_claim.ok_or_else(|| error::unsupported("query.track"))?;
            Some(proto::Claim { value: claim.into_bytes() })
        } else if request.track {
            let issuer = issuer.as_ref().ok_or_else(|| error::unsupported("query.track"))?;
            let evidence = ClaimEvidence {
                basis: page.basis,
                footprint,
                binding: rtdb_keys::claims::ClaimBinding::Unbound,
            };
            let claim = issuer.seal_claim(&evidence).await.map_err(error::anomaly)?;
            Some(proto::Claim { value: claim.into_bytes() })
        } else {
            None
        };
        let applied_position = request.observe_applied_position.then(|| page.basis.position());
        let trailer = proto::QueryTrailer {
            basis: Some(page.basis.into()),
            system_time_micros: cut.0,
            claim,
            next: None,
            applied_position,
            follower_progress: None,
            ranked_ivf: None,
        };
        let labels = admitted.scope().map(|scope| scope.labels.clone());
        Ok(OpenedQuery {
            cursor,
            target: QueryTarget::Catalog(database),
            issuer,
            labels,
            page,
            limit,
            trailer,
            key_generation,
            inflight: Some(inflight),
        })
    }
}

fn applied_at(
    selection: Option<&Selection>,
    continuation: Option<PageToken>,
    now: Timestamp,
) -> Result<(ReadSelector, Timestamp, u64), Status> {
    let read_basis = |basis: &proto::Basis| Basis::from_bytes(&basis.value).map_err(error::anomaly);
    Ok(match continuation {
        Some(page) => (ReadSelector::exact(page.basis), page.clock, page.offset),
        None => match selection {
            None | Some(Selection::Latest(_)) => (ReadSelector::latest(), now, 0),
            Some(Selection::AtLeast(basis)) => (ReadSelector::at_least(read_basis(basis)?), now, 0),
            Some(Selection::Exactly(basis)) => (ReadSelector::exact(read_basis(basis)?), now, 0),
            Some(Selection::Linearizable(_)) => (ReadSelector::linearizable(), now, 0),
            Some(Selection::AsOfMicros(time)) => (ReadSelector::as_of(Timestamp(*time)), Timestamp(*time), 0),
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};

    #[test]
    fn native_query_rejects_multiple_parameter_rows_and_releases_the_batch() {
        let memory = MemoryBudget::new(1 << 20);
        let batch = RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
        let ipc = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch)).unwrap();
        let Err(error) = decode_query_arguments(Buffer::from_vec(ipc), &memory) else {
            panic!("native query requires a single argument row");
        };
        assert_eq!(error.code, "rtdb/invalid-request");
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn continuation_fingerprint_binds_the_exact_read_scope() {
        let mut request = proto::QueryRequest {
            sql: "SELECT _id FROM items ORDER BY _id".into(),
            exact_read_scope: Some(vec![1; 16]),
            ..Default::default()
        };
        let first = fingerprint(&request);
        request.page = Some(proto::Page { limit: 1, after: vec![3] });
        assert_eq!(first, fingerprint(&request));
        request.exact_read_scope = Some(vec![2; 16]);
        assert_ne!(first, fingerprint(&request));
    }

    #[test]
    fn parameter_values_keep_their_input_allocation_and_both_charges() {
        let batch =
            RecordBatch::try_from_iter([("p", Arc::new(Int64Array::from(vec![42])) as ArrayRef)])
                .unwrap();
        let bytes = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
            .unwrap();
        let start = bytes.as_ptr() as usize;
        let input = start..start + bytes.len();
        let input_memory = MemoryBudget::new(1 << 20);
        let decode_memory = MemoryBudget::new(1 << 20);
        let bytes = wire::retain(bytes, input_memory.reserve(4096).unwrap());
        let stream = rtdb_format::ipc::OwnedStream::read_buffer(Buffer::from(bytes), &decode_memory).unwrap();
        let array = Arc::clone(stream.pages()[0].as_record_batch().column(0));
        drop(stream);

        let values = array.as_any().downcast_ref::<Int64Array>().unwrap().values();
        assert!(input.contains(&(values.as_ptr() as usize)));
        assert_eq!(values.as_ref(), &[42]);
        assert_eq!(input_memory.used_bytes(), 4096);
        assert!(decode_memory.used_bytes() > 0);
        drop(array);
        assert_eq!(input_memory.used_bytes(), 0);
        assert_eq!(decode_memory.used_bytes(), 0);
    }
}
