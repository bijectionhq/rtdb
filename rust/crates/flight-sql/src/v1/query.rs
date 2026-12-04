use rtdb_native_api::{error, tokens::cursor_expired, transact::require_main_source};
use std::{collections::BTreeSet, sync::Arc};

use arrow_buffer::Buffer;
use arrow_flight::FlightData;
use prost::Message;
use rtdb_columnar::OwnedBatch;
use rtdb_cell::read_tokens::ReadTokenIssuer;
use rtdb_types::read_tokens::PageToken;
use rtdb_cell::read_progress::InflightBasis;
use rtdb_session::node_runtime::Database;
use rtdb_session::serving::ServingDriver;
use rtdb_session::ranked_ivf;
use rtdb_session::{QueryView, ResultCursor, ServingScope, StatementRead};
use rtdb_session::{auth::SessionIdentity, cut::{QuerySource, Reads}, query_arguments::{QueryArguments, prepare_read}};
use rtdb_session::restart::{READ_RESTARTS, after_delivery, restarts_code, restarts_exhausted};
use rtdb_session::QueryFiles;
#[cfg(test)]
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::custody_release::CustodyGroupId;
use rtdb_types::{TableRef, Timestamp, rtdb_v1::{At, Basis, ClaimEvidence, ClaimFootprint, LabelScope}};
use sha2::{Digest, Sha256};
use tonic::{Response, Status};

use rtdb_native_api::flight::wire;
use crate::{
    service::{Call, Output, Service},
};

use super::{
    MAX_PAGE_ROWS,
    proto::{self, at::Selection},
    trailer,
};

#[cfg(feature = "multi")]
pub(super) fn follower_assignment(route: &crate::follower::FollowerRoute) -> proto::FollowerProgress {
    proto::FollowerProgress {
        database: route.assignment.database.clone(),
        database_id: route.assignment.database_id.as_bytes().to_vec(),
        placement_epoch: route.assignment.placement_epoch,
        assignment: route.assignment.assignment.as_bytes().to_vec(),
        endpoint: route.endpoint.to_string(),
        ..Default::default()
    }
}

#[cfg(feature = "multi")]
fn follower_progress(route: &crate::follower::FollowerRoute, progress: Option<rtdb_session::MultiFollowerProgress>)
    -> Option<(u64, proto::FollowerProgress)> {
    progress.map(|progress| (progress.applied_position, proto::FollowerProgress {
        writer_head: Some(progress.writer_head.into()),
        writer_head_position: progress.writer_head_position,
        retained_from: Some(progress.retained_from.into()),
        retained_from_position: progress.retained_from.position(),
        ..follower_assignment(route)
    }))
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
    if query.observe_receiver_clock { hash.update(b"receiver-clock"); }
    if query.custody_release_evidence { hash.update(b"custody-release-evidence"); }
    if let Some(review) = &query.custody_review {
        hash.update(b"custody-review");
        hash.update(Sha256::digest(review.encode_to_vec()));
    }
    if let Some(hold) = &query.scoped_hold { hash.update(b"scoped-hold"); hash.update(hold); }
    if let Some(read) = &query.exact_read_scope { hash.update(b"exact-read"); hash.update(read); }
    if query.require_clear_rank_input { hash.update(b"clear-rank-input"); }
    if query.observe_applied_position { hash.update(b"observe-applied-position"); }
    if query.verify_ranked_artefacts { hash.update(b"ranked-artefact-readiness"); }
    if let Some(ranked) = &query.ranked_ivf {
        hash.update(b"ranked-ivf");
        hash.update(Sha256::digest(ranked.encode_to_vec()));
    }
    hash.finalize().into()
}

#[cfg(test)]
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

enum QueryTarget {
    Catalog(Arc<Database>),
    ExactReplica(crate::ExactReplicaAttachment),
}

struct OpenedQuery {
    cursor: ResultCursor,
    target: QueryTarget,
    issuer: Option<ReadTokenIssuer>,
    labels: Option<LabelScope>,
    page: PageToken,
    limit: u64,
    trailer: proto::QueryTrailer,
    custody_groups: BTreeSet<CustodyGroupId>,
    key_generation: Option<u64>,
    scoped_hold_until: Option<Timestamp>,
    exact_read: Option<Arc<super::exact_read::ExactRead>>,
    /// What the query delivers under, where it reads a snapshot it opened itself.
    inflight: Option<InflightBasis>,
}

struct SelectedQuery {
    view: QueryView,
    storage: Option<QueryFiles>,
    follower: Option<(u64, proto::FollowerProgress)>,
}

impl Service {
    async fn query_view(
        &self, call: &Call, driver: &dyn ServingDriver, source: QuerySource, visibility: Option<&ServingScope>,
        request: &proto::QueryRequest, now: Timestamp,
    ) -> Result<SelectedQuery, Status> {
        #[cfg(feature = "multi")]
        if let Some(route) = self.follower() {
            let (view, progress) = if request.verify_ranked_artefacts {
                route.reader.query_ranked_artefacts(&call.database, source, now, request.observe_applied_position, &call.cancellation).await
            } else {
                route.reader.query(source, now, request.observe_applied_position, &call.cancellation).await
            }.map_err(error::follower)?;
            return Ok(SelectedQuery { view, storage: None, follower: follower_progress(route, progress) });
        }
        if call.session.caller.principal.workload_grant().is_some() {
            let (_, cut) = self.workload_root_cut(call).await?;
            let view = super::workload_root(driver)?.query_workload_root(source, cut, now, &call.cancellation).await.map_err(error::anomaly)?;
            return Ok(SelectedQuery { view, storage: None, follower: None });
        }
        let view = match visibility {
            Some(scope) => super::row_visibility(driver)?.query_scoped(source, request.track, now, scope, &call.cancellation).await,
            None if request.verify_ranked_artefacts => driver.query_ranked_artefacts(&call.database, source, now, &call.cancellation).await,
            None if !request.track => {
                let (view, storage) = driver.query_sql(source, now, &call.cancellation).await.map_err(error::anomaly)?;
                return Ok(SelectedQuery { view, storage, follower: None });
            }
            None => driver.query(source, false, now, &call.cancellation).await,
        }.map_err(error::anomaly)?;
        Ok(SelectedQuery { view, storage: None, follower: None })
    }

    pub(super) async fn v1_query(
        &self,
        call: Call,
        request: proto::QueryRequest,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let (opened, first) = self.open_first_batch(&call, request).await.map_err(|status| call.error(status))?;
        let OpenedQuery { mut cursor, target, issuer, labels, page, limit, trailer: mut trailer_msg, custody_groups, key_generation, scoped_hold_until, exact_read, inflight } = opened;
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
            service.check_target_delivery(&call, &target, page.basis, key_generation, &custody_groups, exact_read.as_deref(), inflight.as_ref()).await?;
            service.check_hold_deadline(scoped_hold_until)?;
            call.handoff(initial, cutoff).map_err(error::map_status)?;
            yield schema_frame;
            let mut skip = page.offset;
            let mut remaining = limit;
            let mut sent = 0_u64;
            let mut first = Some(first);
            loop {
                service.check_target_attachment(&call, &target)?;
                let encode = |batch: &OwnedBatch| -> Result<_, Status> {
                    let rows = batch.batch().num_rows() as u64;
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
                    service.check_target_delivery(&call, &target, page.basis, key_generation, &custody_groups, exact_read.as_deref(), inflight.as_ref()).await?;
                    service.check_hold_deadline(scoped_hold_until)?;
                    call.handoff(grant, cutoff).map_err(error::map_status)?;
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
            service.check_target_delivery(&call, &target, page.basis, key_generation, &custody_groups, exact_read.as_deref(), inflight.as_ref()).await?;
            service.check_hold_deadline(scoped_hold_until)?;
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
        &self, call: &Call, request: proto::QueryRequest,
    ) -> Result<(OpenedQuery, Option<OwnedBatch>), Status> {
        let mut restarted = 0;
        loop {
            let attempt = async {
                let mut opened = self.open_v1_query(call, request.clone()).await?;
                let first = opened.cursor.next_batch().await.map_err(error::anomaly)?;
                Ok::<_, Status>((opened, first))
            }.await;
            match attempt {
                Err(status) if error::restarts_read(&status, restarts_code) && restarted == READ_RESTARTS => {
                    return Err(error::anomaly(restarts_exhausted()));
                }
                Err(status) if error::restarts_read(&status, restarts_code) => restarted += 1,
                opened => return opened,
            }
        }
    }

    fn check_target_attachment(&self, call: &Call, target: &QueryTarget) -> Result<(), Status> {
        match target {
            QueryTarget::Catalog(database) => self.check_attachment(call, database),
            QueryTarget::ExactReplica(replica) => {
                let current = self.exact_replica(call)?;
                if Arc::ptr_eq(&current.driver, &replica.driver) && current.instance == replica.instance {
                    Ok(())
                } else {
                    Err(error::map_status(crate::state::placement_changed()))
                }
            }
        }
    }

    async fn check_target_delivery(
        &self, call: &Call, target: &QueryTarget, basis: Basis, generation: Option<u64>,
        groups: &BTreeSet<CustodyGroupId>, read: Option<&super::exact_read::ExactRead>, inflight: Option<&InflightBasis>,
    ) -> Result<(), Status> {
        match target {
            QueryTarget::Catalog(database) => {
                self.check_scoped_query_delivery(call, database, basis, generation, groups, read).await?;
                if let Some(inflight) = inflight {
                    database.serving_driver().check_erased_since(inflight, &call.cancellation).await.map_err(error::anomaly)?;
                }
                self.check_attachment(call, database)
            }
            QueryTarget::ExactReplica(replica) => {
                self.check_target_attachment(call, target)?;
                replica.driver.check_read_delivery(generation, groups, &call.cancellation).await.map_err(error::anomaly)?;
                if let Some(inflight) = inflight {
                    replica.driver.check_erased_since(inflight, &call.cancellation).await.map_err(error::anomaly)?;
                }
                self.check_target_attachment(call, target)
            }
        }
    }

    fn page_token_expiry(&self) -> Timestamp {
        let ttl = i64::try_from(self.0.config.page_token_ttl.as_micros()).unwrap_or(i64::MAX);
        Timestamp(self.0.node.now().0.saturating_add(ttl))
    }

    fn check_hold_deadline(&self, deadline: Option<Timestamp>) -> Result<(), Status> {
        if deadline.is_some_and(|deadline| self.0.node.now() >= deadline) {
            return Err(super::scoped_hold::hold_unavailable());
        }
        Ok(())
    }

    async fn check_scoped_query_delivery(
        &self, call: &Call, database: &Database, basis: Basis, generation: Option<u64>,
        groups: &BTreeSet<CustodyGroupId>, read: Option<&super::exact_read::ExactRead>,
    ) -> Result<(), Status> {
        if let Some(read) = read {
            read.check()?;
            #[cfg(feature = "multi")]
            if let Some(route) = self.follower() {
                route.reader.check_retained_delivery(&call.cancellation)
                    .await.map_err(error::follower)?;
                return read.check();
            }
            return Err(error::unsupported(super::exact_read::FEATURE));
        }
        self.check_query_delivery(call, database, basis, generation, groups).await
    }

    pub(super) async fn check_query_delivery(&self, call: &Call, database: &Database, _basis: Basis, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>) -> Result<(), Status> {
        #[cfg(feature = "multi")]
        if let Some(route) = self.follower() {
            return route.reader.check_delivery(_basis, self.0.node.now(), &call.cancellation).await.map_err(error::follower);
        }
        if call.session.caller.principal.workload_grant().is_some() {
            let (admitted, cut) = self.workload_root_cut(call).await?;
            if !std::ptr::eq(admitted.as_ref(), database) || !groups.is_empty()
                || _basis.database_id() != cut.basis.database_id() || _basis > cut.basis
            {
                return Err(error::unsupported("managed-workload.read-root"));
            }
        }
        check_read_delivery(call, database, generation, groups).await
    }

    async fn open_exact_replica_query(
        &self,
        call: &Call,
        request: proto::QueryRequest,
    ) -> Result<OpenedQuery, Status> {
        let source = request
            .source
            .as_ref()
            .ok_or_else(|| error::incorrect("Query requires a Source"))?;
        let layer = proto::Layer::try_from(source.layer)
            .map_err(|_| error::incorrect("Unknown source layer"))?;
        require_main_source(&source.branch, layer)?;
        let selection = source.at.as_ref().and_then(|at| at.selection.as_ref());
        if source.at.is_some() && selection.is_none() {
            return Err(error::incorrect("Empty At selector"));
        }
        if !matches!(selection, Some(Selection::Exactly(_) | Selection::AtLeast(_)))
            || request.track || request.scoped_hold.is_some()
            || request.observe_receiver_clock || request.observe_applied_position
            || request.custody_release_evidence || request.custody_review.is_some()
            || request.require_clear_rank_input || request.verify_ranked_artefacts
            || request.ranked_ivf.is_some() || request.exact_read_scope.is_some()
        {
            return Err(error::unsupported("query.exact-read"));
        }
        call.session.caller.principal
            .authorize_database(&call.database, rtdb_session::auth::DatabaseAccess::Read)
            .map_err(error::anomaly)?;
        let replica = self.exact_replica(call)?;
        let authority = if request.page.is_some() {
            Some(replica.driver.read_tokens().ok_or_else(|| error::unsupported("query.page"))?)
        } else {
            None
        };
        let request_hash = fingerprint(&request);
        let (limit, after) = match &request.page {
            Some(page) if (1..=MAX_PAGE_ROWS).contains(&page.limit) => {
                (u64::from(page.limit), page.after.as_slice())
            }
            Some(_) => {
                return Err(error::incorrect(
                    "Query page limit is outside Capabilities limits",
                ));
            }
            None => (u64::MAX, &[][..]),
        };
        let (continuation, issuer) = match authority {
            Some(authority) if !after.is_empty() => {
                let (page, issuer) = authority.resume_page_in(after, None, self.0.node.now()).await.map_err(error::anomaly)?;
                if page.request != request_hash {
                    return Err(error::incorrect("Continuation belongs to a different query"));
                }
                (Some(page), Some(issuer))
            }
            Some(authority) => (None, Some(authority.issuer().await.map_err(error::anomaly)?)),
            None => (None, None),
        };
        let now = self.0.node.now();
        let exact = continuation.is_none() && matches!(selection, Some(Selection::Exactly(_)));
        let (query_source, clock, offset) = applied_source(selection, continuation, now, sql_reads(call, &request))?;
        let (view, storage) = replica.driver.query_sql(
            query_source,
            now,
            &call.cancellation,
        ).await.map_err(error::anomaly)?;
        let cut = view.cut.system_time;
        let clock = if exact { cut } else { clock };
        let inflight = InflightBasis::of(&view.snapshot);
        let context = StatementRead::from_view(
            &call.database, storage.as_ref().unwrap_or(&replica.files), Some(view.snapshot),
            Arc::clone(&replica.memory), clock, &call.cancellation,
        ).and_then(|read| read.with_wire_cut(cut, clock.into())).map_err(error::anomaly)?
            .with_query_cpu(replica.cpu.as_ref())
            .with_scoped_rows(&call.database, view.label_filter.as_ref(), view.custody_scan.as_ref())
            .map_err(error::anomaly)?;
        let parameters = request.params_ipc.map(|bytes| {
            QueryArguments::from_ipc(Buffer::from(call.retain_request_bytes(bytes)), context.memory()).map_err(error::anomaly)
        }).transpose()?;
        let types = parameters.as_ref().map_or(&[][..], QueryArguments::types);
        let scope = uuid::Uuid::from_bytes(replica.driver.database_id());
        let prepared = self.0.v1.plans.prepare(scope, &request.sql, &context, types, None).map_err(error::anomaly)?;
        let (cursor, _) = context.execute_query(&prepared, parameters.as_ref(), false).await.map_err(error::anomaly)?;
        let page = PageToken { basis: view.cut.basis, clock, offset, request: request_hash };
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
            custody_groups: view.custody_groups,
            key_generation: view.key_generation,
            scoped_hold_until: None,
            exact_read: None,
            inflight: Some(inflight),
        })
    }

    async fn open_v1_query(
        &self,
        call: &Call,
        mut request: proto::QueryRequest,
    ) -> Result<OpenedQuery, Status> {
        if call.session.exact_replica().is_some() {
            return self.open_exact_replica_query(call, request).await;
        }
        let source = request
            .source
            .as_ref()
            .ok_or_else(|| error::incorrect("Query requires a Source"))?;
        let layer = proto::Layer::try_from(source.layer)
            .map_err(|_| error::incorrect("Unknown source layer"))?;
        require_main_source(&source.branch, layer)?;
        let selection = source.at.as_ref().and_then(|at| at.selection.as_ref());
        if source.at.is_some() && selection.is_none() {
            return Err(error::incorrect("Empty At selector"));
        }
        if call.session.exact_read_only() && (
            !matches!(selection, Some(Selection::Exactly(_) | Selection::AtLeast(_)))
                || request.track || request.scoped_hold.is_some()
                || request.observe_receiver_clock || request.observe_applied_position
                || request.custody_release_evidence || request.custody_review.is_some()
                || request.require_clear_rank_input || request.verify_ranked_artefacts
                || request.ranked_ivf.is_some() || request.exact_read_scope.is_some()
        ) {
            return Err(error::unsupported("query.exact-read"));
        }
        if request.exact_read_scope.is_some() && (
            !self.follower_only() || !matches!(selection, Some(Selection::Exactly(_))) ||
            request.scoped_hold.is_some() || request.observe_receiver_clock || request.custody_release_evidence ||
            request.custody_review.is_some() || request.require_clear_rank_input ||
            request.verify_ranked_artefacts || request.ranked_ivf.is_some()
        ) {
            return Err(error::unsupported(super::exact_read::FEATURE));
        }
        let workload = call.session.caller.principal.workload_grant();
        if workload.is_some() && (
            !matches!(selection, Some(Selection::Exactly(_) | Selection::Linearizable(_) | Selection::AtLeast(_)))
                || request.custody_release_evidence
                || request.require_clear_rank_input
                || request.verify_ranked_artefacts
                || request.ranked_ivf.is_some()
        ) {
            return Err(error::unsupported("managed-workload.read-root"));
        }
        if workload.is_some_and(rtdb_session::auth::VerifiedWorkloadGrant::is_custody_reader)
            && (!matches!(selection, Some(Selection::Exactly(_))) || request.track || request.page.is_some()
                || request.observe_receiver_clock || request.observe_applied_position)
        {
            return Err(error::unsupported("managed-workload.read-custody"));
        }
        if self.follower_only() {
            if matches!(selection, Some(Selection::Linearizable(_) | Selection::AsOfMicros(_))) {
                return Err(error::unsupported("query.follower-source"));
            }
            if request.observe_receiver_clock || request.custody_release_evidence {
                return Err(error::unsupported("query.follower-authority"));
            }
        }
        let database = self.wire_database(call, &source.branch, layer).await?;
        let exact_read = request.exact_read_scope.as_deref()
            .map(|handle| self.exact_read(call, &database, handle)).transpose()?;
        let driver = database.serving_driver();
        let mut visibility = self.serving_scope(call, driver)?;
        let scoped_hold = match request.scoped_hold.as_deref() {
            Some(handle) => {
                let scope = visibility.as_ref().ok_or_else(super::scoped_hold::hold_unavailable)?;
                let Some(Selection::Exactly(basis)) = selection else { return Err(super::scoped_hold::hold_unavailable()); };
                let hold = self.read_scoped_hold(call, &database, driver, scope, handle).await?;
                if basis.value.as_slice() != hold.basis.to_bytes() {
                    return Err(super::scoped_hold::hold_unavailable());
                }
                Some(hold)
            }
            None => None,
        };
        if request.custody_review.is_some() {
            return Err(error::anomaly(rtdb_types::transaction_api::branches_retired()));
        }
        if request.require_clear_rank_input && (
            !request.track || !matches!(selection, Some(Selection::Exactly(_)))
                || request.custody_release_evidence || visibility.is_some()
                || !driver.features().contains(&super::CLEAR_RANK_INPUT)
                || !database.wire_tokens_supported()
        ) {
            return Err(error::unsupported(super::CLEAR_RANK_INPUT));
        }
        if request.verify_ranked_artefacts && (
            !request.require_clear_rank_input || request.page.is_some()
                || !driver.features().contains(&super::RANKED_ARTEFACT_READINESS)
        ) {
            return Err(error::unsupported(super::RANKED_ARTEFACT_READINESS));
        }
        let ranked_reader = if request.ranked_ivf.is_some() {
            if !request.require_clear_rank_input {
                return Err(error::unsupported(super::RANKED_IVF));
            }
            let ranked = driver.ranked_ivf()
                .ok_or_else(|| error::unsupported(super::RANKED_IVF))?;
            if !request.sql.is_empty() || request.params_ipc.is_some() || request.page.is_some() || request.verify_ranked_artefacts {
                return Err(error::incorrect("Ranked IVF supplies its own query body and returns a single bounded window"));
            }
            Some(ranked)
        } else {
            None
        };
        if request.observe_receiver_clock {
            return Err(error::unsupported(super::RECEIVER_CLOCK));
        }
        if request.observe_applied_position && (
            !call.session.caller.verified_credential || visibility.is_some()
                || call.session.fresh_replica
                || !database.wire_tokens_supported()
        ) {
            return Err(error::unsupported(super::APPLIED_POSITION));
        }
        if request.custody_release_evidence {
            if visibility.is_some() {
                self.authorize_scoped_custody(call)?;
            } else {
                self.custody_route(call)?;
                if !database.wire_tokens_supported() {
                    return Err(error::unsupported("custody release proof"));
                }
            }
        }
        if let Some(scope) = &mut visibility {
            scope.custody_evidence = request.custody_release_evidence;
            scope.hold = scoped_hold.as_ref().map(|hold| hold.id);
        }
        let authority = if request.track || request.page.is_some() || request.observe_receiver_clock || request.custody_release_evidence && visibility.is_none() {
            if !database.wire_tokens_supported() {
                return Err(error::unsupported(if request.track { "query.track" } else { "query.page" }));
            }
            Some(database.read_tokens().map_err(error::anomaly)?)
        } else { None };
        let raw_scope = uuid::Uuid::from_bytes(driver.database_id());
        let scope = visibility.as_ref().map_or(raw_scope, |scope| {
            uuid::Uuid::from_bytes(scope.labels.main_read_database_id(*raw_scope.as_bytes()))
        });
        let workload_binding = workload.map(|grant| {
            let (authority, _, _) = grant.assignment(&call.database, driver.database_id(), self.0.node.now())
                .map_err(error::anomaly)?;
            authority.assignment_binding().map_err(error::anomaly)?
                .ok_or_else(|| error::unsupported("managed-workload.read-root"))
        }).transpose()?;
        let request_hash = {
            let _encoding = request.ranked_ivf.as_ref().map(|ranked| call.reserve(ranked.encoded_len())).transpose()?;
            let request_hash = fingerprint(&request);
            if let Some((grant, binding)) = workload.zip(workload_binding) {
                let mut hash = Sha256::new();
                hash.update(b"rtdb.v1/workload-root-query\0");
                hash.update(grant.receipt_namespace());
                hash.update(binding);
                hash.update(request_hash);
                hash.finalize().into()
            } else {
                request_hash
            }
        };
        let ranked_ivf = request.ranked_ivf.take().zip(ranked_reader)
            .map(|(request, reader)| read_ranked_ivf(request).map(|request| (request, reader)))
            .transpose()?;
        let (limit, after) = match &request.page {
            Some(page) if (1..=MAX_PAGE_ROWS).contains(&page.limit) => {
                (u64::from(page.limit), page.after.as_slice())
            }
            Some(_) => {
                return Err(error::incorrect(
                    "Query page limit is outside Capabilities limits",
                ));
            }
            None => (u64::MAX, &[][..]),
        };
        let (continuation, issuer) = match authority {
            Some(authority) if !after.is_empty() => {
                let (page, issuer) = authority.resume_page_in(after, visibility.as_ref().map(|scope| &scope.labels), self.0.node.now()).await.map_err(error::anomaly)?;
                if page.request != request_hash {
                    return Err(error::incorrect("Continuation belongs to a different query"));
                }
                (Some(page), Some(issuer))
            }
            Some(authority) => (None, Some(authority.issuer().await.map_err(error::anomaly)?)),
            None => (None, None),
        };
        let mut ranked_catalog = None;
        let mut shared_plans = None;
        let (context, page, cut, scoped_claim, custody_groups, key_generation, custody_contributors, scoped_source_basis, follower_evidence, inflight) = if let Some(read) = &exact_read {
            let (at, _, offset) = applied_at(selection, continuation, read.time)?;
            let At::Exactly(basis) = at else {
                return Err(error::unsupported(super::exact_read::FEATURE));
            };
            let context = read.page_context(basis, request.track, &call.cancellation)?;
            let page = PageToken { basis, clock: read.time, offset, request: request_hash };
            let progress = request.observe_applied_position.then(|| (basis.position(), read.assignment.clone()));
            (context, page, read.time, None, BTreeSet::new(), None, None, None, progress, None)
        } else {
            let now = self.0.node.now();
            let exact = continuation.is_none() && matches!(selection, Some(Selection::Exactly(_)));
            let (query_source, clock, offset) = applied_source(selection, continuation, now, sql_reads(call, &request))?;
            let SelectedQuery { view, storage, follower } = if let Some((ranked, reader)) = &ranked_ivf {
                #[cfg(feature = "multi")]
                if self.follower().is_some() {
                    return Err(error::follower(ranked_ivf::unsupported()));
                }
                let (view, catalog) = reader.query_ranked_ivf(query_source, &ranked.target, now, &call.cancellation)
                    .await.map_err(error::anomaly)?;
                ranked_catalog = Some(catalog);
                SelectedQuery { view, storage: None, follower: None }
            } else {
                self.query_view(call, driver, query_source, visibility.as_ref(), &request, now).await?
            };
            let cut = view.cut.system_time;
            let inflight = InflightBasis::of(&view.snapshot);
            let mounted = ranked_catalog.as_ref().and_then(|catalog| catalog.mounted_files());
            let (context, clock) = if let Some(storage) = mounted {
                let context = StatementRead::from_view(&call.database, storage, Some(view.snapshot), Arc::clone(call.memory()), cut, &call.cancellation).map_err(error::anomaly)?
                    .with_wire_cut(cut, cut.into()).map_err(error::anomaly)?;
                (context, cut)
            } else if visibility.is_some() {
                let clock = scoped_hold.as_ref().map_or_else(|| continuation.map_or(now, |page| page.clock), |hold| hold.valid_at);
                let context = StatementRead::from_view(&call.database, &database.query_files(), Some(view.snapshot), Arc::clone(call.memory()), clock, &call.cancellation).map_err(error::anomaly)?
                    .with_wire_cut(cut, clock.into()).map_err(error::anomaly)?;
                (context, clock)
            } else {
                let clock = if exact { cut } else { clock };
                let context = if self.follower_only() || workload.is_some() {
                    StatementRead::from_view(&call.database, &database.query_files(), Some(view.snapshot), Arc::clone(call.memory()), clock, &call.cancellation).map_err(error::anomaly)?.with_wire_cut(cut, clock.into())
                } else {
                    shared_plans = Some(self.0.node.shared_plans());
                    self.wire_context(call, &database, false).await?.replace_snapshot(view.snapshot, storage, cut, clock.into())
                }.map_err(error::anomaly)?;
                (context, clock)
            };
            let context = context.with_scoped_rows(&call.database, view.label_filter.as_ref(), view.custody_scan.as_ref()).map_err(error::anomaly)?;
            let page = PageToken { basis: view.cut.basis, clock, offset, request: request_hash };
            (context, page, cut, view.claim, view.custody_groups, view.key_generation, view.custody_contributors, view.scoped_source_basis, follower, Some(inflight))
        };
        if request.require_clear_rank_input && (
            !custody_groups.is_empty() || !custody_contributors.as_ref().is_some_and(BTreeSet::is_empty)
        ) {
            return Err(error::unsupported(super::CLEAR_RANK_INPUT));
        }
        let (cursor, footprint, ranked_result) = if let Some((ranked, _)) = ranked_ivf {
            let generation = ranked.target.generation;
            let (cursor, count, approximate) = ranked_catalog.ok_or_else(|| error::unsupported(super::RANKED_IVF))?
                .execute(context, ranked).await.map_err(error::anomaly)?;
            let result = proto::RankedIvfResult { generation, approximate, candidate_count: count as u32 };
            (cursor, ClaimFootprint::default(), Some(result))
        } else {
            let parameters = request.params_ipc.map(|bytes| {
                QueryArguments::from_ipc(Buffer::from(call.retain_request_bytes(bytes)), context.memory()).map_err(error::anomaly)
            }).transpose()?;
            let types = parameters.as_ref().map_or(&[][..], QueryArguments::types);
            let prepared = if workload.is_some() {
                prepare_read(&request.sql, &context, types, shared_plans).map_err(error::anomaly)?
            } else {
                self.0.v1.plans.prepare(scope, &request.sql, &context, types, shared_plans).map_err(error::anomaly)?
            };
            let (cursor, footprint) = context.execute_query(&prepared, parameters.as_ref(), request.track).await.map_err(error::anomaly)?;
            (cursor, footprint, None)
        };
        let claim = if visibility.is_some() && request.track {
            let claim = scoped_claim.ok_or_else(|| error::unsupported("query.track"))?;
            Some(proto::Claim { value: claim.into_bytes() })
        } else if request.track {
            let issuer = issuer.as_ref().ok_or_else(|| error::unsupported("query.track"))?;
            let evidence = ClaimEvidence {
                scope: rtdb_types::rtdb_v1::claim_scope(page.basis),
                footprint,
            };
            let claim = if let Some(binding) = workload_binding {
                issuer.seal_workload_claim(&evidence, binding).await.map_err(error::anomaly)?
            } else {
                issuer.seal_claim(&evidence).await.map_err(error::anomaly)?
            };
            let value = claim.into_bytes();
            Some(proto::Claim { value })
        } else { None };
        let (custody_release_proof, custody_release_inventory) = if request.custody_release_evidence {
            let contributors = custody_contributors.ok_or_else(|| error::unsupported("complete custody release inventory"))?;
            if visibility.is_some() {
                let source = scoped_source_basis.ok_or_else(|| error::unsupported("complete custody release inventory"))?;
                let proof = self.scoped_custody_read(call, &database, page.basis, source, key_generation, contributors).await?;
                (Some(proof), None)
            } else {
                let issuer = issuer.as_ref().ok_or_else(|| error::unsupported("custody release proof"))?;
                let (proof, inventory) = self.custody_read_proof(call, &database, issuer, page.basis, key_generation,
                    contributors).await?;
                (Some(proof), Some(inventory))
            }
        } else { (None, None) };
        let (applied_position, follower_progress) = match follower_evidence {
            Some((position, progress)) => (Some(position), Some(progress)),
            None => (request.observe_applied_position.then(|| page.basis.position()), None),
        };
        let trailer = proto::QueryTrailer {
            basis: Some(page.basis.into()),
            system_time_micros: cut.0,
            claim,
            next: None,
            receiver_clock: None,
            custody_release_proof,
            custody_release_inventory,
            applied_position,
            follower_progress,
            ranked_ivf: ranked_result,
        };
        Ok(OpenedQuery { cursor, target: QueryTarget::Catalog(database), issuer, labels: visibility.map(|scope| scope.labels), page, limit, trailer, custody_groups, key_generation, scoped_hold_until: scoped_hold.map(|hold| hold.expires_at), exact_read, inflight })
    }
}

fn read_ranked_ivf(ranked: proto::RankedIvf) -> Result<ranked_ivf::Request, Status> {
    let request = ranked_ivf::Request {
        target: ranked_ivf::Target { table: TableRef::new(ranked.schema, ranked.table), index: ranked.index, generation: ranked.generation },
        valid: Timestamp(ranked.valid_at_micros.ok_or_else(|| error::incorrect("Ranked IVF requires a valid instant"))?),
        k: ranked.k as usize,
        probe: ranked.probe,
        filters: ranked.filters.into_iter().map(|filter| (filter.column, filter.values)).collect(),
        staged: ranked.staged.into_iter().map(|staged| ranked_ivf::Staged {
            identity_key: staged.identity_key,
            replacement: staged.replacement.map(|replacement| ranked_ivf::Replacement {
                embedding: replacement.embedding,
                filter_values: replacement.filter_values.into_iter().map(|cell| cell.value).collect(),
            }),
        }).collect(),
    };
    request.validate().map_err(error::anomaly)?;
    Ok(request)
}

pub(super) async fn check_read_delivery(call: &Call, database: &Database, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>) -> Result<(), Status> {
    if generation.is_none() && groups.is_empty() { return Ok(()); }
    let driver = database.serving_driver();
    driver.check_read_delivery(generation, groups, &call.cancellation).await.map_err(error::anomaly)
}

fn applied_source(
    selection: Option<&Selection>,
    continuation: Option<PageToken>,
    now: Timestamp,
    reads: Reads,
) -> Result<(QuerySource, Timestamp, u64), Status> {
    Ok(match continuation {
        Some(page) => (QuerySource::continuing(&page, reads), page.clock, page.offset),
        None => {
            let (at, clock, offset) = applied_at(selection, None, now)?;
            (QuerySource::new(at, reads), clock, offset)
        }
    })
}

fn applied_at(
    selection: Option<&Selection>,
    continuation: Option<PageToken>,
    now: Timestamp,
) -> Result<(At, Timestamp, u64), Status> {
    let read_basis = |basis: &proto::Basis| Basis::from_bytes(&basis.value).map_err(error::anomaly);
    Ok(match continuation {
        Some(page) => (At::Exactly(page.basis), page.clock, page.offset),
        None => match selection {
            None | Some(Selection::Latest(_)) => (At::Latest, now, 0),
            Some(Selection::AtLeast(basis)) => (At::AtLeast(read_basis(basis)?), now, 0),
            Some(Selection::Exactly(basis)) => (At::Exactly(read_basis(basis)?), now, 0),
            Some(Selection::Linearizable(_)) => (At::Linearizable, now, 0),
            Some(Selection::AsOfMicros(time)) => (At::AsOf(Timestamp(*time)), Timestamp(*time), 0),
        },
    })
}

fn sql_reads(call: &Call, request: &proto::QueryRequest) -> Reads {
    Reads::Sql { database: call.database.clone(), sql: request.sql.clone() }
}

#[cfg(test)]
mod tests {
    use rtdb_columnar::MemoryBudget;
    use rtdb_session::ScopedLabels;
    use rtdb_types::Value;
    use super::*;
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};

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
        let array = Arc::clone(stream.pages()[0].batch().column(0));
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

    #[tokio::test]
    async fn a_label_scoped_view_reads_only_the_rows_its_scope_reads() {
        use rtdb_fold::PartitionState;
        use rtdb_fold::live::TransactionBuffer;
        use rtdb_fold::meta::Visibility;
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_types::{Interval, StructFields, TransactionKey, TxId};
        use tokio_util::sync::CancellationToken;

        let docs = TableRef::new("public", "docs");
        let state = PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys()).unwrap();
        for (id, label) in [(1, 1u8), (2, 2)] {
            let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id + 1) };
            let mut transaction = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 24)).unwrap();
            transaction.put(docs.clone(), StructFields::from([
                ("_id".into(), Value::I64(id)),
                ("label".into(), Value::Binary(vec![label])),
            ]), Interval::ALL).unwrap();
            state.apply(&transaction.stage().unwrap()).unwrap();
        }
        let labels = ScopedLabels {
            scope: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::new() },
            governed: vec![(docs, Visibility { column: "label".into() })],
        };

        let ids = async |labels: Option<&ScopedLabels>| {
            let memory = MemoryBudget::new(1 << 24);
            let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
            let view = rtdb_testkit::snapshot::over_bare_snapshot(state.value().snapshot());
            let context = StatementRead::from_view(
                "xtdb", &QueryFiles::from(rtdb_cell::read_files::DatabaseFiles::from(storage)), Some(view.into()), memory, Timestamp(3), &CancellationToken::new(),
            ).unwrap().with_scoped_rows("xtdb", labels, None).unwrap();
            let prepared = prepare_read("SELECT _id FROM docs ORDER BY _id", &context, &[], None).unwrap();
            let (mut cursor, _) = context.execute_query(&prepared, None, false).await.unwrap();
            let mut ids = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                let batch = page.batch();
                for row in 0..batch.num_rows() {
                    ids.push(rtdb_columnar::read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), row).unwrap());
                }
            }
            ids
        };

        assert_eq!(ids(None).await, vec![Value::I64(1), Value::I64(2)]);
        assert_eq!(ids(Some(&labels)).await, vec![Value::I64(1)]);
    }
}
