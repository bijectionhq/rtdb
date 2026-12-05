use rtdb_auth::{GrantKind, Permit, Verb};
//! `rtdb.store.v1`: versioned ordered bytes with read, conditional append, watch, rank and size accounting.
//!
//! The actions carry no caller semantics. A read returns ordered entries
//! at one version, ascending or descending by key; an append commits its writes
//! only when no write committed after `since` intersects its read ranges and
//! the writer's clock at the ordering point lies in its window, and the
//! resolver stamps it there; a watch reports
//! the next version that wrote into its ranges. Every append outcome but
//! `outside` is a receipt under its key, a write-free validation included, so a
//! retry returns the first one.
//!
//! A scoped Store call checks every accessed range and written key against its
//! granted prefixes. Scoped appends disallow derives, whose written keys
//! the grant cannot bound. Declaration Read and Append additionally carry
//! a serving grant for the current pool, database and writer epoch.
//!
//! `Rank` runs the linked Store engine over RTDB's ordered entries.

use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use rtdb_types::store::read::{KeyRange, MAX_PAGE_ENTRIES, Projection, StorePage, StoreRead, ValueFilter};
use rtdb_session::feeds::StoreChanges;
use rtdb_session::feeds::StoreWatch;
use rtdb_session::serving::StorePort;
use rtdb_auth::{DatabaseAccess, SessionIdentity, ServingGrantRoute, VerifiedWorkloadGrant};
use rtdb_session::Adapter;
use rtdb_types::store::scope::StoreScope;
use rtdb_observe::storage_trace::{StoreAppendEvent, trace};
use sha2::{Digest, Sha256};
use {rtdb_value::{timestamp::Timestamp, position::WireBasis as Basis}, rtdb_types::rtdb_v1::At};
use tonic::Status;

use crate::v1::MAX_WAIT;
use rtdb_store_api::action::{ADDRESS_CLOSE_CAPABILITY, FACT_CLOSE_CAPABILITY};
use rtdb_native_api::error;
use rtdb_store_api::{StoreAction, StoreAppendInput, append_reply, database_id, ranges, reads_within, v1 as proto, within};
use crate::service::{Call, Service};

#[path = "store/access.rs"]
pub(crate) mod access;
#[cfg(feature = "multi")]
#[path = "store/hold_version.rs"]
mod hold_version;
#[path = "store/purge.rs"]
mod purge;
#[path = "store/read_reply.rs"]
mod read_reply;
#[path = "store/sizes.rs"]
mod sizes;
#[cfg(feature = "multi")]
#[path = "store/timed_append.rs"]
pub(crate) mod timed_append;
#[path = "store/writer.rs"]
mod writer;

pub(crate) const ADDRESS_CLOSE_PROVIDER_READY: bool = false;
pub(crate) const FACT_CLOSE_PROVIDER_READY: bool = false;

struct StoreBatch {
    basis: Basis,
    clock: Timestamp,
    pages: Vec<StorePage>,
    #[cfg(feature = "multi")]
    delivery: Option<rtdb_session::feeds::FollowerStoreDelivery>,
    hold: Option<rtdb_cell::database_handle::history::StoreReadTurn>,
}

/// Retain the selected cut until the action response is handed to Flight.
pub(crate) struct StoreReplyGuard {
    pub(crate) database: std::sync::Arc<rtdb_session::node_runtime::Database>,
    pub(crate) basis: Basis,
    ranges: Vec<KeyRange>,
    #[cfg(feature = "multi")]
    pub(crate) delivery: Option<rtdb_session::feeds::FollowerStoreDelivery>,
    pub(crate) hold: Option<rtdb_cell::database_handle::history::StoreReadTurn>,
}

struct RetainedStoreReply {
    bytes: Bytes,
    _guard: StoreReplyGuard,
}

impl AsRef<[u8]> for RetainedStoreReply {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

struct StoreRanges<'a> {
    service: &'a Service,
    surface: StorePort<'a>,
    scope: Option<&'a StoreScope>,
    database_id: [u8; 16],
    now: rtdb_value::timestamp::Timestamp,
    cancellation: &'a tokio_util::sync::CancellationToken,
    observation: std::sync::Mutex<RankObservation>,
    retained_basis: Option<Basis>,
    #[cfg(feature = "multi")]
    delivery: std::sync::Mutex<Option<rtdb_session::feeds::FollowerStoreDelivery>>,
    hold: std::sync::Mutex<Option<rtdb_cell::database_handle::history::StoreReadTurn>>,
}

struct RankObservation {
    oldest: Option<Basis>,
    ranges: Vec<KeyRange>,
}

impl ::store::source::RangeSource for StoreRanges<'_> {
    fn read(&self, read: ::store::source::RangeRead) -> impl std::future::Future<Output = anyhow::Result<::store::source::RangePages>> + Send {
        async move {
            let at = read.at.map_or(At::Latest, |at| At::Exactly(Basis::new(self.database_id, at.0)));
            if self.retained_basis.is_some_and(|basis| at != At::Exactly(basis)) {
                return Err(error::incorrect("A retained ranked page must read its admitted Version").into());
            }
            let limit = read.limit.clamp(1, MAX_PAGE_ENTRIES);
            let read_ranges: Vec<_> = read.ranges.into_iter()
                .map(|range| KeyRange { start: range.start, end: range.end })
                .collect();
            for range in &read_ranges {
                range.check().map_err(error::anomaly)?;
            }
            reads_within(self.scope, &read_ranges)?;
            let mut reads = read_ranges.iter().cloned().map(|range| {
                let after = read.after.clone().filter(|after| range.contains(after));
                StoreRead { range, after, limit, projection: Projection::Values, filter: None, reverse: read.reverse }
            });
            let batch = self.service.read_store_batch(self.surface, &mut reads, at, self.database_id, self.now, self.cancellation,
                None,
            ).await?;
            {
                let mut observation = self.observation.lock().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
                {
                    let mut held = self.hold.lock().map_err(|_| Status::internal("Rank retention state is unavailable"))?;
                    if observation.oldest.is_some() && (held.is_some() != batch.hold.is_some()
                        || held.as_ref().zip(batch.hold.as_ref()).is_some_and(|(prior, turn)| !prior.same_writer(turn)))
                    {
                        return Err(Status::unavailable("The Store writer changed during rank").into());
                    }
                    if let Some(turn) = batch.hold
                        && held.as_ref().is_none_or(|prior| turn.basis() < prior.basis())
                    {
                        *held = Some(turn);
                    }
                }
                observation.oldest = Some(observation.oldest.map_or(batch.basis, |prior| prior.min(batch.basis)));
                for range in rtdb_cell::database_handle::store_reads::closure_sensitive_store_ranges(read_ranges) {
                    if !observation.ranges.contains(&range) { observation.ranges.push(range); }
                }
            }
            #[cfg(feature = "multi")]
            if let Some(delivery) = batch.delivery {
                let mut admitted = self.delivery.lock().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
                rtdb_session::feeds::FollowerStoreDelivery::include_in(&mut admitted, delivery).map_err(error::follower)?;
            }
            let at = ::store::Version(batch.basis.position());
            let pages = batch.pages.into_iter().map(|page| ::store::source::RangePage {
                entries: page.entries.into_iter().map(|entry| ::store::Entry {
                    key: entry.key,
                    value: entry.value,
                    written: ::store::Version(entry.written.position()),
                }).collect(),
                resume: page.resume,
            }).collect();
            Ok(::store::source::RangePages { at, pages })
        }
    }
}

fn read_batch_basis(at: At, database_id: [u8; 16], expected_pages: usize, pages: &[StorePage]) -> Result<Basis, Status> {
    use read_reply::PageBasisMatch;

    let first = pages.first().filter(|_| pages.len() == expected_pages)
        .ok_or_else(|| Status::internal("A Store read must return one page per range in a nonempty batch"))?;
    let basis = first.cut.basis;
    let mut same_version = match at {
        At::Exactly(expected) => matches!(read_reply::match_page_basis(
            expected.database_id(), expected.position(), basis.database_id(), basis.position(),
        ), PageBasisMatch::Exact),
        _ => true,
    };
    for page in pages {
        let observed = page.cut.basis;
        match read_reply::match_page_basis(database_id, basis.position(), observed.database_id(), observed.position()) {
            PageBasisMatch::ForeignDatabaseId => return Err(Status::failed_precondition("The store database id changed")),
            PageBasisMatch::WrongVersion => same_version = false,
            PageBasisMatch::Exact => (),
        }
    }
    if !same_version {
        return Err(Status::internal("A Store read must return every page at the selected version"));
    }
    Ok(basis)
}

impl Service {
    pub(crate) async fn serve_store_action(
        &self, mut call: Call, action: arrow_flight::Action,
    ) -> Result<tonic::Response<crate::service::Output<arrow_flight::Result>>, Status> {
        let outcome = async {
            let action = StoreAction::decode(&action.r#type, action.body, cfg!(feature = "multi"))?;
            if call.session.caller.principal.workload_grant().is_some_and(|grant| matches!(grant.kind(), GrantKind::Provisioning)) {
                let (route, stated) = match &action {
                    StoreAction::Read(request) => (ServingGrantRoute::StoreRead, &request.database_id),
                    StoreAction::Append(request) => (ServingGrantRoute::StoreAppend, &request.database_id),
                    _ => return Err(Status::permission_denied("The workload grant admits declaration reads and submits")),
                };
                let epoch = rtdb_native_api::flight::wire::require_writer_epoch(call.store_epoch)?;
                let admitted = VerifiedWorkloadGrant::admit_serving(
                    &call.session.caller.principal, self.0.config.workload_scope.as_deref(),
                    &call.database, epoch, route, self.0.node.clock().as_ref(),
                ).await.map_err(error::anomaly)?;
                admitted.check(database_id(stated)?, self.0.node.now()).map_err(error::anomaly)?;
                let database = self.0.node.catalog().database(&call.database).map_err(error::anomaly)?;
                call.hold_attachment(&database);
                call.store_admission = Some((admitted, database));
            }
            self.store_action(&call, action).await
        }.await;
        self.action_body_response(call, outcome)
    }

    async fn store_action(&self, call: &Call, action: StoreAction) -> Result<Vec<u8>, Status> {
        match action {
            StoreAction::Read(request) => self.store_read(call, request).await,
            StoreAction::Append(request) => self.store_append(call, request).await,
            StoreAction::Watch(request) => self.store_watch(call, request).await,
            StoreAction::ChangedKeys(request) => self.store_changed_keys(call, request).await,
            StoreAction::Rank(request) => self.store_rank(call, request).await,
            StoreAction::StorageSizes(request) => self.store_storage_sizes(call, request).await,
            StoreAction::PurgeFloor(request) => self.store_purge_floor(call, request).await,
            StoreAction::FenceWriter(request) => self.store_fence_writer(call, request).await,
            StoreAction::HandoffWriter(request) => self.store_handoff_writer(call, request).await,
            StoreAction::ReadWriterHandoff(request) => self.store_read_writer_handoff(call, request).await,
            StoreAction::ClaimWriter(request) => self.store_claim_writer(call, request).await,
            #[cfg(feature = "multi")]
            StoreAction::HoldVersion(request) => self.store_hold_version(call, request).await,
            #[cfg(not(feature = "multi"))]
            StoreAction::HoldVersion(_) => Err(error::unsupported("rtdb.store.v1")),
        }
    }

    /// Selects the unscoped serving driver and checks a stated database id.
    /// A store grant is admitted on its exact database and current
    /// database id while it lives, and its scope returned: the action keeps
    /// every key it touches inside it before any effect.
    async fn store_database<'c>(
        &self, call: &'c Call, access: DatabaseAccess, stated: Option<&[u8]>,
    ) -> Result<(std::sync::Arc<rtdb_session::node_runtime::Database>, [u8; 16], Option<&'c StoreScope>), Status> {
        if call.session.caller.principal.label_scope().is_some() {
            return Err(error::unsupported("rtdb.store.v1 on a scoped route"));
        }
        let database = if let Some((_, database)) = &call.store_admission {
            database.clone()
        } else if self.follower_only() || call.session.fresh_replica {
            if call.session.store_release.is_none() || !matches!(access, DatabaseAccess::Read) {
                return Err(error::unsupported("rtdb.v1.route"));
            }
            call.session.caller.principal.authorize_database(&call.database, access).map_err(error::anomaly)?;
            let (_, attachment) = call.session.resolve_database(Some(&call.database), &self.0.node)?;
            attachment.ok_or_else(|| error::unsupported("rtdb.v1.route"))?
        } else {
            self.wire_attachment(call, Verb::Store(access)).await?
        };
        let driver = database.serving();
        driver.authorize_provisioned(call.session.caller.principal.user_id()).map_err(error::anomaly)?;
        let current = driver.database_id();
        if let Some(expected) = call.session.timed_store.as_ref().map(|session| session.database_id)
            && (expected != current || !call.session.holds_attachment(&database))
        {
            return Err(Status::failed_precondition("The timed Store session's writer attachment changed"));
        }
        let scope = match call.session.caller.principal.permits(Verb::Store(access), Some(&call.database)).map_err(error::anomaly)? {
            Permit::Workload(grant) if grant.kind() == GrantKind::Provisioning => {
                Some(self.check_declaration_attachment(call, &database).await?)
            }
            Permit::Workload(grant) => Some(grant.grant().admit_store(&call.database, current, self.0.node.now()).map_err(error::anomaly)?),
            Permit::Unscoped => None,
            Permit::Labelled(_) => return Err(error::unsupported("rtdb.store.v1 on a scoped route")),
        };
        if let Some(stated) = stated.filter(|stated| !stated.is_empty())
            && database_id(stated)? != current
        {
            return Err(Status::failed_precondition("The store database id changed"));
        }
        Ok((database, current, scope))
    }

    async fn check_declaration_attachment<'c>(
        &self, call: &'c Call, database: &rtdb_session::node_runtime::Database,
    ) -> Result<&'c StoreScope, Status> {
        let (admission, _) = call.store_admission.as_ref()
            .ok_or_else(|| Status::permission_denied("A serving grant must admit this declaration call"))?;
        let adapter = database.serving();
        adapter.adapter_scope(admission.writer_epoch(), Some(admission.pool())).await.map_err(error::anomaly)?;
        admission.check(database.database_id(), self.0.node.now()).map_err(error::anomaly)?;
        admission.declaration_keys().ok_or_else(|| Status::permission_denied("Declaration access needs a provisioning grant"))
    }

    async fn read_store_batch(
        &self, surface: StorePort<'_>,
        reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send), at: At, database_id: [u8; 16], now: Timestamp,
        cancellation: &tokio_util::sync::CancellationToken,
        retained: Option<rtdb_cell::database_handle::history::StoreReadTurn>,
    ) -> Result<StoreBatch, Status> {
        let expected_pages = reads.len();
        #[cfg(feature = "multi")]
        let (pages, delivery, hold) = if let Some(follower) = self.follower() {
            let (pages, delivery) = follower.reader.read_store_batch(reads, at, now, cancellation).await.map_err(error::follower)?;
            (pages, delivery, None)
        } else {
            let (pages, hold) = surface.read_store_batch_in_turn(reads, at, now, retained, cancellation).await.map_err(error::anomaly)?;
            (pages, None, Some(hold))
        };
        #[cfg(not(feature = "multi"))]
        let (pages, hold) = surface.read_store_batch_in_turn(reads, at, now, retained, cancellation).await.map_err(error::anomaly)?;
        let basis = read_batch_basis(at, database_id, expected_pages, &pages)?;
        Ok(StoreBatch {
            basis, clock: now, pages,
            #[cfg(feature = "multi")]
            delivery,
            #[cfg(feature = "multi")]
            hold,
            #[cfg(not(feature = "multi"))]
            hold: Some(hold),
        })
    }

    #[cfg(feature = "multi")]
    async fn check_follower_store_reply(
        &self, delivery: Option<&rtdb_session::feeds::FollowerStoreDelivery>, ranges: &[KeyRange],
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<(), Status> {
        if let Some(delivery) = delivery {
            let follower = self.follower().ok_or_else(|| Status::unavailable("The assigned Store follower is unavailable"))?;
            follower.reader.check_store_delivery(delivery, ranges, cancellation).await.map_err(error::follower)?;
        }
        Ok(())
    }

    pub(crate) async fn check_store_reply_guard(&self, call: &Call, guard: &StoreReplyGuard) -> Result<(), Status> {
        let surface = guard.database.serving().store();
        #[cfg(feature = "multi")]
        self.check_follower_store_reply(guard.delivery.as_ref(), &guard.ranges, &call.cancellation).await?;
        self.check_local_store_reply(surface, guard.basis, &guard.ranges, &call.cancellation, guard.hold.as_ref()).await?;
        if call.store_admission.is_some() {
            self.check_declaration_attachment(call, &guard.database).await?;
        }
        self.check_attachment(call, &guard.database)
    }

    pub(super) fn store_reply_stream(
        &self, call: Call, guard: StoreReplyGuard, bytes: Bytes,
    ) -> Result<tonic::Response<crate::service::Output<arrow_flight::Result>>, Status> {
        let mut headers = call.response(())?.metadata().clone();
        let bounded = guard.hold.as_ref().and_then(|turn| turn.delivery_deadline());
        if let Some(deadline) = bounded {
            call.fence_store_reply(&mut headers, deadline)?;
        }
        let service = self.clone();
        let stream: crate::service::Output<_> = Box::pin(async_stream::try_stream! {
            #[cfg(all(test, feature = "multi"))]
            if let Some(gate) = service.0.config.store_reply_poll_gate.as_ref() {
                gate.pause_if_armed().await;
            }
            service.check_store_reply_guard(&call, &guard).await.map_err(|status| call.error(status))?;
            let body = if bounded.is_some() {
                call.handoff_store_reply(guard).map_err(|status| call.error(status))?;
                bytes
            } else {
                Bytes::from_owner(RetainedStoreReply { bytes, _guard: guard })
            };
            yield arrow_flight::Result { body };
        });
        let mut response = tonic::Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }

    async fn check_local_store_reply(
        &self, surface: StorePort<'_>, basis: Basis, ranges: &[KeyRange],
        cancellation: &tokio_util::sync::CancellationToken,
        turn: Option<&rtdb_cell::database_handle::history::StoreReadTurn>,
    ) -> Result<(), Status> {
        #[cfg(feature = "multi")]
        if self.follower().is_some() {
            return Ok(());
        }
        surface.check_local_store_basis(basis, ranges, cancellation, turn).await.map_err(error::anomaly)
    }

    async fn store_read(&self, call: &Call, request: proto::ReadRequest) -> Result<Vec<u8>, Status> {
        if request.ranges.is_empty() {
            return Err(error::incorrect("A read names at least one range"));
        }
        if request.at.is_some() && request.database_id.is_empty() {
            return Err(error::incorrect("A versioned read states its database id"));
        }
        let (database, database_id, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.database_id)).await?;
        let read_ranges = ranges(request.ranges)?;
        reads_within(scope, &read_ranges)?;
        let surface = database.serving().store();
        let at = request.at.map_or(At::Latest, |at| At::Exactly(Basis::new(database_id, at)));
        #[cfg(feature = "multi")]
        let (at, retained, retention) = match request.retention {
            Some(key) => {
                if !request.retention_window && !matches!(at, At::Exactly(_)) {
                    return Err(error::incorrect("A retained Store read states its exact Version"));
                }
                let (turn, key) = self.enter_retained_snapshot(call, surface, database_id, at, request.retention_window, key).await?;
                (At::Exactly(turn.basis()), Some(turn), Some(key))
            },
            None if request.retention_window => return Err(error::incorrect("A Store read window needs its retention receipt")),
            None => (at, None, None),
        };
        #[cfg(not(feature = "multi"))]
        let (retained, retention) = if request.retention.is_some() || request.retention_window {
            return Err(error::unsupported("rtdb.store.v1.Read with exact retention"));
        } else {
            (None, None)
        };
        let limit = (request.limit as usize).clamp(1, MAX_PAGE_ENTRIES);
        let projection = match proto::Projection::try_from(request.projection)
            .map_err(|_| error::incorrect("Invalid store projection"))?
        {
            proto::Projection::Values => Projection::Values,
            proto::Projection::Keys => Projection::Keys,
            proto::Projection::Slice => Projection::Slice { start: request.slice_start, len: request.slice_len },
        };
        let filter = request.filter.as_deref()
            .map(ValueFilter::decode)
            .transpose()
            .map_err(|refused| error::incorrect(&refused.to_string()))?;
        let mut reads = read_ranges.iter().cloned().map(|range| {
            let after = request.after.clone().filter(|after| range.contains(after));
            StoreRead { range, after, limit, projection, filter: filter.clone(), reverse: request.reverse }
        });
        let sample = self.0.node.now();
        let batch = self.read_store_batch(surface, &mut reads, at, database_id, sample, &call.cancellation,
            retained,
        ).await?;
        let header = read_reply::header(batch.basis.database_id(), batch.basis.position(), batch.clock.0);
        let pages = batch.pages.into_iter().map(|page| proto::RangePage {
            entries: page.entries.into_iter().map(|entry| proto::Entry {
                key: entry.key, value: entry.value, written: entry.written.position(),
            }).collect(),
            resume: page.resume,
        }).collect();
        let reply = proto::ReadReply {
            database_id: header.database_id.to_vec(),
            at: header.at,
            pages,
            clock_micros: header.clock_micros,
            retention,
            retention_window: request.retention_window,
        }.encode_to_vec();
        let guard = StoreReplyGuard {
            database, basis: batch.basis, ranges: read_ranges, hold: batch.hold,
            #[cfg(feature = "multi")]
            delivery: batch.delivery,
        };
        self.check_store_reply_guard(call, &guard).await?;
        call.retain_store_reply(guard)?;
        Ok(reply)
    }

    #[cfg(feature = "multi")]
    async fn enter_retained_snapshot(
        &self, call: &Call, surface: StorePort<'_>,
        database_id: [u8; 16], at: At, retention_window: bool, key: proto::HeldVersionKey,
    ) -> Result<(rtdb_cell::database_handle::history::StoreReadTurn, proto::HeldVersionKey), Status> {
        if self.follower_only() || self.follower().is_some() || call.session.fresh_replica {
            return Err(error::unsupported("An exact retained Store snapshot requires its writer"));
        }
        let (reader, receiver) = hold_version::retained_receiver(call, database_id)?;
        let key = hold_version::hold_key(database_id, key)?;
        let turn = surface.enter_held_store_read(at, retention_window, reader, key, receiver, &call.cancellation)
            .await.map_err(error::anomaly)?;
        Ok((turn, hold_version::encode_key(key)))
    }

    pub(crate) async fn admits_owned_store_handshake(&self, call: &Call) -> bool {
        if !call.minted || !self.admits_native_store_write(call) || call.session.store_release.is_none() {
            return false;
        }
        self.store_database(call, DatabaseAccess::Write, None).await.is_ok_and(|(database, _, scope)| {
            scope.is_none() && self.check_attachment(call, &database).is_ok()
        })
    }

    fn admits_native_store_write(&self, call: &Call) -> bool {
        let caller = &call.session.caller;
        caller.verified_credential && caller.principal.label_scope().is_none()
            && caller.principal.workload_grant().is_none() && !call.session.fresh_replica
            && !self.follower_only() && !self.0.config.playground
    }

    async fn store_append(&self, call: &Call, request: proto::AppendRequest) -> Result<Vec<u8>, Status> {
        let input = StoreAppendInput::<rtdb_cell::database_handle::store_append::PlacedStoreAppend>::parse(request)?;
        let (database, database_id, scope) = self.store_database(call, DatabaseAccess::Write, Some(input.database_id())).await?;
        let admits_retained_basis = call.session.caller.verified_credential
            && scope.is_none() && !call.session.fresh_replica && !self.follower_only();
        let admits_native_write = scope.is_none() && !call.minted
            && self.admits_native_store_write(call);
        if !FACT_CLOSE_PROVIDER_READY && input.closes_facts() {
            return Err(error::unsupported(FACT_CLOSE_CAPABILITY));
        }
        if !ADDRESS_CLOSE_PROVIDER_READY && input.closes_addresses() {
            return Err(error::unsupported(ADDRESS_CLOSE_CAPABILITY));
        }
        let (transaction, validation) = input.transaction(database_id, scope, admits_retained_basis,
            admits_native_write, call.request_reservation())?;
        let driver = database.serving();
        let append_trace = trace().filter(|trace| trace.store_append_enabled())
            .map(|trace| (trace, format!("{:x}", Sha256::digest(&transaction.key))));
        if let Some((trace, key_sha256)) = &append_trace {
            trace.store_append(key_sha256, StoreAppendEvent::Requested);
        }
        let writer = driver.write();
        let transaction = transaction.into();
        let decided = match &call.store_admission {
            Some((admission, _)) => writer.transact_at_epoch(
                transaction, admission.writer_epoch(), admission.expires_at(), &call.cancellation,
            ).await,
            None => writer.transact(transaction, &call.cancellation).await,
        };
        let reply = (|| {
            if decided.is_ok() {
                self.check_attachment(call, &database)?;
            }
            append_reply(database_id, rtdb_cell::database_handle::store_append::append_decision(decided), validation)
        })().inspect_err(|status| {
            if let Some((trace, key_sha256)) = &append_trace {
                let detail = status.metadata().get_bin("rtdb-error-bin")
                    .and_then(|value| value.to_bytes().ok())
                    .and_then(|bytes| rtdb_native_api::v1::Error::decode(bytes).ok());
                trace.store_append(key_sha256, StoreAppendEvent::Refused {
                    grpc_code: &format!("{:?}", status.code()),
                    code: detail.as_ref().map(|error| error.code.as_str()),
                });
            }
        })?;
        let bytes = reply.encode_to_vec();
        if let Some((trace, key_sha256)) = append_trace {
            match &reply.outcome {
                Some(proto::append_reply::Outcome::Committed(stamp)) => {
                    trace.store_append(&key_sha256, StoreAppendEvent::Encoded {
                        position: stamp.version, store_reading_micros: stamp.micros,
                    });
                }
                Some(proto::append_reply::Outcome::Outside(side)) => {
                    trace.store_append(&key_sha256, StoreAppendEvent::Outside {
                        side: proto::Side::try_from(*side).ok().map(|side| side.as_str_name()),
                    });
                }
                _ => {}
            }
        }
        Ok(bytes)
    }
}

impl Service {
    async fn store_change_turn(
        &self, call: &Call, surface: StorePort<'_>, basis: Basis,
        #[cfg(feature = "multi")] retention: Option<proto::HeldVersionKey>,
    ) -> Result<(Option<rtdb_cell::database_handle::history::StoreReadTurn>, Option<proto::HeldVersionKey>), Status> {
        #[cfg(feature = "multi")]
        if let Some(retention) = retention {
            if self.follower_only() || call.session.fresh_replica {
                return Err(error::unsupported("Exact retained Store change intervals on this route"));
            }
            let (reader, receiver) = hold_version::retained_receiver(call, basis.database_id())?;
            let key = hold_version::hold_key(basis.database_id(), retention)?;
            let turn = surface.enter_held_store_watch(basis, reader, key, receiver, &call.cancellation)
                .await.map_err(error::anomaly)?;
            return Ok((Some(turn), Some(hold_version::encode_key(key))));
        }
        #[cfg(feature = "multi")]
        if self.follower().is_some() {
            return Ok((None, None));
        }
        let hold = surface.enter_local_store_watch(basis, &call.cancellation).await.map_err(error::anomaly)?;
        Ok((Some(hold), None))
    }

    async fn store_watch(&self, call: &Call, request: proto::WatchRequest) -> Result<Vec<u8>, Status> {
        if request.ranges.is_empty() {
            return Err(error::incorrect("A watch names at least one range"));
        }
        if request.database_id.is_empty() {
            return Err(error::incorrect("A watch states its database id"));
        }
        let (database, database_id, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.database_id)).await?;
        let watched = ranges(request.ranges)?;
        reads_within(scope, &watched)?;
        let surface = database.serving().store();
        let wait = Duration::from_millis(request.wait_millis).min(MAX_WAIT);
        let deadline = self.0.node.runtime_now() + wait;
        let original = Basis::new(database_id, request.after);
        #[cfg(not(feature = "multi"))]
        if request.retention.is_some() {
            return Err(error::unsupported("rtdb.store.v1.Watch with exact retention"));
        }
        let (hold, retention) = self.store_change_turn(call, surface, original,
            #[cfg(feature = "multi")]
            request.retention,
        ).await?;
        let mut watch = StoreWatch { ranges: watched, after: original, deadline };
        #[cfg(feature = "multi")]
        let (result, delivery) = if let Some(follower) = self.follower() {
            let (result, delivery) = follower.reader.watch_store(&watch, &call.cancellation).await.map_err(error::follower)?;
            (result, Some(delivery))
        } else {
            let result = surface.watch_store_in_turn(&mut watch, hold.as_ref(), &call.cancellation)
                .await.map_err(error::anomaly)?;
            (result, None)
        };
        #[cfg(not(feature = "multi"))]
        let result = surface.watch_store_in_turn(&mut watch, hold.as_ref(), &call.cancellation).await.map_err(error::anomaly)?;
        let reply = proto::WatchReply {
            database_id: database_id.to_vec(),
            touched: result.touched.map(|basis| basis.position()),
            through: result.through.position(),
            matched_ranges: result.matched_ranges.into_iter().map(u32::try_from)
                .collect::<Result<_, _>>().map_err(|_| Status::internal("Store watch range ordinal overflow"))?,
            restored: result.restored.map(store_restored),
            retention,
        }.encode_to_vec();
        let guard = StoreReplyGuard {
            database, basis: original, ranges: watch.ranges, hold,
            #[cfg(feature = "multi")]
            delivery,
        };
        self.check_store_reply_guard(call, &guard).await?;
        call.retain_store_reply(guard)?;
        Ok(reply)
    }

    async fn store_changed_keys(&self, call: &Call, request: proto::ChangedKeysRequest) -> Result<Vec<u8>, Status> {
        if request.database_id.is_empty() {
            return Err(error::incorrect("A changed-keys page states its database id"));
        }
        let (database, database_id, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.database_id)).await?;
        let ranges = ranges(request.ranges)?;
        reads_within(scope, &ranges)?;
        let surface = database.serving().store();
        let after = Basis::new(database_id, request.after);
        let through = Basis::new(database_id, request.through);
        let changes = StoreChanges::new(ranges, after, through, request.after_key, request.limit as usize).map_err(error::anomaly)?;
        #[cfg(not(feature = "multi"))]
        if request.retention.is_some() {
            return Err(error::unsupported("rtdb.store.v1.ChangedKeys with exact retention"));
        }
        let (hold, retention) = self.store_change_turn(call, surface, after,
            #[cfg(feature = "multi")]
            request.retention,
        ).await?;
        #[cfg(feature = "multi")]
        let (page, delivery) = if let Some(follower) = self.follower() {
            let (page, delivery) = follower.reader.changed_store_keys(&changes, &call.cancellation).await.map_err(error::follower)?;
            (page, Some(delivery))
        } else {
            (surface.changed_store_keys(&changes, &call.cancellation).await.map_err(error::anomaly)?, None)
        };
        #[cfg(not(feature = "multi"))]
        let page = surface.changed_store_keys(&changes, &call.cancellation).await.map_err(error::anomaly)?;
        let reply = proto::ChangedKeysReply {
            database_id: database_id.to_vec(),
            keys: page.keys,
            version: page.version.map(|basis| basis.position()),
            covered_through: page.covered_through.position(),
            more_in_version: page.more_in_version,
            restored: page.restored.map(store_restored),
            retention,
        }.encode_to_vec();
        let guard = StoreReplyGuard {
            database, basis: after, ranges: changes.ranges().to_vec(), hold,
            #[cfg(feature = "multi")]
            delivery,
        };
        self.check_store_reply_guard(call, &guard).await?;
        call.retain_store_reply(guard)?;
        Ok(reply)
    }

    async fn store_rank(&self, call: &Call, request: proto::RankRequest) -> Result<Vec<u8>, Status> {
        if request.database_id.is_empty() {
            return Err(error::incorrect("A ranked read states its database id"));
        }
        let program = ::store::rank::RankRequest::decode(&request.program).map_err(|refused| error::incorrect(&refused.to_string()))?;
        let (database, database_id, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.database_id)).await?;
        let surface = database.serving().store();
        #[cfg(feature = "multi")]
        let (held, retention, retained_basis) = match request.retention {
            Some(key) => {
                let first = program.frames.first().ok_or_else(|| error::incorrect("A retained rank requires a frame"))?;
                let basis = Basis::new(database_id, first.version.0);
                if program.frames.iter().any(|frame| frame.version != first.version) {
                    return Err(error::incorrect("A retained rank requires one exact Version"));
                }
                let (turn, key) = self.enter_retained_snapshot(call, surface, basis.database_id(), At::Exactly(basis), false, key).await?;
                (Some(turn), Some(key), Some(basis))
            },
            None => (None, None, None),
        };
        #[cfg(not(feature = "multi"))]
        let (held, retention, retained_basis) = if request.retention.is_some() {
            return Err(error::unsupported("rtdb.store.v1.Rank with exact retention"));
        } else {
            (None, None, None)
        };
        let source = StoreRanges {
            service: self, surface, scope, database_id, now: self.0.node.now(), cancellation: &call.cancellation,
            observation: std::sync::Mutex::new(RankObservation { oldest: retained_basis, ranges: Vec::new() }),
            retained_basis,
            #[cfg(feature = "multi")]
            delivery: std::sync::Mutex::new(None),
            hold: std::sync::Mutex::new(held),
        };
        let reply = ::store::rank::rank(&source, program).await.map_err(|refused| {
            match refused.downcast::<Status>() {
                Ok(status) => status,
                Err(refused) => error::incorrect(&refused.to_string()),
            }
        })?;
        let reply = reply.encode().map_err(|failed| Status::internal(failed.to_string()))?;
        let reply = proto::RankReply { database_id: database_id.to_vec(), reply, retention }.encode_to_vec();
        #[cfg(feature = "multi")]
        let delivery = source.delivery.into_inner().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
        let hold = source.hold.into_inner().map_err(|_| Status::internal("Rank retention state is unavailable"))?;
        let observation = source.observation.into_inner().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
        if let Some(oldest) = observation.oldest {
            let guard = StoreReplyGuard {
                database, basis: oldest, ranges: observation.ranges, hold,
                #[cfg(feature = "multi")]
                delivery,
            };
            self.check_store_reply_guard(call, &guard).await?;
            call.retain_store_reply(guard)?;
            return Ok(reply);
        }
        self.check_attachment(call, &database)?;
        Ok(reply)
    }
}

#[cfg(test)]
mod read_batch_tests {
    use super::*;
    use rtdb_types::applied_cut::Cut;
    use tonic::Code;

    const DATABASE_ID: [u8; 16] = [7; 16];

    fn page(basis: Basis) -> StorePage {
        StorePage { cut: Cut { basis, system_time: Timestamp(0) }, entries: Vec::new(), resume: None }
    }

    #[test]
    fn empty_range_pages_can_carry_version_zero() {
        let basis = Basis::new(DATABASE_ID, 0);
        let pages = [page(basis), page(basis)];
        for at in [At::Latest, At::Exactly(basis)] {
            assert_eq!(read_batch_basis(at, DATABASE_ID, 2, &pages).unwrap(), basis);
        }
    }

    #[test]
    fn read_batches_refuse_missing_ranges_and_inconsistent_bases() {
        let basis = Basis::new(DATABASE_ID, 3);
        let later = Basis::new(DATABASE_ID, 4);
        let foreign = Basis::new([8; 16], 3);
        for (at, expected_pages, pages, code) in [
            (At::Latest, 1, vec![], Code::Internal),
            (At::Latest, 2, vec![page(basis)], Code::Internal),
            (At::Latest, 1, vec![page(basis), page(basis)], Code::Internal),
            (At::Latest, 2, vec![page(basis), page(later)], Code::Internal),
            (At::Exactly(basis), 1, vec![page(later)], Code::Internal),
            (At::Latest, 2, vec![page(basis), page(foreign)], Code::FailedPrecondition),
        ] {
            assert_eq!(read_batch_basis(at, DATABASE_ID, expected_pages, &pages).unwrap_err().code(), code);
        }
    }
}

fn store_restored(mark: rtdb_types::applied_cut::RestoreMark) -> proto::StoreRestored {
    proto::StoreRestored { cap: mark.position, at: mark.at, cap_micros: mark.cap.0 }
}
