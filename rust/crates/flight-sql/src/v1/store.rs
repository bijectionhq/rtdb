//! `rtdb.store.v1`: versioned ordered bytes with read, conditional append, watch, rank and size accounting.
//!
//! The actions carry no caller semantics. A read returns ordered entries
//! at one version, ascending or descending by key; an append commits its writes
//! only when no write committed after `since` intersects its read ranges and
//! the writer's clock at the ordering point lies in its window, and the
//! resolver stamps it there (`rtdb_tx::transact::Op::Store`); a watch reports
//! the next version that wrote into its ranges. Every append outcome but
//! `outside` is a receipt under its key, a write-free validation included, so a
//! retry returns the first one.
//!
//! A store grant's caller (a placement fence or a provisioning grant,
//! `rtdb_auth::StoreScope`) is confined to its scope: every read range,
//! append guard, watch range and ranked scan lies inside one read prefix,
//! every written key and bounded counter under one write prefix, and its appends carry no
//! derives, whose keys the scope cannot bound. Anything else refuses with
//! `rtdb.store/outside-grant` before it is read or ordered.
//!
//! `Rank` runs the linked Store engine over RTDB's ordered entries.

use std::time::Duration;

use bytes::Bytes;
use prost::Message;
use rtdb_index::store::{
    KeyRange, MAX_PAGE_ENTRIES, Projection, StoreBound, StorePage, StoreRead, StoreWrite, ValueFilter, check_bounds,
    check_derives, check_placeholders, closure_fence::needs_closure_check,
};
use rtdb_node::{DatabaseAccess, SessionIdentity, serving::{ServingDriver, StoreChanges, StoreWatch}};
use rtdb_tx::transact::{
    ClosureRoute, FactClosePolicy, Guard, LogicalFactId, Op, Outcome, STORE_BOUND, STORE_CLAIM, STORE_CLOSED_BY_OWN_ERASURE,
    ReadmissionEpochPart, ReadmissionEpochSeed, ReadmissionEpochSeeds, STORE_OUTSIDE_EARLY, STORE_OUTSIDE_LATE,
    StoreAddressClose, StoreAppend, StoreClose, StoreDenial, StoreDenialCheck, StoreFactClose, Transact, Window,
};
use rtdb_auth::StoreScope;
use rtdb_types::{Anomaly, AnomalyCategory, Timestamp, dst_trace, rtdb_v1::{At, Basis}};
use tonic::Status;

use super::{MAX_WAIT, check_key, error};
use crate::{rtdb::store::v1 as proto, service::{Call, Service}};

pub(crate) mod access;
mod append_decode;
#[cfg(feature = "multi")]
mod hold_version;
mod purge;
mod read_reply;
mod sizes;
#[cfg(feature = "multi")]
pub(crate) mod timed_append;
mod writer;

pub(crate) const READ: &str = "rtdb.store.v1.Read";
pub(crate) const APPEND: &str = "rtdb.store.v1.Append";
#[cfg(feature = "multi")]
pub(crate) const TIMED_APPEND_CAPABILITY: &str = "x-rtdb-store-timed-append";
pub(crate) const ADDRESS_CLOSE_CAPABILITY: &str = "x-rtdb-store-address-close";
pub(crate) const GROUPED_CLOSE_CAPABILITY: &str = "x-rtdb-store-grouped-address-close";
pub(crate) const ADDRESS_CLOSE_PROVIDER_READY: bool = false;
pub(crate) const FACT_CLOSE_CAPABILITY: &str = "x-rtdb-store-fact-close";
pub(crate) const FACT_CLOSE_PROVIDER_READY: bool = false;
pub(crate) const READMISSION_EPOCH_SEEDS_CAPABILITY: &str = "x-rtdb-store-readmission-epoch-seeds";
pub(crate) const STORE_EXCHANGE_HEADER: &str = "x-rtdb-store-exchange";
pub(crate) const TIMED_APPEND_VERSION: &str = "timed-append-v1";
pub(crate) const WATCH: &str = "rtdb.store.v1.Watch";
pub(crate) const CHANGED_KEYS: &str = "rtdb.store.v1.ChangedKeys";
pub(crate) const RANK: &str = "rtdb.store.v1.Rank";
pub(crate) use purge::{PURGE_FLOOR, PURGE_WRITER_HEADER};
pub(crate) use writer::{CLAIM_WRITER, CLOSE_RECEIPT_HEADER, FENCE_WRITER, HANDOFF_WRITER, READ_WRITER_HANDOFF, WRITER_FENCE_HEADER};
pub(super) use sizes::STORAGE_SIZES;
pub(crate) const HOLD_VERSION: &str = "rtdb.store.v1.HoldVersion";
#[cfg(feature = "multi")]
pub(crate) const HOLD_VERSION_HEADER: &str = "x-rtdb-store-hold-version";
#[cfg(feature = "multi")]
pub(crate) const READ_HOLD_HEADER: &str = "x-rtdb-store-read-hold";
#[cfg(feature = "multi")]
pub(crate) const READ_WINDOW_HEADER: &str = "x-rtdb-store-read-window";
#[cfg(feature = "multi")]
pub(crate) const RANK_HOLD_HEADER: &str = "x-rtdb-store-rank-hold";
pub(crate) const ACTIONS: &[&str] = &[
    READ, APPEND, WATCH, CHANGED_KEYS, RANK, STORAGE_SIZES, PURGE_FLOOR, FENCE_WRITER, CLAIM_WRITER, HANDOFF_WRITER, READ_WRITER_HANDOFF,
    #[cfg(feature = "multi")]
    HOLD_VERSION,
];

struct StoreBatch {
    basis: Basis,
    clock: Timestamp,
    pages: Vec<StorePage>,
    #[cfg(feature = "multi")]
    delivery: Option<rtdb_node::FollowerStoreDelivery>,
    #[cfg(feature = "multi")]
    hold: Option<rtdb_node::serving::StoreReadTurn>,
}

/// Retain the selected cut until the action response is handed to Flight.
#[cfg(feature = "multi")]
pub(crate) struct StoreReplyGuard {
    pub(crate) database: std::sync::Arc<rtdb_node::Database>,
    pub(crate) basis: Basis,
    ranges: Vec<KeyRange>,
    pub(crate) delivery: Option<rtdb_node::FollowerStoreDelivery>,
    pub(crate) hold: Option<rtdb_node::serving::StoreReadTurn>,
}

#[cfg(feature = "multi")]
struct RetainedStoreReply {
    bytes: Bytes,
    _guard: StoreReplyGuard,
}

#[cfg(feature = "multi")]
impl AsRef<[u8]> for RetainedStoreReply {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

#[cfg(feature = "multi")]
fn include_delivery(
    admitted: &mut Option<rtdb_node::FollowerStoreDelivery>,
    read: rtdb_node::FollowerStoreDelivery,
) -> Result<(), Status> {
    match admitted {
        Some(admitted) => admitted.include(read).map_err(error::follower),
        None => {
            *admitted = Some(read);
            Ok(())
        },
    }
}

struct StoreRanges<'a> {
    service: &'a Service,
    driver: &'a dyn rtdb_node::serving::ServingDriver,
    scope: Option<&'a StoreScope>,
    incarnation: [u8; 16],
    now: rtdb_types::Timestamp,
    cancellation: &'a tokio_util::sync::CancellationToken,
    observation: std::sync::Mutex<RankObservation>,
    retained_basis: Option<Basis>,
    #[cfg(feature = "multi")]
    delivery: std::sync::Mutex<Option<rtdb_node::FollowerStoreDelivery>>,
    #[cfg(feature = "multi")]
    hold: std::sync::Mutex<Option<rtdb_node::serving::StoreReadTurn>>,
}

struct RankObservation {
    oldest: Option<Basis>,
    ranges: Vec<KeyRange>,
}

impl ::store::source::RangeSource for StoreRanges<'_> {
    fn read(&self, read: ::store::source::RangeRead) -> impl std::future::Future<Output = anyhow::Result<::store::source::RangePages>> + Send {
        async move {
            let at = read.at.map_or(At::Latest, |at| At::Exactly(Basis::new(self.incarnation, at.0)));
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
            let batch = self.service.read_store_batch(self.driver, &mut reads, at, self.incarnation, self.now, self.cancellation,
                #[cfg(feature = "multi")]
                None,
            ).await?;
            {
                let mut observation = self.observation.lock().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
                #[cfg(feature = "multi")]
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
                for range in read_ranges.into_iter().filter(needs_closure_check) {
                    if !observation.ranges.contains(&range) { observation.ranges.push(range); }
                }
            }
            #[cfg(feature = "multi")]
            if let Some(delivery) = batch.delivery {
                let mut admitted = self.delivery.lock().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
                include_delivery(&mut admitted, delivery)?;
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

fn decode<M: Message + Default>(bytes: Bytes) -> Result<M, Status> {
    M::decode(bytes).map_err(|_| error::incorrect("Invalid protobuf request"))
}

fn range(range: proto::KeyRange) -> Result<KeyRange, Status> {
    let range = KeyRange { start: range.start, end: range.end };
    range.check().map_err(error::anomaly)?;
    Ok(range)
}

fn ranges(ranges: Vec<proto::KeyRange>) -> Result<Vec<KeyRange>, Status> {
    ranges.into_iter().map(range).collect()
}

/// Refuse unless `scope` (none for an unscoped principal) admits `admitted`.
fn within(scope: Option<&StoreScope>, admitted: impl FnOnce(&StoreScope) -> bool) -> Result<(), Status> {
    if scope.is_none_or(admitted) {
        return Ok(());
    }
    Err(error::anomaly(Anomaly::new(
        AnomalyCategory::Forbidden,
        "rtdb.store/outside-grant",
        "The store grant's scope does not cover the request's keys",
    )))
}

fn reads_within(scope: Option<&StoreScope>, ranges: &[KeyRange]) -> Result<(), Status> {
    within(scope, |scope| ranges.iter().all(|range| scope.admits_read(&range.start, range.end.as_deref())))
}

fn incarnation(bytes: &[u8]) -> Result<[u8; 16], Status> {
    bytes.try_into().map_err(|_| error::incorrect("A store incarnation has 16 bytes"))
}

fn read_batch_basis(at: At, incarnation: [u8; 16], expected_pages: usize, pages: &[StorePage]) -> Result<Basis, Status> {
    use read_reply::PageBasisMatch;

    let first = pages.first().filter(|_| pages.len() == expected_pages)
        .ok_or_else(|| Status::internal("A Store read must return one page per range in a nonempty batch"))?;
    let basis = first.cut.basis;
    let mut same_version = match at {
        At::Exactly(expected) => matches!(read_reply::match_page_basis(
            expected.incarnation(), expected.position(), basis.incarnation(), basis.position(),
        ), PageBasisMatch::Exact),
        _ => true,
    };
    for page in pages {
        let observed = page.cut.basis;
        match read_reply::match_page_basis(incarnation, basis.position(), observed.incarnation(), observed.position()) {
            PageBasisMatch::ForeignIncarnation => return Err(Status::failed_precondition("The store incarnation changed")),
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
    pub(super) async fn store_action(&self, call: &Call, name: &str, body: Bytes) -> Result<Vec<u8>, Status> {
        match name {
            READ => self.store_read(call, decode(body)?).await,
            APPEND => self.store_append(call, decode(body)?).await,
            WATCH => self.store_watch(call, decode(body)?).await,
            CHANGED_KEYS => self.store_changed_keys(call, decode(body)?).await,
            RANK => self.store_rank(call, decode(body)?).await,
            STORAGE_SIZES => self.store_storage_sizes(call, decode(body)?).await,
            PURGE_FLOOR => self.store_purge_floor(call, decode(body)?).await,
            FENCE_WRITER => self.store_fence_writer(call, decode(body)?).await,
            HANDOFF_WRITER => self.store_handoff_writer(call, decode(body)?).await,
            READ_WRITER_HANDOFF => self.store_read_writer_handoff(call, decode(body)?).await,
            CLAIM_WRITER => self.store_claim_writer(call, decode(body)?).await,
            #[cfg(feature = "multi")]
            HOLD_VERSION => self.store_hold_version(call, decode(body)?).await,
            _ => Err(error::unsupported("rtdb.store.v1")),
        }
    }

    /// Selects the unscoped serving driver and checks a stated incarnation.
    /// A store grant is admitted on its exact database and current
    /// incarnation while it lives, and its scope returned: the action keeps
    /// every key it touches inside it before any effect.
    async fn store_database<'c>(
        &self, call: &'c Call, access: DatabaseAccess, stated: Option<&[u8]>,
    ) -> Result<(std::sync::Arc<rtdb_node::Database>, [u8; 16], Option<&'c StoreScope>), Status> {
        if call.session.caller.principal.label_scope().is_some() {
            return Err(error::unsupported("rtdb.store.v1 on a scoped route"));
        }
        let database = if self.follower_only() || call.session.fresh_replica {
            if call.session.store_release.is_none() || !matches!(access, DatabaseAccess::Read) {
                return Err(error::unsupported("rtdb.v1.route"));
            }
            call.session.caller.principal.authorize_database(&call.database, access).map_err(error::anomaly)?;
            let (_, attachment) = call.session.resolve_database(Some(&call.database), &self.0.node)?;
            attachment.ok_or_else(|| error::unsupported("rtdb.v1.route"))?
        } else {
            self.wire_attachment(call, access).await?
        };
        let driver = database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        let current = driver.incarnation();
        if let Some(expected) = call.session.timed_store_incarnation()
            && (expected != current || !call.session.holds_attachment(&database))
        {
            return Err(Status::failed_precondition("The timed Store session's writer attachment changed"));
        }
        let scope = match call.session.caller.principal.workload_grant().filter(|grant| grant.is_store_grant()) {
            Some(grant) => Some(grant.admit_store(&call.database, current, self.0.node.now()).map_err(error::anomaly)?),
            None => None,
        };
        if let Some(stated) = stated.filter(|stated| !stated.is_empty())
            && incarnation(stated)? != current
        {
            return Err(Status::failed_precondition("The store incarnation changed"));
        }
        Ok((database, current, scope))
    }

    async fn read_store_batch(
        &self, driver: &dyn rtdb_node::serving::ServingDriver,
        reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send), at: At, incarnation: [u8; 16], now: Timestamp,
        cancellation: &tokio_util::sync::CancellationToken,
        #[cfg(feature = "multi")] retained: Option<rtdb_node::serving::StoreReadTurn>,
    ) -> Result<StoreBatch, Status> {
        let expected_pages = reads.len();
        #[cfg(feature = "multi")]
        let (pages, delivery, hold) = if let Some(follower) = self.follower() {
            let mut page_at = at;
            let mut pages = Vec::with_capacity(expected_pages);
            let mut delivery = None;
            for read in reads {
                let (page, received) = follower.reader.read_store(read, page_at, now, cancellation).await.map_err(error::follower)?;
                include_delivery(&mut delivery, received)?;
                page_at = At::Exactly(page.cut.basis);
                pages.push(page);
            }
            (pages, delivery, None)
        } else {
            let hold = match retained {
                Some(turn) => Some(turn),
                None => driver.enter_local_store_read(at, cancellation).await.map_err(error::anomaly)?,
            };
            let at = hold.as_ref().map_or(at, |hold| At::Exactly(hold.basis()));
            let pages = driver.read_store_batch(reads, at, now, cancellation).await.map_err(error::anomaly)?;
            (pages, None, hold)
        };
        #[cfg(not(feature = "multi"))]
        let pages = driver.read_store_batch(reads, at, now, cancellation).await.map_err(error::anomaly)?;
        let basis = read_batch_basis(at, incarnation, expected_pages, &pages)?;
        Ok(StoreBatch {
            basis, clock: now, pages,
            #[cfg(feature = "multi")]
            delivery,
            #[cfg(feature = "multi")]
            hold,
        })
    }

    #[cfg(feature = "multi")]
    async fn check_follower_store_reply(
        &self, delivery: Option<&rtdb_node::FollowerStoreDelivery>, ranges: &[KeyRange],
        cancellation: &tokio_util::sync::CancellationToken,
    ) -> Result<(), Status> {
        if let Some(delivery) = delivery {
            let follower = self.follower().ok_or_else(|| Status::unavailable("The assigned Store follower is unavailable"))?;
            follower.reader.check_store_delivery(delivery, ranges, cancellation).await.map_err(error::follower)?;
        }
        Ok(())
    }

    #[cfg(feature = "multi")]
    pub(crate) async fn check_store_reply_guard(&self, call: &Call, guard: &StoreReplyGuard) -> Result<(), Status> {
        let driver = guard.database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        self.check_follower_store_reply(guard.delivery.as_ref(), &guard.ranges, &call.cancellation).await?;
        self.check_local_store_reply(driver, guard.basis, &guard.ranges, &call.cancellation, guard.hold.as_ref()).await?;
        self.check_attachment(call, &guard.database)
    }

    #[cfg(feature = "multi")]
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
            #[cfg(any(test, feature = "testing"))]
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
        &self, driver: &dyn rtdb_node::serving::ServingDriver, basis: Basis, ranges: &[KeyRange],
        cancellation: &tokio_util::sync::CancellationToken,
        #[cfg(feature = "multi")] turn: Option<&rtdb_node::serving::StoreReadTurn>,
    ) -> Result<(), Status> {
        #[cfg(feature = "multi")]
        if self.follower().is_some() {
            return Ok(());
        }
        driver.check_local_store_basis(
            basis, ranges, cancellation,
            #[cfg(feature = "multi")]
            turn,
        ).await.map_err(error::anomaly)
    }

    async fn store_read(&self, call: &Call, request: proto::ReadRequest) -> Result<Vec<u8>, Status> {
        if request.ranges.is_empty() {
            return Err(error::incorrect("A read names at least one range"));
        }
        if request.at.is_some() && request.incarnation.is_empty() {
            return Err(error::incorrect("A versioned read states its incarnation"));
        }
        let (database, incarnation, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.incarnation)).await?;
        let read_ranges = ranges(request.ranges)?;
        reads_within(scope, &read_ranges)?;
        let driver = database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        let at = request.at.map_or(At::Latest, |at| At::Exactly(Basis::new(incarnation, at)));
        #[cfg(feature = "multi")]
        let (at, retained, retention) = match request.retention {
            Some(key) => {
                if !request.retention_window && !matches!(at, At::Exactly(_)) {
                    return Err(error::incorrect("A retained Store read states its exact Version"));
                }
                let (turn, key) = self.enter_retained_snapshot(call, driver, incarnation, at, request.retention_window, key).await?;
                (At::Exactly(turn.basis()), Some(turn), Some(key))
            },
            None if request.retention_window => return Err(error::incorrect("A Store read window needs its retention receipt")),
            None => (at, None, None),
        };
        #[cfg(not(feature = "multi"))]
        let retention = if request.retention.is_some() || request.retention_window {
            return Err(error::unsupported("rtdb.store.v1.Read with exact retention"));
        } else {
            None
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
        let batch = self.read_store_batch(driver, &mut reads, at, incarnation, sample, &call.cancellation,
            #[cfg(feature = "multi")]
            retained,
        ).await?;
        let header = read_reply::header(batch.basis.incarnation(), batch.basis.position(), batch.clock.0);
        let pages = batch.pages.into_iter().map(|page| proto::RangePage {
            entries: page.entries.into_iter().map(|entry| proto::Entry {
                key: entry.key, value: entry.value, written: entry.written.position(),
            }).collect(),
            resume: page.resume,
        }).collect();
        let reply = proto::ReadReply {
            incarnation: header.incarnation.to_vec(),
            at: header.at,
            pages,
            clock_micros: header.clock_micros,
            retention,
            retention_window: request.retention_window,
        }.encode_to_vec();
        #[cfg(feature = "multi")]
        {
            let guard = StoreReplyGuard { database, basis: batch.basis, ranges: read_ranges, delivery: batch.delivery, hold: batch.hold };
            self.check_store_reply_guard(call, &guard).await?;
            call.retain_store_reply(guard)?;
        }
        #[cfg(not(feature = "multi"))]
        self.check_local_store_reply(
            driver, batch.basis, &read_ranges, &call.cancellation,
        ).await?;
        #[cfg(not(feature = "multi"))]
        self.check_attachment(call, &database)?;
        Ok(reply)
    }

    #[cfg(feature = "multi")]
    async fn enter_retained_snapshot(
        &self, call: &Call, driver: &dyn rtdb_node::serving::ServingDriver,
        incarnation: [u8; 16], at: At, retention_window: bool, key: proto::HeldVersionKey,
    ) -> Result<(rtdb_node::serving::StoreReadTurn, proto::HeldVersionKey), Status> {
        if self.follower_only() || self.follower().is_some() || call.session.fresh_replica {
            return Err(error::unsupported("An exact retained Store snapshot requires its writer"));
        }
        let (reader, receiver) = hold_version::retained_receiver(call, incarnation)?;
        let key = hold_version::hold_key(incarnation, key)?;
        let turn = driver.enter_held_store_read(at, retention_window, reader, key, receiver, &call.cancellation)
            .await.map_err(error::anomaly)?;
        Ok((turn, hold_version::encode_key(key)))
    }

    pub(crate) async fn admits_owned_store_handshake(&self, call: &Call) -> bool {
        if !call.minted || !self.admits_native_store_write(call) || call.session.store_release.is_none() {
            return false;
        }
        self.store_database(call, DatabaseAccess::Write, None).await.is_ok_and(|(database, _, scope)| {
            scope.is_none() && !database.read_only() && self.check_attachment(call, &database).is_ok()
        })
    }

    fn admits_native_store_write(&self, call: &Call) -> bool {
        let caller = &call.session.caller;
        caller.verified_credential && caller.principal.label_scope().is_none()
            && caller.principal.workload_grant().is_none() && !call.session.fresh_replica
            && !self.follower_only() && !self.0.config.playground
    }

    async fn store_append(&self, call: &Call, request: proto::AppendRequest) -> Result<Vec<u8>, Status> {
        let input = StoreAppendInput::parse(request)?;
        let (database, incarnation, scope) = self.store_database(call, DatabaseAccess::Write, Some(&input.request.incarnation)).await?;
        let admits_retained_basis = call.session.caller.verified_credential
            && scope.is_none() && !call.session.fresh_replica && !self.follower_only();
        let admits_native_write = scope.is_none() && !call.minted && !database.read_only()
            && self.admits_native_store_write(call);
        if !FACT_CLOSE_PROVIDER_READY && input.address_closes.iter().any(|close| matches!(close, StoreClose::Fact(_))) {
            return Err(error::unsupported(FACT_CLOSE_CAPABILITY));
        }
        if !ADDRESS_CLOSE_PROVIDER_READY && input.address_closes.iter().any(|close| matches!(close, StoreClose::Address(_))) {
            return Err(error::unsupported(ADDRESS_CLOSE_CAPABILITY));
        }
        let (transaction, validation) = input.transaction(incarnation, scope, admits_retained_basis,
            admits_native_write, call.request_reservation())?;
        let driver = database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        let trace_key = dst_trace::enabled().then(|| dst_trace::digest(&transaction.key));
        if let Some(key_sha256) = &trace_key {
            dst_trace::record("store_request", || serde_json::json!({"key_sha256": key_sha256}));
        }
        let decided = driver.transact(transaction, &call.cancellation).await;
        let reply = (|| {
            if decided.is_ok() {
                self.check_attachment(call, &database)?;
            }
            append_reply(incarnation, decided, validation)
        })().inspect_err(|status| {
            if let Some(key_sha256) = &trace_key {
                let detail = status.metadata().get_bin("rtdb-error-bin")
                    .and_then(|value| value.to_bytes().ok())
                    .and_then(|bytes| crate::rtdb::v1::Error::decode(bytes).ok());
                dst_trace::record("store_reply_refused", || serde_json::json!({
                    "key_sha256": key_sha256, "grpc_code": format!("{:?}", status.code()),
                    "code": detail.map(|error| error.code),
                }));
            }
        })?;
        let bytes = reply.encode_to_vec();
        if let Some(key_sha256) = trace_key {
            match &reply.outcome {
                Some(proto::append_reply::Outcome::Committed(stamp)) => {
                    dst_trace::record("store_reply_encoded", || serde_json::json!({
                        "key_sha256": key_sha256, "position": stamp.version, "store_reading_micros": stamp.micros,
                    }));
                }
                Some(proto::append_reply::Outcome::Outside(side)) => {
                    dst_trace::record("store_reply_outside", || serde_json::json!({
                        "key_sha256": key_sha256, "side": proto::Side::try_from(*side).ok().map(|side| side.as_str_name()),
                    }));
                }
                _ => {}
            }
        }
        Ok(bytes)
    }
}

struct StoreAppendInput {
    request: proto::AppendRequest,
    writes: Vec<StoreWrite>,
    bounds: Vec<StoreBound>,
    alternative: Option<StoreDenial>,
    window: Window,
    address_closes: Vec<StoreClose>,
    epoch_seeds: Option<ReadmissionEpochSeeds>,
}

impl StoreAppendInput {
    fn parse(mut request: proto::AppendRequest) -> Result<Self, Status> {
        check_key(&request.key)?;
        if request.incarnation.is_empty() {
            return Err(error::incorrect("An append states its incarnation"));
        }
        let alt_has_bound = request.claim_alternative.as_ref().is_some_and(|alt| alt.bound.is_some() || alt.bound_group);
        let alt_claims_empty = request.claim_alternative.as_ref().is_none_or(|alt| alt.claims.is_empty());
        let has_alternative = request.claim_alternative.is_some();
        let window_preview = request.window.as_ref().map_or(Window::default(), |window| Window {
            not_before: window.not_before.map(Timestamp),
            before: window.before.map(Timestamp),
        });
        if !append_decode::admits_append_parse(
            true,
            !request.incarnation.is_empty(),
            window_preview.not_before.map(|t| t.0),
            window_preview.before.map(|t| t.0),
            has_alternative,
            alt_has_bound,
            alt_claims_empty,
        ) {
            return Err(error::incorrect("Invalid store append request"));
        }
        let writes = std::mem::take(&mut request.writes).into_iter()
            .map(|write| StoreWrite { key: write.key, value: write.value, key_stamp: write.key_stamp, value_stamp: write.value_stamp })
            .collect::<Vec<_>>();
        let bounds = std::mem::take(&mut request.bounds).into_iter()
            .map(|bound| StoreBound { key: bound.key, delta: bound.delta, min: bound.min, max: bound.max })
            .collect::<Vec<_>>();
        let alternative = request.claim_alternative.take().map(|alternative| {
            let check = match (alternative.bound_group, alternative.bound, alternative.claims.is_empty()) {
                (true, None, true) => StoreDenialCheck::BoundGroup,
                (false, Some(ordinal), true) => StoreDenialCheck::Bound(ordinal as usize),
                (false, None, false) => StoreDenialCheck::Claims(alternative.claims.into_iter().collect()),
                _ => return Err(error::incorrect("A denial names fixed claim keys, one bound, or a bound group")),
            };
            let writes = alternative.writes.into_iter()
                .map(|write| StoreWrite { key: write.key, value: write.value, key_stamp: write.key_stamp, value_stamp: write.value_stamp })
                .collect();
            Ok(StoreDenial { check, writes, derives: alternative.derives })
        }).transpose()?;
        // Placeholder, bound, derive and window errors are the request's, decided before anything is ordered.
        check_placeholders(&writes).map_err(error::anomaly)?;
        check_bounds(&bounds).map_err(error::anomaly)?;
        check_derives(&request.derives, &writes).map_err(error::anomaly)?;
        let window = request.window.take().map_or(Window::default(), |window| Window {
            not_before: window.not_before.map(Timestamp),
            before: window.before.map(Timestamp),
        });
        if window.not_before.zip(window.before).is_some_and(|(start, end)| start >= end) {
            return Err(error::incorrect("The append's window is empty"));
        }
        let address_closes = std::mem::take(&mut request.address_closes).into_iter()
            .map(decode_address_close).collect::<Result<Vec<_>, _>>()?;
        if !address_closes.is_empty() {
            StoreClose::check_batch(&address_closes).map_err(error::anomaly)?;
        }
        let epoch_seeds = request.readmission_epoch_seeds.take()
            .map(|wire| decode_epoch_seeds(&request.incarnation, wire)).transpose()?;
        if epoch_seeds.is_some() && (!address_closes.is_empty() || request.writer_fence.is_some()) {
            return Err(error::incorrect("Epoch seeds require a readmission append before the Store writer is claimed"));
        }
        Ok(Self { request, writes, bounds, alternative, window, address_closes, epoch_seeds })
    }

    fn transaction(
        self,
        incarnation: [u8; 16],
        scope: Option<&StoreScope>,
        admits_retained_basis: bool,
        admits_native_write: bool,
        request_memory: std::sync::Arc<rtdb_columnar::MemoryReservation>,
    ) -> Result<(Transact, bool), Status> {
        let Self { request, writes, bounds, alternative, window, address_closes, epoch_seeds } = self;
        if epoch_seeds.as_ref().is_some_and(|seeds| {
            scope.is_some() || !admits_native_write || seeds.incarnation != incarnation
        }) {
            return Err(Status::permission_denied("Epoch seeds require the verified pre-writer restore route"));
        }
        if !address_closes.is_empty() && (scope.is_some() || !admits_native_write
            || request.writer_fence.as_ref().is_none_or(|fence| fence.generation == 0))
        {
            return Err(Status::permission_denied("An address close requires the current unscoped Store writer generation"));
        }
        use rtdb_index::store::closure_fence::{EPOCH_INDEX_BACKFILL, PRESENCE_FOLD_REQUEST};
        if writes.iter().any(|write| write.key.starts_with(PRESENCE_FOLD_REQUEST) || write.key.starts_with(EPOCH_INDEX_BACKFILL))
            && (!admits_native_write || request.writer_fence.as_ref().is_none_or(|fence| fence.generation == 0))
        {
            return Err(Status::permission_denied("Native index maintenance requires the current unscoped Store writer generation"));
        }
        let validation = append_decode::is_validation_append(
            writes.is_empty() && address_closes.is_empty() && epoch_seeds.is_none(),
            bounds.is_empty(), request.derives.is_empty(),
        );
        let read_guards = ranges(request.reads)?;
        let reads_in_scope = scope.is_none_or(|scope| read_guards.iter().all(|range| scope.admits_read(&range.start, range.end.as_deref())));
        let writes_in_scope = scope.is_none_or(|scope| {
            writes.iter().all(|write| scope.admits_write(&write.key, write.key_stamp))
                && bounds.iter().all(|bound| scope.admits_write(&bound.key, None))
        });
        reads_within(scope, &read_guards)?;
        within(scope, |scope| {
            alternative.is_none() && request.derives.is_empty()
                && writes.iter().all(|write| scope.admits_write(&write.key, write.key_stamp))
                && bounds.iter().all(|bound| scope.admits_write(&bound.key, None))
        })?;
        let (has_writer_fence, writer_generation, writer_claim_empty) = match &request.writer_fence {
            Some(binding) => (true, binding.generation, binding.claim.is_empty()),
            None => (false, 0, true),
        };
        if !append_decode::admits_append_guards(
            scope.is_some(),
            reads_in_scope,
            writes_in_scope,
            alternative.is_some(),
            request.derives.is_empty(),
            request.required_basis,
            request.since,
            admits_retained_basis,
            has_writer_fence,
            writer_generation,
            writer_claim_empty,
        ) {
            if request.required_basis.is_some() && !admits_retained_basis {
                return Err(Status::permission_denied("An ordered retained basis requires an unscoped writer"));
            }
            return Err(error::incorrect("Invalid store append guard"));
        }
        let since = Basis::new(incarnation, request.since);
        let mut guards = read_guards.into_iter()
            .map(|range| Guard::Unwritten { range, since })
            .collect::<Vec<_>>();
        if let Some(required) = request.required_basis {
            if !admits_retained_basis {
                return Err(Status::permission_denied("An ordered retained basis requires an unscoped writer"));
            }
            if required > request.since {
                return Err(error::incorrect("The required basis cannot exceed the append predecessor"));
            }
            guards.push(Guard::RetainedStoreBasis { basis: Basis::new(incarnation, required) });
        }
        if let Some(binding) = request.writer_fence {
            let fence = writer::fence(binding.epoch, Some(binding.writer))?;
            guards.push(if binding.generation == 0 {
                if !binding.claim.is_empty() { return Err(error::incorrect("A writer claim requires its ordered generation")); }
                Guard::StoreWriter { incarnation, fence }
            } else {
                let rtdb_index::store::StoreWriterClaim { fence, generation, claim } =
                    writer::ordered_claim(fence, binding.generation, &binding.claim)?;
                Guard::StoreWriterGeneration { incarnation, fence, generation, claim }
            });
        }
        let append = StoreAppend { writes, bounds, derives: request.derives, window, alternative };
        let op = if let Some(seeds) = epoch_seeds {
            Op::StoreReadmissionEpochs { append, seeds }
        } else if address_closes.is_empty() {
            Op::Store(append)
        } else if address_closes.iter().any(|close| matches!(close, StoreClose::Fact(_))) {
            Op::StoreCloses { append, closes: address_closes }
        } else {
            let closes = address_closes.into_iter().map(|close| match close {
                StoreClose::Address(close) => close,
                StoreClose::Fact(_) => unreachable!("The fact-close batch was selected above"),
            }).collect();
            Op::StoreAddressCloses { append, closes }
        };
        let transaction = Transact {
            key: request.key,
            require: Vec::new(),
            window: Window::default(),
            guards,
            ops: vec![op],
            otherwise: Vec::new(),
            requires: Vec::new(),
            custody_request_digest: None,
            request_memory: Some(request_memory),
        };
        Ok((transaction, validation))
    }
}

fn decode_epoch_seeds(stated: &[u8], wire: proto::ReadmissionEpochSeeds) -> Result<ReadmissionEpochSeeds, Status> {
    fn fixed<const N: usize>(value: Vec<u8>) -> Result<[u8; N], Status> {
        value.try_into().map_err(|_| error::incorrect("An epoch seed field has an invalid byte length"))
    }

    let seeds = ReadmissionEpochSeeds {
        incarnation: incarnation(stated)?,
        request_sha256: fixed(wire.restore_request_sha256)?,
        archive_manifest_sha256: fixed(wire.archive_manifest_sha256)?,
        parts: wire.parts.into_iter().map(|part| {
            Ok(ReadmissionEpochPart {
                partition: fixed(part.partition)?,
                manifest_sha256: fixed(part.manifest_sha256)?,
                source_cut: fixed(part.source_cut)?,
                epochs: part.epochs.into_iter().map(|seed| {
                    Ok(ReadmissionEpochSeed {
                        relation: fixed(seed.relation)?,
                        family_token: fixed(seed.family_token)?,
                        original_store: fixed(seed.original_store)?,
                        next_epoch: seed.next_epoch,
                    })
                }).collect::<Result<_, Status>>()?,
            })
        }).collect::<Result<_, Status>>()?,
    };
    seeds.check().map_err(error::anomaly)?;
    Ok(seeds)
}

fn decode_address_close(close: proto::AddressClose) -> Result<StoreClose, Status> {
    fn route(route: proto::ClosureRoute) -> Result<ClosureRoute, Status> {
        Ok(ClosureRoute {
            partition: route.partition.try_into().map_err(|_| error::incorrect("A closure partition has 16 bytes"))?,
            world: route.world.try_into().map_err(|_| error::incorrect("A closure world has 16 bytes"))?,
            relation: route.relation.try_into().map_err(|_| error::incorrect("A closure relation has 16 bytes"))?,
        })
    }

    let source = route(close.source.ok_or_else(|| error::incorrect("An address close needs its source"))?)?;
    let routes = close.routes.into_iter().map(route).collect::<Result<_, _>>()?;
    if !close.logical_fact_id.is_empty() {
        if !close.family_token.is_empty() {
            return Err(error::incorrect("A close names either an address family or a logical fact ID"));
        }
        if !close.excluded_epochs.is_empty() || close.epoch_hold_window_micros.is_some() {
            return Err(error::incorrect("Only an address family close carries epoch exclusions and a separate hold window"));
        }
        let logical_fact_id = LogicalFactId::try_from(close.logical_fact_id).map_err(error::anomaly)?;
        let policy = FactClosePolicy::decode(&close.fact_close_policy).map_err(error::anomaly)?;
        Ok(StoreClose::Fact(StoreFactClose { logical_fact_id, source, routes, policy }))
    } else {
        if !close.fact_close_policy.is_empty() {
            return Err(error::incorrect("Only a logical fact close carries a hold policy"));
        }
        let family_token = close.family_token.try_into().map_err(|_| error::incorrect("An address family token has 32 bytes"))?;
        let hold_window_micros = close.epoch_hold_window_micros.filter(|window| *window > 0)
            .ok_or_else(|| error::incorrect("An address epoch close needs its declared hold window"))?;
        Ok(StoreClose::Address(StoreAddressClose {
            family_token, source, routes, excluded_epochs: close.excluded_epochs, hold_window_micros,
        }))
    }
}

fn append_reply(
    incarnation: [u8; 16],
    decided: rtdb_types::Result<rtdb_tx::transact::Receipt>,
    validation: bool,
) -> Result<proto::AppendReply, Status> {
    let (tag, has_store_reading, has_failed_read) = match &decided {
        Ok(receipt) => (
            match &receipt.outcome {
                Outcome::Then => append_decode::TransactOutcomeTag::Then,
                Outcome::Otherwise { .. } => append_decode::TransactOutcomeTag::Otherwise,
                Outcome::StoreWriterClosed { .. } => append_decode::TransactOutcomeTag::StoreWriterClosed,
                Outcome::StoreDenied => append_decode::TransactOutcomeTag::StoreDenied,
                Outcome::Refused { error } if error.code == STORE_CLOSED_BY_OWN_ERASURE => append_decode::TransactOutcomeTag::RefusedOwnErasure,
                Outcome::Refused { error } if error.code == STORE_BOUND => append_decode::TransactOutcomeTag::RefusedBound,
                Outcome::Refused { error } if error.code == STORE_CLAIM => append_decode::TransactOutcomeTag::RefusedClaim,
                Outcome::Refused { .. } => append_decode::TransactOutcomeTag::RefusedOther,
            },
            receipt.store_reading.is_some(),
            matches!(&receipt.outcome, Outcome::Otherwise { failed } if !failed.is_empty()),
        ),
        Err(outside) if outside.code == STORE_OUTSIDE_EARLY => (append_decode::TransactOutcomeTag::ErrOutsideEarly, false, false),
        Err(outside) if outside.code == STORE_OUTSIDE_LATE => (append_decode::TransactOutcomeTag::ErrOutsideLate, false, false),
        Err(_) => (append_decode::TransactOutcomeTag::ErrOther, false, false),
    };
    let reply_class = append_decode::classify_append_reply(validation, tag, has_store_reading, has_failed_read);
    let outcome = match (decided, reply_class) {
        (Ok(receipt), append_decode::WireReplyClass::Validated) => {
            proto::append_reply::Outcome::Validated(receipt.basis.position())
        }
        (Ok(receipt), append_decode::WireReplyClass::Committed) => {
            proto::append_reply::Outcome::Committed(proto::Stamp {
                micros: receipt.store_reading.ok_or_else(|| Status::internal("The Store receipt has no clock reading"))?.0,
                version: receipt.basis.position(),
            })
        }
        (Ok(receipt), append_decode::WireReplyClass::Conflict) => match receipt.outcome {
            Outcome::Otherwise { failed } => {
                let first = failed.first().copied().ok_or_else(|| Status::internal("A failed append names no read"))?;
                proto::append_reply::Outcome::Conflict(u32::try_from(first).map_err(|_| Status::internal("Read index overflow"))?)
            }
            _ => return Err(Status::internal("Inconsistent conflict reply classification")),
        },
        (Ok(receipt), append_decode::WireReplyClass::ClaimDenied) => {
            proto::append_reply::Outcome::ClaimDenied(proto::Stamp {
                micros: receipt.store_reading.ok_or_else(|| Status::internal("The Store receipt has no clock reading"))?.0,
                version: receipt.basis.position(),
            })
        }
        (Ok(receipt), append_decode::WireReplyClass::ClosedByOwnErasure) => {
            proto::append_reply::Outcome::ClosedByOwnErasure(receipt.key)
        }
        (Ok(receipt), append_decode::WireReplyClass::Bound) => match receipt.outcome {
            Outcome::Refused { error } => {
                let bound = error.context.get("bound").and_then(|value| value.as_u64())
                    .ok_or_else(|| Status::internal("A failed bound names no index"))?;
                proto::append_reply::Outcome::Bound(u32::try_from(bound).map_err(|_| Status::internal("Bound index overflow"))?)
            }
            _ => return Err(Status::internal("Inconsistent bound reply classification")),
        },
        (Ok(receipt), append_decode::WireReplyClass::Claimed) => match receipt.outcome {
            Outcome::Refused { error } => {
                let derive = error.context.get("derive").and_then(|value| value.as_u64())
                    .ok_or_else(|| Status::internal("A failed claim names no derive"))?;
                proto::append_reply::Outcome::Claimed(u32::try_from(derive).map_err(|_| Status::internal("Derive index overflow"))?)
            }
            _ => return Err(Status::internal("Inconsistent claim reply classification")),
        },
        (Err(_), append_decode::WireReplyClass::OutsideEarly) => proto::append_reply::Outcome::Outside(proto::Side::Early as i32),
        (Err(_), append_decode::WireReplyClass::OutsideLate) => proto::append_reply::Outcome::Outside(proto::Side::Late as i32),
        (Ok(receipt), append_decode::WireReplyClass::AnomalyError) => match receipt.outcome {
            Outcome::Refused { error } => return Err(error::anomaly(error)),
            _ => return Err(Status::internal("Inconsistent refusal reply classification")),
        },
        (Err(error), append_decode::WireReplyClass::AnomalyError) => return Err(error::anomaly(error)),
        (Ok(receipt), append_decode::WireReplyClass::InternalError) => match receipt.outcome {
            Outcome::StoreWriterClosed { .. } => return Err(Status::internal("A Store append cannot close the writer")),
            Outcome::Otherwise { .. } => return Err(Status::internal("A failed append names no read")),
            _ => return Err(Status::internal("The Store receipt has no clock reading")),
        },
        _ => return Err(Status::internal("Inconsistent Store append reply")),
    };
    Ok(proto::AppendReply { incarnation: incarnation.to_vec(), outcome: Some(outcome) })
}

impl Service {
    #[cfg(feature = "multi")]
    async fn store_change_turn(
        &self, call: &Call, driver: &dyn ServingDriver, basis: Basis, retention: Option<proto::HeldVersionKey>,
    ) -> Result<(Option<rtdb_node::serving::StoreReadTurn>, Option<proto::HeldVersionKey>), Status> {
        if let Some(retention) = retention {
            if self.follower_only() || call.session.fresh_replica {
                return Err(error::unsupported("Exact retained Store change intervals on this route"));
            }
            let (reader, receiver) = hold_version::retained_receiver(call, basis.incarnation())?;
            let key = hold_version::hold_key(basis.incarnation(), retention)?;
            let turn = driver.enter_held_store_watch(basis, reader, key, receiver, &call.cancellation)
                .await.map_err(error::anomaly)?;
            Ok((Some(turn), Some(hold_version::encode_key(key))))
        } else if self.follower().is_none() {
            let hold = driver.enter_local_store_watch(basis, &call.cancellation).await.map_err(error::anomaly)?;
            Ok((hold, None))
        } else {
            Ok((None, None))
        }
    }

    async fn store_watch(&self, call: &Call, request: proto::WatchRequest) -> Result<Vec<u8>, Status> {
        if request.ranges.is_empty() {
            return Err(error::incorrect("A watch names at least one range"));
        }
        if request.incarnation.is_empty() {
            return Err(error::incorrect("A watch states its incarnation"));
        }
        let (database, incarnation, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.incarnation)).await?;
        let watched = ranges(request.ranges)?;
        reads_within(scope, &watched)?;
        let driver = database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        let wait = Duration::from_millis(request.wait_millis).min(MAX_WAIT);
        let deadline = tokio::time::Instant::now() + wait;
        let original = Basis::new(incarnation, request.after);
        #[cfg(feature = "multi")]
        let (hold, retention) = self.store_change_turn(call, driver, original, request.retention).await?;
        #[cfg(not(feature = "multi"))]
        if request.retention.is_some() {
            return Err(error::unsupported("rtdb.store.v1.Watch with exact retention"));
        }
        #[cfg(feature = "multi")]
        let cutoff = hold.as_ref().and_then(|turn| turn.delivery_deadline());
        #[cfg(feature = "multi")]
        let deadline = if let Some(cutoff) = cutoff {
            self.check_local_store_reply(driver, original, &watched, &call.cancellation, hold.as_ref()).await?;
            if !cutoff.is_live() {
                return Err(error::not_found("rtdb/cursor-expired", "The exact Store watch has no current retention receipt"));
            }
            deadline.min(tokio::time::Instant::from_std(cutoff.instant()))
        } else {
            deadline
        };
        let watch = StoreWatch { ranges: watched, after: original, deadline };
        #[cfg(feature = "multi")]
        let (result, delivery) = if let Some(follower) = self.follower() {
            let (result, delivery) = follower.reader.watch_store(&watch, &call.cancellation).await.map_err(error::follower)?;
            (result, Some(delivery))
        } else {
            (driver.watch_store(&watch, &call.cancellation).await.map_err(error::anomaly)?, None)
        };
        #[cfg(not(feature = "multi"))]
        let result = driver.watch_store(&watch, &call.cancellation).await.map_err(error::anomaly)?;
        let reply = proto::WatchReply {
            incarnation: incarnation.to_vec(),
            touched: result.touched.map(|basis| basis.position()),
            through: result.through.position(),
            matched_ranges: result.matched_ranges.into_iter().map(u32::try_from)
                .collect::<Result<_, _>>().map_err(|_| Status::internal("Store watch range ordinal overflow"))?,
            restored: result.restored.map(store_restored),
            #[cfg(feature = "multi")]
            retention,
            #[cfg(not(feature = "multi"))]
            retention: None,
        }.encode_to_vec();
        #[cfg(feature = "multi")]
        {
            let guard = StoreReplyGuard { database, basis: original, ranges: watch.ranges, delivery, hold };
            self.check_store_reply_guard(call, &guard).await?;
            call.retain_store_reply(guard)?;
        }
        #[cfg(not(feature = "multi"))]
        self.check_local_store_reply(
            driver, original, &watch.ranges, &call.cancellation,
        ).await?;
        #[cfg(not(feature = "multi"))]
        self.check_attachment(call, &database)?;
        Ok(reply)
    }

    async fn store_changed_keys(&self, call: &Call, request: proto::ChangedKeysRequest) -> Result<Vec<u8>, Status> {
        if request.incarnation.is_empty() {
            return Err(error::incorrect("A changed-keys page states its incarnation"));
        }
        let (database, incarnation, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.incarnation)).await?;
        let ranges = ranges(request.ranges)?;
        reads_within(scope, &ranges)?;
        let driver = database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        let after = Basis::new(incarnation, request.after);
        let through = Basis::new(incarnation, request.through);
        let changes = StoreChanges::new(ranges, after, through, request.after_key, request.limit as usize).map_err(error::anomaly)?;
        #[cfg(feature = "multi")]
        let (hold, retention) = self.store_change_turn(call, driver, after, request.retention).await?;
        #[cfg(not(feature = "multi"))]
        if request.retention.is_some() {
            return Err(error::unsupported("rtdb.store.v1.ChangedKeys with exact retention"));
        }
        #[cfg(feature = "multi")]
        let (page, delivery) = if let Some(follower) = self.follower() {
            let (page, delivery) = follower.reader.changed_store_keys(&changes, &call.cancellation).await.map_err(error::follower)?;
            (page, Some(delivery))
        } else {
            (driver.changed_store_keys(&changes, &call.cancellation).await.map_err(error::anomaly)?, None)
        };
        #[cfg(not(feature = "multi"))]
        let page = driver.changed_store_keys(&changes, &call.cancellation).await.map_err(error::anomaly)?;
        let reply = proto::ChangedKeysReply {
            incarnation: incarnation.to_vec(),
            keys: page.keys,
            version: page.version.map(|basis| basis.position()),
            covered_through: page.covered_through.position(),
            more_in_version: page.more_in_version,
            restored: page.restored.map(store_restored),
            #[cfg(feature = "multi")]
            retention,
            #[cfg(not(feature = "multi"))]
            retention: None,
        }.encode_to_vec();
        #[cfg(feature = "multi")]
        {
            let guard = StoreReplyGuard { database, basis: after, ranges: changes.ranges().to_vec(), delivery, hold };
            self.check_store_reply_guard(call, &guard).await?;
            call.retain_store_reply(guard)?;
        }
        #[cfg(not(feature = "multi"))]
        {
            self.check_local_store_reply(driver, after, changes.ranges(), &call.cancellation).await?;
            self.check_attachment(call, &database)?;
        }
        Ok(reply)
    }

    async fn store_rank(&self, call: &Call, request: proto::RankRequest) -> Result<Vec<u8>, Status> {
        if request.incarnation.is_empty() {
            return Err(error::incorrect("A ranked read states its incarnation"));
        }
        let program = ::store::rank::RankRequest::decode(&request.program).map_err(|refused| error::incorrect(&refused.to_string()))?;
        let (database, incarnation, scope) = self.store_database(call, DatabaseAccess::Read, Some(&request.incarnation)).await?;
        let driver = database.serving_driver().ok_or_else(|| error::unsupported("rtdb.store.v1"))?;
        #[cfg(feature = "multi")]
        let (held, retention, retained_basis) = match request.retention {
            Some(key) => {
                let first = program.frames.first().ok_or_else(|| error::incorrect("A retained rank requires a frame"))?;
                let basis = Basis::new(incarnation, first.version.0);
                if program.frames.iter().any(|frame| frame.version != first.version) {
                    return Err(error::incorrect("A retained rank requires one exact Version"));
                }
                let (turn, key) = self.enter_retained_snapshot(call, driver, basis.incarnation(), At::Exactly(basis), false, key).await?;
                (Some(turn), Some(key), Some(basis))
            },
            None => (None, None, None),
        };
        #[cfg(not(feature = "multi"))]
        let (retention, retained_basis) = if request.retention.is_some() {
            return Err(error::unsupported("rtdb.store.v1.Rank with exact retention"));
        } else {
            (None, None)
        };
        let source = StoreRanges {
            service: self, driver, scope, incarnation, now: self.0.node.now(), cancellation: &call.cancellation,
            observation: std::sync::Mutex::new(RankObservation { oldest: retained_basis, ranges: Vec::new() }),
            retained_basis,
            #[cfg(feature = "multi")]
            delivery: std::sync::Mutex::new(None),
            #[cfg(feature = "multi")]
            hold: std::sync::Mutex::new(held),
        };
        let reply = ::store::rank::rank(&source, program).await.map_err(|refused| {
            match refused.downcast::<Status>() {
                Ok(status) => status,
                Err(refused) => error::incorrect(&refused.to_string()),
            }
        })?;
        let reply = reply.encode().map_err(|failed| Status::internal(failed.to_string()))?;
        let reply = proto::RankReply { incarnation: incarnation.to_vec(), reply, retention }.encode_to_vec();
        #[cfg(feature = "multi")]
        let delivery = source.delivery.into_inner().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
        #[cfg(feature = "multi")]
        let hold = source.hold.into_inner().map_err(|_| Status::internal("Rank retention state is unavailable"))?;
        let observation = source.observation.into_inner().map_err(|_| Status::internal("Rank delivery state is unavailable"))?;
        if let Some(oldest) = observation.oldest {
            #[cfg(feature = "multi")]
            {
                let guard = StoreReplyGuard { database, basis: oldest, ranges: observation.ranges, delivery, hold };
                self.check_store_reply_guard(call, &guard).await?;
                call.retain_store_reply(guard)?;
                return Ok(reply);
            }
            #[cfg(not(feature = "multi"))]
            self.check_local_store_reply(
                driver, oldest, &observation.ranges, &call.cancellation,
            ).await?;
        }
        self.check_attachment(call, &database)?;
        Ok(reply)
    }
}

#[cfg(test)]
mod close_decode_tests {
    use super::*;

    #[test]
    fn a_malformed_epoch_seed_batch_is_never_an_ordinary_append() {
        let request = proto::AppendRequest {
            key: vec![1; 16],
            incarnation: vec![2; 16],
            readmission_epoch_seeds: Some(proto::ReadmissionEpochSeeds::default()),
            ..Default::default()
        };
        let Err(refusal) = StoreAppendInput::parse(request) else { panic!("a malformed seed batch must refuse") };
        assert_eq!(refusal.code(), tonic::Code::InvalidArgument);
    }

    fn wire(family_token: Vec<u8>, logical_fact_id: &str, policy: &[u8]) -> proto::AddressClose {
        let route = proto::ClosureRoute { partition: vec![1; 16], world: vec![0; 16], relation: vec![2; 16] };
        let epoch_hold_window_micros = (!family_token.is_empty()).then_some(120_000_000);
        proto::AddressClose { family_token, source: Some(route.clone()), routes: vec![route],
            logical_fact_id: logical_fact_id.into(), fact_close_policy: policy.into(), excluded_epochs: vec![], epoch_hold_window_micros }
    }

    #[test]
    fn address_close_wire_requires_one_exact_address_kind() {
        let valid = format!("a1_{}-_", "A".repeat(62));
        let policy = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":["a","b"],"audit":{"id":"exact-audit","destruction_label":null}}"#;
        assert!(matches!(decode_address_close(wire(vec![], &valid, policy)).unwrap(), StoreClose::Fact(_)));
        assert!(matches!(decode_address_close(wire(vec![3; 32], "", &[])).unwrap(), StoreClose::Address(_)));
        assert!(decode_address_close(wire(vec![3; 32], &valid, policy)).is_err());
        assert!(decode_address_close(wire(vec![], "", &[])).is_err());
        assert!(decode_address_close(wire(vec![], &valid, &[])).is_err());
        assert!(decode_address_close(wire(vec![3; 32], "", policy)).is_err());
        assert!(decode_address_close(wire(vec![], &format!("{valid}="), policy)).is_err());
        assert!(decode_address_close(wire(vec![], &format!("a1_{}+/", "A".repeat(62)), policy)).is_err());
        assert!(decode_address_close(wire(vec![], &format!("a1_{}é", "A".repeat(62)), policy)).is_err());
        assert!(decode_address_close(wire(vec![], &valid, &[b" ", policy.as_slice()].concat())).is_err());
        let unordered = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":["b","a"]}"#;
        assert!(decode_address_close(wire(vec![], &valid, unordered)).is_err());
        let empty_audit_id = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[],"audit":{"id":"","destruction_label":null}}"#;
        assert!(decode_address_close(wire(vec![], &valid, empty_audit_id)).is_err());
        let unordered_audit = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[],"audit":{"destruction_label":null,"id":"exact-audit"}}"#;
        assert!(decode_address_close(wire(vec![], &valid, unordered_audit)).is_err());
    }

    #[test]
    fn address_close_wire_requires_bounded_canonical_family_exclusions() {
        let family = |token, excluded_epochs| proto::AddressClose {
            excluded_epochs, ..wire(vec![token; 32], "", &[])
        };
        let parse = |address_closes| StoreAppendInput::parse(proto::AppendRequest {
            key: vec![4; 16], incarnation: vec![7; 16], address_closes, ..Default::default()
        });
        let parsed = parse(vec![family(1, vec![0, 7, u64::MAX]), family(2, vec![7])]).unwrap();
        let [StoreClose::Address(first), StoreClose::Address(second)] = parsed.address_closes.as_slice() else {
            panic!("expected two epoch closes");
        };
        assert_eq!(first.hold_window_micros, 120_000_000);
        assert_eq!(first.excluded_epochs, [0, 7, u64::MAX]);
        assert!(parse(vec![proto::AddressClose { epoch_hold_window_micros: None, ..family(1, vec![]) }]).is_err());
        assert!(parse(vec![proto::AddressClose { epoch_hold_window_micros: Some(0), ..family(1, vec![]) }]).is_err());
        assert_eq!(second.excluded_epochs, [7]);
        assert!(parse(vec![family(1, vec![7, 0])]).is_err());
        assert!(parse(vec![family(1, vec![7, 7])]).is_err());
        assert!(parse(vec![family(1, (0..262_144).collect()), family(2, vec![7])]).is_err());

        let fact = proto::AddressClose { excluded_epochs: vec![0], ..wire(vec![], &format!("a1_{}", "A".repeat(64)),
            br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[]}"#) };
        assert!(parse(vec![fact]).is_err());
    }

    #[test]
    fn own_erasure_wire_refusal_carries_the_retained_request_key() {
        use rtdb_tx::transact::Receipt;

        let incarnation = [7; 16];
        let key = vec![4; 16];
        let refusal = Anomaly::new(AnomalyCategory::Conflict, STORE_CLOSED_BY_OWN_ERASURE, "An excluded epoch was selected");
        let receipt = Receipt {
            key: key.clone(), basis: Basis::new(incarnation, 2), system_time: Timestamp(21),
            outcome: Outcome::Refused { error: refusal.clone() }, replayed: false,
            erasure: None, decision_clock: None, store_reading: Some(Timestamp(20)), adapter: None,
        };
        for replayed in [false, true] {
            let reply = append_reply(incarnation, Ok(Receipt { replayed, ..receipt.clone() }), false).unwrap();
            let decoded = proto::AppendReply::decode(reply.encode_to_vec().as_slice()).unwrap();
            assert_eq!(decoded.incarnation, incarnation);
            assert_eq!(decoded.outcome, Some(proto::append_reply::Outcome::ClosedByOwnErasure(key.clone())));
        }
        assert!(append_reply(incarnation, Ok(receipt), true).is_err());
        assert!(append_reply(incarnation, Err(refusal), false).is_err());
    }
}

#[cfg(test)]
mod read_batch_tests {
    use super::*;
    use rtdb_index::head::Cut;
    use tonic::Code;

    const INCARNATION: [u8; 16] = [7; 16];

    fn page(basis: Basis) -> StorePage {
        StorePage { cut: Cut { basis, system_time: Timestamp(0) }, entries: Vec::new(), resume: None }
    }

    #[test]
    fn empty_range_pages_can_carry_version_zero() {
        let basis = Basis::new(INCARNATION, 0);
        let pages = [page(basis), page(basis)];
        for at in [At::Latest, At::Exactly(basis)] {
            assert_eq!(read_batch_basis(at, INCARNATION, 2, &pages).unwrap(), basis);
        }
    }

    #[test]
    fn read_batches_refuse_missing_ranges_and_inconsistent_bases() {
        let basis = Basis::new(INCARNATION, 3);
        let later = Basis::new(INCARNATION, 4);
        let foreign = Basis::new([8; 16], 3);
        for (at, expected_pages, pages, code) in [
            (At::Latest, 1, vec![], Code::Internal),
            (At::Latest, 2, vec![page(basis)], Code::Internal),
            (At::Latest, 1, vec![page(basis), page(basis)], Code::Internal),
            (At::Latest, 2, vec![page(basis), page(later)], Code::Internal),
            (At::Exactly(basis), 1, vec![page(later)], Code::Internal),
            (At::Latest, 2, vec![page(basis), page(foreign)], Code::FailedPrecondition),
        ] {
            assert_eq!(read_batch_basis(at, INCARNATION, expected_pages, &pages).unwrap_err().code(), code);
        }
    }
}

fn store_restored(mark: rtdb_index::fold_meta::RestoreMark) -> proto::StoreRestored {
    proto::StoreRestored { cap: mark.position, at: mark.at, cap_micros: mark.cap.0 }
}
