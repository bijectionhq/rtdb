//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.data.v1` requests (I09-54).

use std::{collections::BTreeSet, marker::PhantomData, num::NonZeroU64, sync::{Arc, LazyLock}, time::Duration};

use bytes::{Buf, Bytes};
use super::data_step::{self, AnswerWitnessKind};
use super::order_step::{ArchiveAsk, ArchiveFault, FeedAsk, FeedFault, PinOrder, RedemptionFault, archive_fault, feed_fault, pin_order, redemption_fault};
use prost::{Message, Name};
use rtdb_adapter_api::evidence::retired_wire::{Walked, check_request_fields};
use rtdb_adapter_api::carried::{self, FeedForm, PinForm, SealedForm};
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_adapter_api::told::{field::present, reach::{Reach, limit_of}};
use rtdb_adapter_api::typed::{self as typed_wire, DecodedQuery, ReadAt};
use rtdb_history::history_pin::FeedPinRequest;
use rtdb_history::row_deadline::{DEFAULT_FIRED_PAGE_SIZE, FiredKey, MAX_FIRED_PAGE_SIZE, MAX_ROW_DEADLINE_KEY_BYTES, RowAddress};
use rtdb_budget::memory::MemoryReservation;
use rtdb_database::read_tokens::MAX_FAMILY_SUBJECT_CURSOR_BYTES;
use rtdb_grpc::request_body::DecodeMemory;
use rtdb_index::read_token::{READ_ENVELOPE_BYTES, SectionCursorToken, TokenPayload};
use rtdb_typed::changes::ChangeLimits;
use rtdb_typed::read::AnswerWitness;
use rtdb_value::{coord::{DatabaseId, Version, WriterEpoch}, id::TableRef, timestamp::Timestamp};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use crate::dispatch::Charging;
use crate::protocol::fields::{Bound, MAX_HEADS, admit_page_limit, require, require_at_most, require_pair, require_token, table};
use crate::protocol::interests::SealedInterests;
use crate::protocol::read_step::{ReadAsks, ReadCut, ReadFault, judge};
use crate::protocol::Verb;
use crate::protocol::status::{RefusalEffect, RefusalVerbExt as _, decode_status_refusal, internal_status, limit_exceeded_status, status_from_anomaly, status_from_external, unappended_write_status, unsupported_status};
use rtdb_adapter_api::data::v1 as proto;

/// Borrowed only for synchronous codec work. Never retain a large frame.
pub(crate) fn with_scratch<T>(use_buffer: impl FnOnce(&mut Vec<u8>) -> T) -> T {
    thread_local! {
        static SCRATCH: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
    }
    SCRATCH.with(|slot| {
        let mut bytes = slot.take();
        let result = use_buffer(&mut bytes);
        if data_step::scratch_buffer_reusable(bytes.capacity()) {
            bytes.clear();
            slot.set(bytes);
        }
        result
    })
}

pub fn require_read_request_budget(bytes: usize) -> std::result::Result<(), Status> {
    require_at_most(bytes, READ_ENVELOPE_BYTES, proto::refusal::LimitKind::ReadRequestBytes, "the request exceeds the typed read byte budget")
}

/// A framed read checks its receive ceiling before decoding and charges the original size, including discarded bytes.
pub struct ReadCodec<Reply, Request>(ProstCodec<Reply, Request>, DecodeMemory);

impl<Reply, Request> Default for ReadCodec<Reply, Request> {
    fn default() -> Self { Self(ProstCodec::new(), DecodeMemory::alone()) }
}

impl<Reply, Request> Charging for ReadCodec<Reply, Request> {
    fn charging(self, memory: DecodeMemory) -> Self { Self(self.0, memory) }
}

impl<Reply: Message + Send + 'static, Request: ReadFrame + Send + 'static> Codec for ReadCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Request;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = ReadDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { ReadDecoder(PhantomData, self.1.clone()) }
}

pub struct ReadDecoder<Request>(PhantomData<Request>, DecodeMemory);

impl<Request: ReadFrame> Decoder for ReadDecoder<Request> {
    type Item = Request;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> std::result::Result<Option<Request>, Status> {
        decode_read_frame(frame, &self.1).map(Some)
    }
}

fn decode_read_frame<M: ReadFrame>(mut frame: impl Buf, memory: &DecodeMemory) -> std::result::Result<M, Status> {
    let bytes = frame.remaining();
    M::check_frame_budget(bytes)?;
    let validate = |data: &[u8]| {
        let walked = check_request_fields::<M>(data).map_err(refused_frame)?;
        charge_walked(walked, memory)
    };
    let (_charged, request) = if frame.chunk().len() == bytes {
        let charged = validate(frame.chunk())?;
        (charged, M::decode(frame))
    } else {
        with_scratch(|scratch| {
            scratch.resize(bytes, 0);
            frame.copy_to_slice(scratch);
            let charged = validate(scratch)?;
            Ok::<_, Status>((charged, M::decode(scratch.as_slice())))
        })?
    };
    let request = request.map_err(|error| internal_status(error.to_string(), RefusalEffect::NotApplied))?;
    request.check_bytes(bytes)?;
    Ok(request)
}

/// Charges what a checked request may take once it is decoded, or refuses it before that. The codec holds the charge while it
/// decodes, and `memory` for as long as the call needs it.
fn charge_walked(walked: Walked, memory: &DecodeMemory) -> std::result::Result<Arc<MemoryReservation>, Status> {
    if walked.too_many {
        let most = rtdb_typed::model::MAX_QUERIES as u64;
        return Err(limit_exceeded_status(proto::refusal::LimitKind::BatchSize, Some(most), "a read names at most 64 queries"));
    }
    memory.charge(walked.memory).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))
}

fn require_read_frame_budget(bytes: usize, resume_budget: usize) -> std::result::Result<(), Status> {
    let limit = READ_ENVELOPE_BYTES + resume_budget;
    require_at_most(bytes, limit, proto::refusal::LimitKind::ReadRequestBytes, "the encoded read and its continuations exceed the receive budget")
}

pub trait ReadFrame: Name + Default {
    /// The bytes that a request may carry above the envelope for its continuations: none, unless its type says otherwise.
    fn resume_budget() -> usize { 0 }

    fn check_frame_budget(bytes: usize) -> std::result::Result<(), Status> {
        require_read_frame_budget(bytes, Self::resume_budget())
    }

    fn resume_bytes(&self) -> usize { 0 }

    fn check_bytes(&self, bytes: usize) -> std::result::Result<(), Status> {
        let resume_bytes = self.resume_bytes();
        require_read_frame_budget(READ_ENVELOPE_BYTES + resume_bytes, Self::resume_budget())?;
        require_read_request_budget(data_step::payload_bytes(bytes, resume_bytes))
    }
}

// Account for Query.section_after = 22 and the change to the enclosing queries = 3 length delimiter.
fn section_resume_wire_bytes(query: &proto::Query, cursor: &proto::SectionCursor) -> usize {
    let field_bytes = prost::encoding::message::encoded_len(22, cursor);
    let query_bytes = query.encoded_len();
    field_bytes + prost::length_delimiter_len(query_bytes) - prost::length_delimiter_len(query_bytes - field_bytes)
}

fn section_resume_budget() -> usize {
    // At least one maximum-sized token fits alongside a full-budget read. Multiple cursors share this allowance.
    static MAX: LazyLock<usize> = LazyLock::new(|| {
        let cut = proto::Cut {
            database_id: Bytes::from_static(&[0; 16]), position: Some(u64::MAX), time_micros: Some(i64::MIN),
        };
        let token_bytes = SectionCursorToken::MAX_SEALED_BYTES;
        // SectionCursor.cut = 1 and token = 2.
        let cursor_bytes = prost::encoding::message::encoded_len(1, &cut)
            + prost::encoding::key_len(2) + prost::length_delimiter_len(token_bytes) + token_bytes;
        prost::encoding::key_len(22) + prost::length_delimiter_len(cursor_bytes) + cursor_bytes
            + prost::length_delimiter_len(READ_ENVELOPE_BYTES + cursor_bytes)
    });
    *MAX
}

fn section_resume_bytes(queries: &[proto::Query]) -> usize {
    queries.iter().filter_map(|query| {
        let cursor = query.section_after.as_ref()?;
        let valid_size = data_step::section_credit(
            cursor.token.len(), SectionCursorToken::MAX_SEALED_BYTES, cursor.cut.as_ref().map(|cut| cut.database_id.len()),
        );
        valid_size.then(|| section_resume_wire_bytes(query, cursor))
    }).sum()
}

fn family_resume_bytes(query: &proto::Query, scan: &proto::query::FamilySubjects) -> usize {
    if !data_step::family_cursor_len_valid(scan.after.len(), MAX_FAMILY_SUBJECT_CURSOR_BYTES) { return 0; }
    let field_bytes = prost::encoding::bytes::encoded_len(3, &scan.after);
    let scan_bytes = scan.encoded_len();
    let scan_extra = field_bytes + prost::length_delimiter_len(scan_bytes)
        - prost::length_delimiter_len(scan_bytes - field_bytes);
    let query_bytes = query.encoded_len();
    scan_extra + prost::length_delimiter_len(query_bytes)
        - prost::length_delimiter_len(query_bytes - scan_extra)
}

impl ReadFrame for proto::ReadRequest {
    fn resume_budget() -> usize { section_resume_budget() }
    fn resume_bytes(&self) -> usize {
        let first = self.queries.first();
        let family = first.and_then(|query| match &query.shape {
            Some(proto::query::Shape::FamilySubjects(scan)) => Some((query, scan)),
            _ => None,
        });
        let has_section = first.is_some_and(|query| query.section_after.is_some());
        if data_step::read_uses_family_resume(self.queries.len(), has_section, family.is_some())
            && let Some((query, scan)) = family
        {
            return family_resume_bytes(query, scan);
        }
        section_resume_bytes(&self.queries)
    }
}

impl ReadFrame for proto::SealedReadRequest {
    fn resume_budget() -> usize { section_resume_budget() }
    fn resume_bytes(&self) -> usize { section_resume_bytes(&self.queries) }
}

impl ReadFrame for proto::SealedChangesRequest {}

impl ReadFrame for proto::PlanJoinOrderRequest {
    fn check_frame_budget(bytes: usize) -> std::result::Result<(), Status> {
        let limit = typed_wire::planning::PLAN_JOIN_ORDER_MAX_BYTES;
        require_at_most(bytes, limit, proto::refusal::LimitKind::ReadRequestBytes, "the join-order plan request exceeds its receive budget")
    }

    fn check_bytes(&self, bytes: usize) -> std::result::Result<(), Status> {
        Self::check_frame_budget(bytes)
    }
}

/// The codec of a request. One that carries a field which this build does not have is refused before Prost can discard it.
pub struct CheckedRequestCodec<Reply, Request>(ProstCodec<Reply, Request>, DecodeMemory);

impl<Reply, Request> Default for CheckedRequestCodec<Reply, Request> {
    fn default() -> Self { Self(ProstCodec::new(), DecodeMemory::alone()) }
}

impl<Reply, Request> Charging for CheckedRequestCodec<Reply, Request> {
    fn charging(self, memory: DecodeMemory) -> Self { Self(self.0, memory) }
}

impl<Reply: Message + Send + 'static, Request: Name + Default + Send + 'static> Codec for CheckedRequestCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Request;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = CheckedRequestDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { CheckedRequestDecoder(PhantomData, self.1.clone()) }
}

pub struct CheckedRequestDecoder<Request>(PhantomData<Request>, DecodeMemory);

impl<Request: Name + Default> Decoder for CheckedRequestDecoder<Request> {
    type Item = Request;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> std::result::Result<Option<Request>, Status> {
        decode_checked_request(frame.copy_to_bytes(frame.remaining()), &self.1).map(Some)
    }
}

/// [`CheckedRequestCodec`] for a unary write under a retry key. A request refused here never reaches the writer that
/// compares its key's receipt, and another build may have admitted and applied the same bytes.
pub struct KeyedRequestCodec<Reply, Request>(CheckedRequestCodec<Reply, Request>);

impl<Reply, Request> Default for KeyedRequestCodec<Reply, Request> {
    fn default() -> Self { Self(CheckedRequestCodec::default()) }
}

impl<Reply, Request> Charging for KeyedRequestCodec<Reply, Request> {
    fn charging(self, memory: DecodeMemory) -> Self { Self(self.0.charging(memory)) }
}

impl<Reply: Message + Send + 'static, Request: Name + Default + Send + 'static> Codec for KeyedRequestCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Request;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = KeyedRequestDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { KeyedRequestDecoder(self.0.decoder()) }
}

pub struct KeyedRequestDecoder<Request>(CheckedRequestDecoder<Request>);

impl<Request: Name + Default> Decoder for KeyedRequestDecoder<Request> {
    type Item = Request;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> std::result::Result<Option<Request>, Status> {
        self.0.decode(frame).map_err(unappended_write_status)
    }
}

fn decode_checked_request<M: Name + Default>(frame: Bytes, memory: &DecodeMemory) -> std::result::Result<M, Status> {
    let walked = check_request_fields::<M>(&frame).map_err(refused_frame)?;
    let _charged = charge_walked(walked, memory)?;
    M::decode(frame).map_err(malformed_request_frame)
}

/// The refusal of a frame that its table does not admit. The one that names a field passes as it is.
fn refused_frame(status: Status) -> Status {
    let named = decode_status_refusal(&status).is_some_and(|refusal| refusal.effect() == RefusalEffect::NotApplied.into());
    if named { status } else { invalid_request_status(status.message()) }
}

fn malformed_request_frame(error: impl std::fmt::Display) -> Status {
    invalid_request_status(format!("Malformed request: {error}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedFloorRequest(pub DatabaseId);

impl TryFrom<proto::RestorableFloorsRequest> for DecodedFloorRequest {
    type Error = Status;

    fn try_from(request: proto::RestorableFloorsRequest) -> std::result::Result<Self, Status> {
        measured(&request.database_id).map(Self)
    }
}

impl TryFrom<proto::RetainedFloorRequest> for DecodedFloorRequest {
    type Error = Status;

    fn try_from(request: proto::RetainedFloorRequest) -> std::result::Result<Self, Status> {
        measured(&request.database_id).map(Self)
    }
}

pub struct DecodedSealedRead {
    pub database: DatabaseId,
    pub at: u64,
    pub queries: Vec<DecodedQuery>,
    pub work: rtdb_typed::read::ReadReport,
    pub max_page_bytes: Option<u64>,
}

pub struct DecodedPinFeed {
    pub name: String,
    pub reply_id: Bytes,
    pub order: PinFeedOrder,
}

pub enum PinFeedOrder {
    /// The pin, and the submission whose receipt settles it when the request arms one.
    Record(FeedPinRequest, typed_wire::FeedPinTerms),
    MissingExpiry,
    /// The request names no register class (R45).
    Unclassed,
    /// The request arms a settlement that names no valid retry identity or no freeing receipt.
    InvalidSettlement,
    UnboundDatabase,
}

fn decode_pin_feed_order(request: &proto::PinFeedRequest) -> PinFeedOrder {
    let classed = rtdb_history::history_pin::PinClass::from_number(request.pin_class).is_ok();
    let settlement = typed_wire::feed_pin_terms(request);
    // With an identity, a cursor, an expiry, a class and a valid settlement, the codec can refuse only the database identifier.
    let hold = FeedPinRequest::try_from(request);
    match (pin_order(request.until_micros.is_some(), classed, settlement.is_ok(), hold.is_ok()), hold, settlement) {
        (PinOrder::Record, Ok(hold), Ok(settlement)) => PinFeedOrder::Record(hold, settlement),
        (PinOrder::MissingExpiry, _, _) => PinFeedOrder::MissingExpiry,
        (PinOrder::Unclassed, _, _) => PinFeedOrder::Unclassed,
        (PinOrder::InvalidSettlement, _, _) => PinFeedOrder::InvalidSettlement,
        (PinOrder::UnboundDatabase | PinOrder::Record, _, _) => PinFeedOrder::UnboundDatabase,
    }
}

impl TryFrom<&proto::PinFeedRequest> for DecodedPinFeed {
    type Error = Status;

    fn try_from(request: &proto::PinFeedRequest) -> std::result::Result<Self, Status> {
        let PinForm { pin_id, after } = carried::pin(request);
        present("pin_feed.pin_id", pin_id).map_err(field_refused)?;
        present("pin_feed.after", after).map_err(field_refused)?;
        let order = decode_pin_feed_order(request);
        Ok(Self { name: request.database.clone(), reply_id: request.database_id.clone(), order })
    }
}

pub struct DecodedReleaseFeedPin {
    pub name: String,
    pub reply_id: Bytes,
    pub database: Option<DatabaseId>,
    pub pin_id: u64,
}

impl TryFrom<&proto::ReleaseFeedPinRequest> for DecodedReleaseFeedPin {
    type Error = Status;

    fn try_from(request: &proto::ReleaseFeedPinRequest) -> std::result::Result<Self, Status> {
        Ok(Self {
            name: request.database.clone(),
            reply_id: request.database_id.clone(),
            database: DatabaseId::from_slice(&request.database_id),
            pin_id: present("release_feed_pin.pin_id", request.pin_id).map_err(field_refused)?,
        })
    }
}

pub struct DecodedHandoff {
    pub database: DatabaseId,
    /// None only where the sender said that the current epoch is meant, whichever it is.
    pub predecessor: Option<WriterEpoch>,
}

impl TryFrom<&proto::HandoffRequest> for DecodedHandoff {
    type Error = Status;

    fn try_from(request: &proto::HandoffRequest) -> std::result::Result<Self, Status> {
        use proto::handoff_request::Predecessor;
        let told = request.predecessor.as_ref().map(|predecessor| match predecessor {
            Predecessor::FromEpoch(epoch) => Reach::To(WriterEpoch(*epoch)),
            Predecessor::Current(_) => Reach::Everything,
        });
        Ok(Self {
            database: database(&request.database_id)?,
            predecessor: limit_of("handoff.predecessor", told).map_err(field_refused)?,
        })
    }
}

pub struct DecodedEraseStatus {
    pub database: DatabaseId,
    /// None only where the sender said that the call is bound to no writer epoch.
    pub writer_epoch: Option<u64>,
    pub operation: Option<(Version, u32)>,
}

impl TryFrom<&proto::EraseStatusRequest> for DecodedEraseStatus {
    type Error = Status;

    fn try_from(request: &proto::EraseStatusRequest) -> std::result::Result<Self, Status> {
        let database = database(&request.database_id)?;
        let erasure = rtdb_typed::submit::erasure_bytes(&request.erasure)
            .ok_or_else(|| invalid_request_status("an erasure id is 16 bytes"))?;
        use proto::erase_status_request::Bound;
        let told = request.bound.as_ref().map(|bound| match bound {
            Bound::WriterEpoch(epoch) => Reach::To(*epoch),
            Bound::AnyEpoch(_) => Reach::Everything,
        });
        let writer_epoch = limit_of("erase_status.bound", told).map_err(field_refused)?;
        Ok(Self { database, writer_epoch, operation: rtdb_typed::submit::erasure_of(erasure) })
    }
}

#[derive(Clone, Copy)]
pub struct DecodedRaiseFloor {
    pub database: DatabaseId,
    pub floor: Version,
}

impl TryFrom<&proto::RaiseFloorRequest> for DecodedRaiseFloor {
    type Error = Status;

    fn try_from(request: &proto::RaiseFloorRequest) -> std::result::Result<Self, Status> {
        let floor = present("raise_floor.floor", carried::floor(request).floor).map_err(field_refused)?;
        Ok(Self { database: database(&request.database_id)?, floor: Version(floor) })
    }
}

/// Where a reader of a change feed stands. Its position was said: a cursor that lost it is never the empty database.
#[derive(Clone, Debug, PartialEq)]
pub struct FeedCursor {
    pub position: u64,
    /// The last event of the commit at `position` that is consumed. None if the whole commit is.
    pub event: Option<proto::ChangeEventPosition>,
}

impl TryFrom<proto::ChangeCursor> for FeedCursor {
    type Error = Status;

    fn try_from(cursor: proto::ChangeCursor) -> std::result::Result<Self, Status> {
        let fields = data_step::read_feed_cursor(cursor.position, cursor.event);
        let (position, event) = present("change_cursor.position", fields).map_err(field_refused)?;
        Ok(Self { position, event })
    }
}

impl From<FeedCursor> for proto::ChangeCursor {
    fn from(cursor: FeedCursor) -> Self {
        let (position, event) = data_step::write_feed_cursor(cursor.position, cursor.event);
        Self { position, event }
    }
}

/// One admitted live change feed's routing, starting position and page requirements.
pub struct DecodedChangesOpen {
    pub name: String,
    pub database: DatabaseId,
    pub starting: FeedCursor,
    pub limit_groups: u32,
    pub event_limits: Option<ChangeLimits>,
    /// Whether each page carries the frame at its end under its Exact seal.
    pub cut_evidence: bool,
    pub cursor_pin_id: Option<u64>,
    pub cursor_account: Option<rtdb_adapter_api::typed::FeedPinAccount>,
    pub owner_scope: Option<DecodedOwnerScope>,
    pub through: Option<u64>,
    pub pin_id: Option<u64>,
    /// The opener keeps nothing from an earlier read or page.
    pub holds_nothing: bool,
    /// What the feed's reads observed, for the refusal that ends it.
    pub work: rtdb_typed::read::ReadReport,
}

fn feed_fault_status(fault: FeedFault) -> Status {
    invalid_request_status(match fault {
        FeedFault::Event => "invalid event cursor",
        FeedFault::EndsBeforeStart => "a bounded change feed ends after its opening cursor",
        FeedFault::AccountWithoutPin => "a cursor account requires cursor enrollment",
        FeedFault::TwoPins => "a change feed binds at most one pin",
        FeedFault::OwnerEnrolls => "an owner feed uses an already admitted named pin",
        FeedFault::NothingToContinue => "a reader who holds nothing resumes no event, enrolls no cursor and opens no owner feed",
    })
}

impl TryFrom<&proto::ChangesOpen> for DecodedChangesOpen {
    type Error = Status;

    fn try_from(open: &proto::ChangesOpen) -> std::result::Result<Self, Status> {
        let database = database(&open.database_id)?;
        let event = open.event_pages.as_ref().and_then(|options| options.after.clone());
        let FeedForm { after: position, until, pin_id, cursor_pin_id } = carried::feed(open);
        let through = limit_of("changes_open.until", until).map_err(field_refused)?;
        let owner_scope = open.owner_scope.as_ref().map(DecodedOwnerScope::try_from).transpose()?;
        let ask = FeedAsk {
            after: position,
            through,
            within: event.is_some(),
            event_formed: event.as_ref().is_some_and(|after| after.event_key.len() == 32),
            enrolls: cursor_pin_id.is_some(),
            accounted: open.cursor_account.is_some(),
            pinned: pin_id.is_some(),
            of_owner: owner_scope.is_some(),
            holds_nothing: open.holds_nothing,
        };
        if let Some(fault) = feed_fault(ask) {
            return Err(feed_fault_status(fault));
        }
        let cut_evidence = data_step::changes_open_needs_cut_evidence(
            open.require_seal_evidence, through.is_some(), owner_scope.is_some(),
        );
        Ok(Self {
            name: open.database.clone(),
            database,
            starting: FeedCursor { position, event },
            limit_groups: open.limit_groups,
            event_limits: open.event_pages.as_ref().map(|options| ChangeLimits {
                groups: 0, events: options.limit_events, bytes: options.limit_bytes,
            }),
            cut_evidence,
            cursor_pin_id,
            cursor_account: open.cursor_account.as_ref().map(rtdb_adapter_api::typed::feed_pin_account).transpose()?,
            owner_scope,
            through,
            pin_id,
            holds_nothing: open.holds_nothing,
            work: Default::default(),
        })
    }
}

pub struct DecodedPlanJoinOrder {
    pub name: String,
    pub database: DatabaseId,
    pub writer_epoch: Option<u64>,
    pub at: typed_wire::planning::PlanSelector,
    pub wait: Duration,
    pub plan_request: rtdb_typed::planning::JoinOrderPlanRequest,
}

impl TryFrom<&proto::PlanJoinOrderRequest> for DecodedPlanJoinOrder {
    type Error = Status;

    fn try_from(request: &proto::PlanJoinOrderRequest) -> std::result::Result<Self, Status> {
        request.check_bytes(request.encoded_len())?;
        let database = database(&request.database_id)?;
        let at = typed_wire::planning::PlanSelector::from_wire(request.selector.as_ref());
        let plan_request = typed_wire::planning::plan_join_order_request_from_wire(request)
            .map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?;
        let wait = Duration::from_millis(u64::from(request.wait_millis));
        Ok(Self {
            name: request.database.clone(),
            database,
            writer_epoch: request.writer_epoch,
            at,
            wait,
            plan_request,
        })
    }
}

pub struct DecodedRead {
    pub name: String,
    pub database: Option<DatabaseId>,
    pub writer_epoch: Option<u64>,
    pub at: ReadAt,
    pub describes: bool,
    /// Whether the page carries its cut's frame under its Exact seal.
    pub cut_evidence: bool,
    /// The writer's signature over the cut, asked with the segment whose genesis the caller holds.
    pub signed_cut: Option<HeldSegment>,
    pub wait: Duration,
    pub work: rtdb_typed::read::ReadReport,
    pub query_count: usize,
    pub query_digest: [u8; 32],
    pub queries: std::result::Result<Vec<DecodedQuery>, proto::refusal::Reason>,
    /// The structural epochs the read requires at the cut it answers at.
    pub epochs: Option<rtdb_tx::adapter::EpochExpectation>,
    /// Optional caller byte ceiling on each materialized output page.
    pub max_page_bytes: Option<u64>,
    /// What the caller presents of the answers later. Only the answers of a transactional read are recorded and held.
    pub witness: AnswerWitness,
}

impl From<ReadAt> for ReadCut {
    fn from(at: ReadAt) -> Self {
        match at {
            ReadAt::Head => Self::Head,
            ReadAt::Exact(position) => Self::Exact(position),
            ReadAt::AtLeast(position) => Self::AtLeast(position),
            ReadAt::Speculative => Self::Speculative,
        }
    }
}

impl From<typed_wire::planning::PlanSelector> for ReadCut {
    fn from(at: typed_wire::planning::PlanSelector) -> Self {
        use typed_wire::planning::PlanSelector;
        match at {
            PlanSelector::Head => Self::Head,
            PlanSelector::Exact(position) => Self::Exact(position),
            PlanSelector::AtLeast(position) => Self::AtLeast(position),
        }
    }
}

/// Refuses a read that asks for audit proofs, before anything else of it is looked at. No record binds the rows that it
/// writes, so no proof of a row can hold.
fn refuse_audit_proof(asked: bool) -> std::result::Result<(), Status> {
    if asked {
        return Err(unsupported_status("data.audited-read", "this build proves no returned row, so it refuses require_audit_proof"));
    }
    Ok(())
}

fn read_fault(fault: ReadFault) -> Status {
    invalid_request_status(match fault {
        ReadFault::ScanNeedsOneCommittedQuery => "a strict scan requires one committed query",
        ReadFault::SpeculationProvesNothing => "a speculative read carries no cut evidence, staged edits or retained section cursor",
        ReadFault::EpochsOfSpeculation => "an epoch expectation requires a committed read",
        ReadFault::ProofOfUnwitnessed => "an unwitnessed read records no answer and is no strict scan",
    })
}

impl DecodedRead {
    pub fn records_all_place_series(&self) -> bool {
        let (queries_ok, has_all_place) = match &self.queries {
            Ok(queries) => (true, queries.iter().any(|query| query.query.is_all_place_series())),
            Err(_) => (false, false),
        };
        data_step::read_records_all_place_series(self.witness == AnswerWitness::Recorded, queries_ok, has_all_place)
    }

    pub fn strict_scan(&self) -> bool {
        let (queries_ok, count, first_strict) = match &self.queries {
            Ok(queries) => (true, queries.len(), queries.first().is_some_and(|q| q.query.is_strict_scan())),
            Err(_) => (false, 0, false),
        };
        data_step::read_is_strict_scan(queries_ok, count, first_strict)
    }
}

fn validate_read_query_tables(queries: &[proto::Query]) -> std::result::Result<bool, Status> {
    let mut describes = false;
    for query in queries {
        match &query.shape {
            Some(proto::query::Shape::Describe(describe)) => {
                table(describe.table.as_ref())?;
                describes = true;
            }
            Some(proto::query::Shape::Fuse(fuse)) => {
                for component in &fuse.components { table(component.table.as_ref())?; }
            }
            Some(proto::query::Shape::SpatialJoin(proto::query::SpatialJoin { right, .. })
                | proto::query::Shape::NearestJoin(proto::query::NearestJoin { right, .. })) => {
                table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref()))?;
                table(right.as_ref().and_then(|right| right.table.as_ref()))?;
            }
            Some(_) => table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref()))?,
            None => return Err(invalid_request_status("a query names its shape")),
        }
    }
    Ok(describes)
}

fn check_read_redemption(request: &proto::ReadRequest, at: ReadAt) -> std::result::Result<(), Status> {
    let redeems_count = request.queries.iter().any(|query| matches!(query.shape, Some(proto::query::Shape::CountContributors(_))));
    if let Some(fault) = redemption_fault(redeems_count, request.queries.len(), at.exact().is_some(), request.record_answers) {
        return Err(invalid_request_status(match fault {
            RedemptionFault::NotTheCount => "count contributor redemption requires one query at its exact cut",
            RedemptionFault::Unrecorded => "count contributor redemption is a transactional read and records answers",
        }));
    }
    Ok(())
}

fn is_complete_query_shape(query: &proto::Query) -> bool {
    matches!(query.shape,
        Some(proto::query::Shape::CompleteCount(_) | proto::query::Shape::CompleteGroups(_)
            | proto::query::Shape::LiveMin(_) | proto::query::Shape::EmptyRange(_)))
}

fn judge_read_cut_evidence(request: &proto::ReadRequest, at: ReadAt) -> std::result::Result<bool, Status> {
    let strict_scan = request.queries.iter().any(|query| matches!(query.shape, Some(proto::query::Shape::StrictScan(_))));
    judge(at.into(), ReadAsks {
        one_query: request.queries.len() == 1,
        strict_scan,
        cut_evidence: request.require_cut_evidence,
        signed_cut: request.signed_cut.is_some(),
        staged: request.queries.iter().any(stages),
        resumed: request.queries.iter().any(|query| query.section_after.is_some()),
        complete: request.queries.iter().any(is_complete_query_shape),
        epochs: request.expect_epochs.is_some(),
        recorded: request.record_answers,
        unwitnessed: request.unwitnessed,
    }).map_err(read_fault)
}

fn decode_read_witness(unwitnessed: bool, record_answers: bool) -> AnswerWitness {
    match data_step::answer_witness_kind(unwitnessed, record_answers) {
        AnswerWitnessKind::Unasked => AnswerWitness::Unasked,
        AnswerWitnessKind::Recorded => AnswerWitness::Recorded,
        AnswerWitnessKind::Inline => AnswerWitness::Inline,
    }
}

impl TryFrom<&proto::ReadRequest> for DecodedRead {
    type Error = Status;

    fn try_from(request: &proto::ReadRequest) -> std::result::Result<Self, Status> {
        refuse_audit_proof(request.require_audit_proof)?;
        request.check_bytes(request.encoded_len())?;
        let named = proto::read_request::Identity::told(request.identity.as_ref()).map_err(field_refused)?;
        let cursor = typed_wire::typed_read_cursor_cut(request)
            .map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?;
        let (at, database) = match cursor {
            Some(cut) => (ReadAt::Exact(cut.position()), Some(DatabaseId(cut.database_id()))),
            None => (ReadAt::from_wire(request.selector.as_ref()), named.map(|id| database(id)).transpose()?),
        };
        require_pair(at != ReadAt::Head, Bound::Needs, database.is_some(), "a selected typed read cut requires a database id")?;
        let query_count = request.queries.len();
        require_at_most(query_count, rtdb_typed::model::MAX_QUERIES, proto::refusal::LimitKind::BatchSize, "a read names at most 64 queries")?;
        let describes = validate_read_query_tables(&request.queries)?;
        check_read_redemption(request, at)?;
        let cut_evidence = judge_read_cut_evidence(request, at)?;
        let witness = decode_read_witness(request.unwitnessed, request.record_answers);
        let signed_cut = request.signed_cut.as_ref().map(HeldSegment::try_from).transpose()?;
        let epochs = crate::protocol::epochs::expectation(request.expect_epochs.as_ref())?;
        require(data_step::max_page_bytes_valid(request.max_page_bytes), "max_page_bytes must be positive")?;
        let wait_ms = data_step::clamp_read_wait_millis(
            request.wait_millis, crate::protocol::fields::MAX_READ_WAIT.as_millis() as u64,
        );
        Ok(Self {
            name: request.database.clone(),
            database,
            writer_epoch: request.writer_epoch,
            at,
            describes,
            cut_evidence,
            signed_cut,
            wait: Duration::from_millis(wait_ms),
            work: request.report_work.into(),
            query_count,
            query_digest: rtdb_adapter_api::evidence::read_selection::query_digest(&request.queries),
            queries: typed_wire::queries(&request.queries).map_err(|status| proto::refusal::Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_status(status))),
            epochs,
            max_page_bytes: request.max_page_bytes,
            witness,
        })
    }
}

/// The segment a caller of a signed cut already holds the genesis of, or none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldSegment(Option<[u8; 16]>);

impl TryFrom<&proto::SignedCutRequest> for HeldSegment {
    type Error = Status;

    fn try_from(request: &proto::SignedCutRequest) -> std::result::Result<Self, Status> {
        if request.held_segment.is_empty() { return Ok(Self(None)); }
        let held = request.held_segment.as_ref().try_into().map_err(|_| invalid_request_status("a held segment id is 16 bytes"))?;
        Ok(Self(Some(held)))
    }
}

impl HeldSegment {
    /// `signed` without a genesis the caller already holds.
    pub fn without_held(self, signed: proto::SignedCut) -> proto::SignedCut {
        let matches_seg = self.0.is_some_and(|held| held.as_slice() == signed.segment_id.as_ref());
        if data_step::held_segment_matches_signed(self.0.is_some(), matches_seg) {
            proto::SignedCut { genesis: bytes::Bytes::new(), ..signed }
        } else {
            signed
        }
    }
}

pub struct DecodedReadIndex {
    pub name: String,
    pub database: Option<DatabaseId>,
    pub writer_epoch: Option<u64>,
    pub want_signed_cut: bool,
}

impl TryFrom<proto::ReadIndexRequest> for DecodedReadIndex {
    type Error = Status;

    fn try_from(request: proto::ReadIndexRequest) -> std::result::Result<Self, Status> {
        Ok(Self {
            name: request.database,
            database: proto::read_index_request::Identity::told(request.identity.as_ref()).map_err(field_refused)?
                .map(|id| database(id)).transpose()?,
            writer_epoch: request.writer_epoch,
            want_signed_cut: request.want_signed_cut,
        })
    }
}

impl DecodedReadIndex {
    pub fn require_database(&self, bound: DatabaseId) -> std::result::Result<(), proto::refusal::Reason> {
        if self.database.is_some_and(|expected| expected != bound) {
            return Err(crate::protocol::database::rebound(bound));
        }
        Ok(())
    }

    pub fn to_wire(&self) -> proto::ReadIndexRequest {
        proto::ReadIndexRequest {
            database: self.name.clone(),
            identity: Some(proto::read_index_request::Identity::of(self.database.map(crate::protocol::database::to_wire))),
            writer_epoch: self.writer_epoch,
            want_signed_cut: self.want_signed_cut,
        }
    }
}

#[derive(Debug)]
pub enum SealedReadDecodeError {
    Malformed(Status),
    InvalidPredicate(DatabaseId, proto::refusal::InvalidPredicateDetail),
}

#[derive(Clone, Copy)]
pub struct SealedChangeRange {
    pub database: DatabaseId,
    pub after: u64,
    pub through: Option<u64>,
    pub limit_groups: u32,
    pub indexed: bool,
    pub owner_scoped: bool,
    pub pin_id: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct DecodedOwnerScope {
    pub table: rtdb_typed::model::TableName,
    pub cells: rtdb_domain::cell::CellRange,
    pub hint: Option<u32>,
}

impl TryFrom<&proto::OwnerScope> for DecodedOwnerScope {
    type Error = Status;

    fn try_from(scope: &proto::OwnerScope) -> std::result::Result<Self, Status> {
        let table = scope.table.as_ref().and_then(|table| rtdb_typed::model::TableName::new(&table.schema, &table.name))
            .ok_or_else(|| invalid_request_status("an owner scope names one typed table"))?;
        let cells = scope.cells.as_ref().ok_or_else(|| invalid_request_status("an owner scope names a cell window"))?;
        let cells = rtdb_domain::cell::CellRange::new(present("owner_scope.cells.start", cells.start).map_err(field_refused)?, cells.end)
            .map_err(|_| invalid_request_status("an owner scope names a nonempty cell window"))?;
        Ok(Self { table, cells, hint: scope.owner_hint })
    }
}

pub struct DecodedSealedChanges {
    pub range: SealedChangeRange,
    pub interests: SealedInterests,
    pub owner_scope: Option<DecodedOwnerScope>,
    pub expected_registry_digest: Option<[u8; 32]>,
    /// What the read observed, for its refusal.
    pub work: rtdb_typed::read::ReadReport,
}

impl TryFrom<proto::SealedChangesRequest> for DecodedSealedChanges {
    type Error = Status;

    fn try_from(request: proto::SealedChangesRequest) -> std::result::Result<Self, Status> {
        require_read_request_budget(request.encoded_len())?;
        let database = database(&request.database_id)?;
        let SealedForm { after, until, pin_id, writer_epoch } = carried::sealed_changes(&request);
        let through = limit_of("sealed_changes.until", until).map_err(field_refused)?;
        let interests = SealedInterests::decode(&request.interests)?;
        let owner_scope = request.owner_scope.as_ref().map(DecodedOwnerScope::try_from).transpose()?;
        let ask = ArchiveAsk {
            after,
            through,
            of_owner: owner_scope.is_some(),
            at_epoch: writer_epoch.is_some(),
            indexed: interests.is_indexed(),
            digest: request.expected_registry_digest.as_ref().map(|digest| digest.len()),
        };
        if let Some(fault) = archive_fault(ask) {
            return Err(invalid_request_status(match fault {
                ArchiveFault::EndsBeforeStart => "adapter sealed changes cursor is above the requested cut",
                ArchiveFault::OwnerAtEpoch => "an owner archive has no writer epoch",
                ArchiveFault::OwnerIndexed => "an owner archive selects rows in one table",
                ArchiveFault::Digest => "a registry digest names an indexed selection and is 32 bytes",
            }));
        }
        let expected_registry_digest = request.expected_registry_digest.map(|digest| {
            let mut array = [0; 32];
            array.copy_from_slice(digest.as_ref());
            array
        });
        let range = SealedChangeRange { database, after, through,
            limit_groups: request.limit_groups, indexed: interests.is_indexed(), owner_scoped: owner_scope.is_some(),
            pin_id };
        Ok(Self { range, interests, owner_scope, expected_registry_digest, work: Default::default() })
    }
}

impl TryFrom<proto::SealedReadRequest> for DecodedSealedRead {
    type Error = SealedReadDecodeError;

    fn try_from(request: proto::SealedReadRequest) -> std::result::Result<Self, Self::Error> {
        use SealedReadDecodeError::{InvalidPredicate, Malformed};
        refuse_audit_proof(request.require_audit_proof).map_err(Malformed)?;
        request.check_bytes(request.encoded_len()).map_err(Malformed)?;
        let database = database(&request.database_id).map_err(Malformed)?;
        require(!request.queries.is_empty(), "a sealed read names at least one query").map_err(Malformed)?;
        require_at_most(request.queries.len(), rtdb_typed::model::MAX_QUERIES, proto::refusal::LimitKind::BatchSize, "a read names at most 64 queries").map_err(Malformed)?;
        for query in &request.queries {
            match &query.shape {
                Some(proto::query::Shape::Fuse(fuse)) => {
                    for component in &fuse.components { table(component.table.as_ref()).map_err(Malformed)?; }
                }
                Some(proto::query::Shape::SpatialJoin(proto::query::SpatialJoin { right, .. })
                    | proto::query::Shape::NearestJoin(proto::query::NearestJoin { right, .. })) => {
                    table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref())).map_err(Malformed)?;
                    table(right.as_ref().and_then(|right| right.table.as_ref())).map_err(Malformed)?;
                }
                Some(_) => { table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref())).map_err(Malformed)?; }
                None => return Err(Malformed(invalid_request_status("a query names its shape"))),
            }
        }
        require(data_step::max_page_bytes_valid(request.max_page_bytes), "max_page_bytes must be positive").map_err(Malformed)?;
        let queries = typed_wire::queries(&request.queries).map_err(|status| InvalidPredicate(database, proto::refusal::InvalidPredicateDetail::from_status(status)))?;
        Ok(Self {
            database,
            at: present("sealed_read.at", request.at).map_err(field_refused).map_err(Malformed)?,
            queries,
            work: request.report_work.into(),
            max_page_bytes: request.max_page_bytes,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CensusQuery {
    pub database: DatabaseId,
    pub expected_head_version: Option<NonZeroU64>,
    pub final_at: Option<Timestamp>,
}

/// The batch of a census as it is admitted before the right of the caller is judged. It says nothing about the ids.
#[derive(Clone, Copy, Debug)]
pub struct CensusBatch<'a>(&'a [proto::LogicalCensusQuery]);

impl<'a> TryFrom<&'a proto::LogicalCensusRequest> for CensusBatch<'a> {
    type Error = Status;

    fn try_from(request: &'a proto::LogicalCensusRequest) -> std::result::Result<Self, Status> {
        const SIZE: &str = "a logical census names 1 to 1024 databases";
        require(!request.databases.is_empty(), SIZE)?;
        require_at_most(request.databases.len(), MAX_HEADS, proto::refusal::LimitKind::BatchSize, SIZE)?;
        let mut ids = BTreeSet::new();
        for query in &request.databases {
            require(ids.insert(query.database_id.as_ref()), "a logical census names each database once")?;
        }
        Ok(Self(&request.databases))
    }
}

impl CensusBatch<'_> {
    /// The answer to a caller that may read no census at all: each entry is refused, whatever its id is.
    pub fn refused(self, reason: &proto::refusal::Reason) -> Vec<proto::LogicalCensusEntry> {
        self.0.iter().map(|query| proto::LogicalCensusEntry {
            database_id: query.database_id.clone(),
            outcome: Some(proto::logical_census_entry::Outcome::Refusal(proto::Refusal::for_verb(
                Verb::LogicalCensus, reason.clone(), true,
            ))),
        }).collect()
    }
}

#[derive(Debug)]
pub struct DecodedCensusRequest(pub Vec<CensusQuery>);

impl TryFrom<CensusBatch<'_>> for DecodedCensusRequest {
    type Error = Status;

    fn try_from(batch: CensusBatch<'_>) -> std::result::Result<Self, Status> {
        let mut queries = Vec::with_capacity(batch.0.len());
        for query in batch.0 {
            let database = measured(&query.database_id)?;
            let expected_head_version = query.expected_head_version.map(|version| NonZeroU64::new(version)
                .ok_or_else(|| invalid_request_status("a logical census names a positive head version"))).transpose()?;
            queries.push(CensusQuery { database, expected_head_version, final_at: query.final_at_micros.map(Timestamp) });
        }
        Ok(Self(queries))
    }
}

/// Footprint lookup preserves a malformed identity in its own refusal entry.
#[derive(Debug, PartialEq, Eq)]
pub enum FootprintQuery {
    Database(DatabaseId),
    InvalidIdentity(Bytes),
}

#[derive(Debug)]
pub struct DecodedFootprintRequest(pub Vec<FootprintQuery>);

impl TryFrom<&proto::RetainedFootprintRequest> for DecodedFootprintRequest {
    type Error = Status;

    fn try_from(request: &proto::RetainedFootprintRequest) -> std::result::Result<Self, Status> {
        require_at_most(request.databases.len(), MAX_HEADS, proto::refusal::LimitKind::BatchSize, "a retained footprint read names at most 1024 databases")?;
        let mut ids = BTreeSet::new();
        let mut queries = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            require(ids.insert(query.database_id.as_ref()), "a retained footprint read names each database once")?;
            let database = measured(&query.database_id).ok()
                .map_or_else(|| FootprintQuery::InvalidIdentity(query.database_id.clone()), FootprintQuery::Database);
            queries.push(database);
        }
        Ok(Self(queries))
    }
}

#[derive(Debug)]
pub struct PendingDueRange {
    pub table: Option<TableRef>,
    pub start: Bytes,
    pub end: Option<Bytes>,
}

impl TryFrom<proto::KeyRange> for PendingDueRange {
    type Error = Status;

    fn try_from(range: proto::KeyRange) -> std::result::Result<Self, Status> {
        let table = range.table.map(|wire| -> std::result::Result<_, Status> {
            table(Some(&wire))?;
            Ok(TableRef::new(wire.schema, wire.name))
        }).transpose()?;
        require(range.end.as_ref().is_none_or(|end| range.start < *end),
            "adapter key range must have increasing endpoints")?;
        Ok(Self { table, start: range.start, end: range.end })
    }
}

#[derive(Debug)]
pub struct DecodedPendingRowDues {
    pub database: DatabaseId,
    pub range: Option<PendingDueRange>,
    pub continuation: Option<Bytes>,
    /// The window of the placement coordinate the read is scoped to (SHARD-v2 R78); every coordinate when absent.
    pub place_hash: Option<rtdb_domain::cell::KeyHashRange>,
    /// The one owner the read is scoped to (SHARD-v2 R78); every owner when absent.
    pub owner: Option<u32>,
    /// The watermark of an earlier page to resume after at any cut (SHARD-v2 R78); never with a continuation.
    pub watermark: Option<Bytes>,
    pub limit: usize,
}

// Size the two protobuf envelopes with the longest input to the fired-key codec. Zero bytes
// exercise its longest escaping. Both components of a typed table name fit MAX_NAME_BYTES.
static PENDING_DUE_RESUME_BYTES: LazyLock<(usize, usize)> = LazyLock::new(|| {
    let name = "\0".repeat(rtdb_typed::model::MAX_NAME_BYTES);
    let row = RowAddress {
        table: TableRef::new(&name, &name),
        row_key: vec![0; MAX_ROW_DEADLINE_KEY_BYTES],
    };
    let after = Bytes::from(FiredKey::new(&row, 0, uuid::Uuid::nil()).into_bytes());
    let selection_digest = Bytes::from_static(&[0; 32]);
    let cursor = proto::PendingRowDuesCursor {
        selection_digest: selection_digest.clone(), fired_root: Bytes::from_static(&[0; 32]),
        through: u64::MAX, writer_epoch: u64::MAX, terminal: true, after: after.clone(),
    };
    let watermark = proto::PendingRowDuesWatermark { selection_digest, through: u64::MAX, after };
    let overhead = rtdb_database::read_tokens::PENDING_DUES_TOKEN_OVERHEAD + 1;
    (cursor.encoded_len() + overhead, watermark.encoded_len() + overhead)
});

impl TryFrom<proto::PendingRowDuesRequest> for DecodedPendingRowDues {
    type Error = Status;

    fn try_from(request: proto::PendingRowDuesRequest) -> std::result::Result<Self, Status> {
        let database = database(&request.database_id)?;
        let range = request.range.map(PendingDueRange::try_from).transpose()?;
        let limit = admit_page_limit(request.limit, DEFAULT_FIRED_PAGE_SIZE, MAX_FIRED_PAGE_SIZE,
            "invalid pending row due page size")?;
        let (cursor_bytes, watermark_bytes) = *PENDING_DUE_RESUME_BYTES;
        require_token(request.continuation.as_ref(), cursor_bytes, "invalid pending row due continuation")?;
        require_token(request.watermark.as_ref(), watermark_bytes, "invalid pending row due watermark")?;
        require_pair(request.continuation.is_some(), Bound::Excludes, request.watermark.is_some(),
            "a pending row due read resumes from a continuation or a watermark, not both")?;
        let place_hash = request.place_hash.map(|window| {
            let start = present("pending_row_dues.place_hash.start", window.start).map_err(field_refused)?;
            rtdb_domain::cell::KeyHashRange::new(start, window.end).ok_or_else(|| invalid_request_status(
                "pending row due place hash window must be increasing within the placement coordinate"))
        }).transpose()?;
        let owner = request.owner;
        Ok(Self { database, range, continuation: request.continuation, place_hash, owner, watermark: request.watermark, limit })
    }
}

pub struct DecodedReactionDebt {
    pub database: DatabaseId,
    pub place: rtdb_typed::submit::reaction::ReactionDebtSelection,
}

impl TryFrom<proto::ReactionDebtRequest> for DecodedReactionDebt {
    type Error = Status;

    fn try_from(request: proto::ReactionDebtRequest) -> std::result::Result<Self, Status> {
        use rtdb_typed::submit::reaction::{ReactionDebtSelection, reaction_id};

        let database = database(&request.database_id)?;
        let table = typed_wire::table(request.table.as_ref())?;
        let id = reaction_id(&request.reaction_id)
            .ok_or_else(|| invalid_request_status("Reaction debt requires a nonzero reaction UUID"))?;
        let place = ReactionDebtSelection::new(table.table_ref(), &request.place, id)
            .ok_or_else(|| invalid_request_status("Reaction debt requires a valid exact place"))?;
        Ok(Self { database, place })
    }
}

/// The database of a footprint read. No database has the all-zero id, so it names a mistake of the caller and not a database
/// that is not the caller's.
fn measured(bytes: &[u8]) -> std::result::Result<DatabaseId, Status> {
    let database = database(bytes)?;
    require(database != DatabaseId([0; 16]), "a footprint read names a database id that is not zero")?;
    Ok(database)
}

pub fn database(bytes: &[u8]) -> std::result::Result<DatabaseId, Status> {
    rtdb_wire::admission_rule::exact_bytes::<16>(bytes).map(DatabaseId)
        .ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))
}

/// Whether the query, a component of its fusion or the right side of its spatial or nearest join reads over staged edits.
fn stages(query: &proto::Query) -> bool {
    let child_staged = match &query.shape {
        Some(proto::query::Shape::Fuse(fuse)) => fuse.components.iter().any(|component| component.staged.is_some()),
        Some(proto::query::Shape::SpatialJoin(join)) => join.right.as_ref().is_some_and(|right| right.staged.is_some()),
        Some(proto::query::Shape::NearestJoin(join)) => join.right.as_ref().is_some_and(|right| right.staged.is_some()),
        _ => false,
    };
    data_step::query_has_staged_edits(query.staged.is_some(), child_staged)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scratch_reuses_small_buffers_without_aliasing_nested_frames() {
        let ptr = with_scratch(|outer| {
            outer.extend_from_slice(b"outer");
            with_scratch(|inner| inner.extend_from_slice(b"inner"));
            assert_eq!(outer, b"outer");
            outer.as_ptr()
        });
        with_scratch(|next| {
            assert!(next.is_empty());
            assert_eq!(next.as_ptr(), ptr);
            next.resize(65537, 0);
        });
        with_scratch(|next| assert_eq!(next.capacity(), 0));
    }

    fn nested_fields(tags: &[u32], body: &[u8]) -> Bytes {
        use prost::encoding::{WireType, encode_key, encode_varint};

        tags.iter().rev().fold(Bytes::copy_from_slice(body), |body, &tag| {
            let mut field = Vec::new();
            encode_key(tag, WireType::LengthDelimited, &mut field);
            encode_varint(body.len() as u64, &mut field);
            field.extend_from_slice(&body);
            field.into()
        })
    }

    fn assert_retired_generation_attachment_is_refused<M: Name + Default>(tags: &[u32]) {
        let unit = proto::GenerationUnit { protection: Bytes::from_static(&[7; 32]), generation: Some(9) };
        let old_field = nested_fields(&[4], &unit.encode_to_vec());
        let frame = nested_fields(tags, &old_field);
        assert!(M::decode(frame.clone()).is_ok());
        let status = decode_checked_request::<M>(frame, &DecodeMemory::alone()).err().unwrap();
        let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
        assert!(matches!(refusal.reason.as_ref(), Some(proto::refusal::Reason::InvalidRequest(_))));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn retired_generation_attachment_refuses_all_write_carriers() {
        for tags in [&[5, 3][..], &[5, 22, 1], &[6, 3, 3], &[6, 3, 22, 1]] {
            assert_retired_generation_attachment_is_refused::<proto::SubmitRequest>(tags);
        }
        for tags in [&[5, 2, 3][..], &[5, 3, 3, 22, 1]] {
            assert_retired_generation_attachment_is_refused::<proto::AdmitPublicationPartRequest>(tags);
        }
        for tags in [&[6, 2, 22, 1][..], &[6, 3, 3, 3]] {
            assert_retired_generation_attachment_is_refused::<proto::PublishRequest>(tags);
        }
    }

    fn assert_retired_field_is_refused<M: Name + Default>(tags: &[u32]) {
        assert_retired_frame_is_refused::<M>(nested_fields(tags, &[]));
    }

    fn assert_retired_frame_is_refused<M: Name + Default>(frame: Bytes) {
        assert!(M::decode(frame.clone()).is_ok());
        let status = decode_checked_request::<M>(frame, &DecodeMemory::alone()).err().unwrap();
        let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
        assert!(matches!(refusal.reason.as_ref(), Some(proto::refusal::Reason::InvalidRequest(_))));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn retired_operator_selectors_are_refused_before_prost() {
        use rtdb_adapter_api::operator::v1 as operator;

        assert_retired_frame_is_refused::<proto::SwapFenceLineageRequest>(Bytes::from_static(&[0x20, 1]));
        assert_retired_frame_is_refused::<proto::SwapFenceLineageRequest>(nested_fields(&[5], &[7; 32]));
        let pool = nested_fields(&[1], b"pool-a");
        assert_retired_frame_is_refused::<operator::ReadGrantRootsRequest>(pool.clone());
        assert_retired_frame_is_refused::<operator::RegisterGrantRootRequest>(pool.clone());
        assert_retired_frame_is_refused::<operator::RemoveGrantRootRequest>(pool.clone());
        assert_retired_frame_is_refused::<operator::WidenGrantRootRequest>(pool);
    }

    #[test]
    fn retired_custody_fields_refuse_all_write_carriers() {
        for tags in [&[24][..], &[25], &[26], &[5, 23], &[6, 3, 23], &[5, 1, 7, 2], &[6, 3, 1, 7, 3]] {
            assert_retired_field_is_refused::<proto::SubmitRequest>(tags);
        }
        for tags in [&[5, 7][..], &[5, 2, 23], &[5, 3, 3, 1, 7, 3]] {
            assert_retired_field_is_refused::<proto::AdmitPublicationPartRequest>(tags);
        }
        for tags in [&[6, 7][..], &[12], &[13], &[6, 3, 3, 23], &[6, 2, 1, 7, 2]] {
            assert_retired_field_is_refused::<proto::PublishRequest>(tags);
        }
    }

    #[test]
    fn the_joint_revision_refuses_retired_state_fields_before_prost_decodes_them() {
        for tags in [
            &[15][..], &[16], &[17], &[19], &[23], &[5, 19, 4], &[5, 19, 7], &[6, 5],
            &[5, 1, 3, 20, 6, 4], &[6, 3, 10, 2, 3, 20, 6, 5],
        ] {
            assert_retired_field_is_refused::<proto::SubmitRequest>(tags);
        }
        for tags in [&[6][..], &[7], &[5, 2, 19, 7], &[5, 3, 5], &[5, 2, 10, 2, 3, 20, 6, 4]] {
            assert_retired_field_is_refused::<proto::AdmitPublicationPartRequest>(tags);
        }
        for tags in [&[5][..], &[7], &[9], &[10], &[6, 3, 3, 19, 7], &[6, 3, 5], &[6, 2, 1, 3, 20, 6, 5]] {
            assert_retired_field_is_refused::<proto::PublishRequest>(tags);
        }
    }

    #[test]
    fn retired_cell_operands_are_refused_before_prost() {
        use rtdb_adapter_api::cell::v1 as cell;
        assert_retired_field_is_refused::<cell::CreateRequest>(&[12]);
        assert_retired_field_is_refused::<cell::ForkRequest>(&[15]);
        assert_retired_field_is_refused::<cell::ForkRequest>(&[14, 11]);
        assert_retired_field_is_refused::<cell::RestoreRequest>(&[7]);
        let request = cell::CreateRequest { custody_edep: Some(0), class: cell::DatabaseClass::Data.into(), ..Default::default() };
        assert_eq!(decode_checked_request::<cell::CreateRequest>(request.encode_to_vec().into(), &DecodeMemory::alone()).unwrap().custody_edep, Some(0));
    }

    #[test]
    fn retired_escrow_fields_are_refused_before_prost() {
        use rtdb_adapter_api::cell::v1 as cell;

        assert_retired_field_is_refused::<cell::CreateRequest>(&[14]);
        assert_retired_field_is_refused::<proto::SubmitRequest>(&[6, 3, 19]);
        assert_retired_field_is_refused::<proto::SubmitRequest>(&[6, 3, 27]);
    }

    #[test]
    fn retired_owner_scope_field_is_refused_before_feed_admission() {
        let live = nested_fields(&[1, 10, 4], &[]);
        let sealed = nested_fields(&[12, 4], &[]);
        assert!(proto::ChangesCommand::decode(live.clone()).is_ok());
        assert!(proto::SealedChangesRequest::decode(sealed.clone()).is_ok());
        for status in [
            decode_checked_request::<proto::ChangesCommand>(live, &DecodeMemory::alone()).unwrap_err(),
            decode_read_frame::<proto::SealedChangesRequest>(sealed, &DecodeMemory::alone()).unwrap_err(),
        ] {
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert!(matches!(refusal.reason.as_ref(), Some(proto::refusal::Reason::InvalidRequest(_))));
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        }
    }

    #[test]
    fn repeated_generation_attachment_survives_write_frame_admission() {
        let unit = proto::GenerationUnit { protection: Bytes::from_static(&[7; 32]), generation: Some(9) };
        let put = proto::Put { generation_units: vec![unit], ..Default::default() };
        let mut frame = nested_fields(&[5, 3], &put.encode_to_vec()).to_vec();
        let old_field = nested_fields(&[4], &put.generation_units[0].encode_to_vec());
        frame.extend_from_slice(&nested_fields(&[10, 2], &old_field));
        let decoded = decode_checked_request::<proto::SubmitRequest>(frame.into(), &DecodeMemory::alone()).unwrap();
        assert_eq!(decoded.mutations[0].op.as_ref(), Some(&proto::mutation::Op::Put(put)));
        assert_eq!(decoded.rows[0].arrow_ipc, old_field);
    }

    #[test]
    fn a_signed_cut_omits_only_the_genesis_of_the_segment_the_caller_holds() {
        let ask = |held: &'static [u8]| {
            let request = proto::ReadRequest {
                identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
                signed_cut: Some(proto::SignedCutRequest { held_segment: Bytes::from_static(held) }), ..Default::default()
            };
            DecodedRead::try_from(&request).map(|decoded| decoded.signed_cut.unwrap())
        };
        let signed = proto::SignedCut {
            segment_id: Bytes::from_static(&[3; 16]), genesis: Bytes::from_static(b"genesis"), seal: Bytes::from_static(b"seal"),
            frame: Some(proto::FrameEvidence { header: Bytes::from_static(b"header"), ..Default::default() }),
        };
        assert_eq!(ask(&[]).unwrap().without_held(signed.clone()), signed);
        assert_eq!(ask(&[4; 16]).unwrap().without_held(signed.clone()), signed);
        let short = ask(&[3; 16]).unwrap().without_held(signed.clone());
        assert_eq!(short, proto::SignedCut { genesis: Bytes::new(), ..signed });
        assert!(ask(&[3; 15]).is_err());
        assert!(DecodedRead::try_from(&proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() }).unwrap().signed_cut.is_none());
    }

    #[test]
    fn read_index_binds_an_optional_database_and_round_trips_the_admitted_ask() {
        let database = DatabaseId([6; 16]);
        let mut wire = proto::ReadIndexRequest {
            database: "orders".into(),
            identity: Some(proto::read_index_request::Identity::DatabaseId(crate::protocol::database::to_wire(database))),
            writer_epoch: Some(12),
            want_signed_cut: true,
        };
        let decoded = DecodedReadIndex::try_from(wire.clone()).unwrap();
        assert_eq!(decoded.to_wire(), wire);
        assert_eq!(decoded.require_database(database), Ok(()));
        let rebound = DatabaseId([7; 16]);
        assert_eq!(decoded.require_database(rebound), Err(crate::protocol::database::rebound(rebound)));
        wire.identity = Some(proto::read_index_request::Identity::ByName(proto::Empty {}));
        assert_eq!(DecodedReadIndex::try_from(wire.clone()).unwrap().require_database(rebound), Ok(()));
        wire.identity = Some(proto::read_index_request::Identity::DatabaseId(Bytes::from_static(&[6; 15])));
        assert!(DecodedReadIndex::try_from(wire.clone()).is_err());
        wire.identity = None;
        assert!(DecodedReadIndex::try_from(wire).is_err(), "silence names no database");
    }

    #[test]
    fn erase_status_decodes_the_position_and_preserves_receipt_identity() {
        let erasure = rtdb_typed::submit::erasure_id(Version(12), 7);
        let mut request = proto::EraseStatusRequest {
            database_id: Bytes::from_static(&[6; 16]), erasure: Bytes::copy_from_slice(&erasure),
            ..Default::default()
        };
        assert!(DecodedEraseStatus::try_from(&request).is_err(), "a request that says nothing of the writer");
        request.bound = Some(proto::erase_status_request::Bound::AnyEpoch(proto::Empty {}));
        let decoded = DecodedEraseStatus::try_from(&request).unwrap();
        assert_eq!(decoded.database, DatabaseId([6; 16]));
        assert_eq!(decoded.operation, Some((Version(12), 7)));

        request.erasure = Bytes::from_static(&[0; 16]);
        assert_eq!(DecodedEraseStatus::try_from(&request).unwrap().operation, None);
        request.erasure = Bytes::from_static(&[0; 15]);
        assert!(DecodedEraseStatus::try_from(&request).is_err());
    }

    #[test]
    fn feed_cursor_distinguishes_genesis_from_absence_and_retains_the_partial_event() {
        let event = proto::ChangeEventPosition { event_key: Bytes::from_static(&[7; 32]), interest: 19 };
        for event in [None, Some(event)] {
            for position in [0, u64::MAX] {
                let cursor = FeedCursor { position, event: event.clone() };
                let wire = proto::ChangeCursor::from(cursor.clone());
                assert_eq!(wire.position, Some(position));
                assert_eq!(wire.event, event);
                let decoded = proto::ChangeCursor::decode(wire.encode_to_vec().as_slice()).unwrap();
                assert_eq!(FeedCursor::try_from(decoded).unwrap(), cursor);
            }
            let missing = proto::ChangeCursor { position: None, event };
            assert!(FeedCursor::try_from(missing).unwrap_err().message().contains("change_cursor.position"));
        }
    }

    #[test]
    fn changes_open_binds_the_partial_cursor_limits_and_page_seal() {
        let event = proto::ChangeEventPosition { event_key: Bytes::from_static(&[8; 32]), interest: 9 };
        let mut open = proto::ChangesOpen {
            database: "orders".into(),
            database_id: Bytes::from_static(&[6; 16]),
            after: 12,
            limit_groups: 3,
            event_pages: Some(proto::ChangePageOptions {
                after: Some(event.clone()), limit_events: 9, limit_bytes: 4096,
            }),
            cursor_pin_id: Some(0),
            cursor_account: None,
            owner_scope: None,
            until: Some(proto::changes_open::Until::of(None)),
            pin_id: None,
            holds_nothing: false,
            require_seal_evidence: true,
        };
        let admitted = DecodedChangesOpen::try_from(&open).unwrap();
        assert_eq!(admitted.name, "orders");
        assert_eq!(admitted.database, DatabaseId([6; 16]));
        assert_eq!(admitted.starting, FeedCursor { position: 12, event: Some(event) });
        assert!(FeedCursor::try_from(proto::ChangeCursor { position: None, event: None }).is_err());
        assert_eq!(admitted.limit_groups, 3);
        assert_eq!(admitted.event_limits, Some(ChangeLimits { groups: 0, events: 9, bytes: 4096 }));
        assert_eq!(admitted.cursor_pin_id, Some(0));
        open.cursor_account = Some(proto::PinAccount::default());
        assert!(DecodedChangesOpen::try_from(&open).is_err());
        open.cursor_account.as_mut().unwrap().holder = Bytes::from_static(b"cursors");
        open.cursor_pin_id = None;
        assert!(DecodedChangesOpen::try_from(&open).is_err());
        open.cursor_pin_id = Some(0);
        open.cursor_account = None;
        assert!(admitted.cut_evidence);

        open.after = 0;
        assert!(DecodedChangesOpen::try_from(&open).is_err());
        open.after = 12;
        open.event_pages.as_mut().unwrap().after.as_mut().unwrap().event_key = Bytes::from_static(&[8; 31]);
        assert!(DecodedChangesOpen::try_from(&open).is_err());
        open.event_pages = None;
        open.require_seal_evidence = false;
        assert!(!DecodedChangesOpen::try_from(&open).unwrap().cut_evidence);
        open.until = None;
        assert_eq!(DecodedChangesOpen::try_from(&open).err().unwrap().message(), "changes_open.until is missing", "a feed says that it has no end");
    }

    #[test]
    fn changes_open_binds_a_named_pin_without_enrolling_a_cursor_pin() {
        let mut open = proto::ChangesOpen {
            database_id: Bytes::from_static(&[6; 16]), after: 12, until: Some(proto::changes_open::Until::of(Some(19))), pin_id: Some(27),
            ..Default::default()
        };
        let admitted = DecodedChangesOpen::try_from(&open).unwrap();
        assert_eq!(admitted.pin_id, Some(27));
        open.cursor_pin_id = Some(27);
        assert!(DecodedChangesOpen::try_from(&open).is_err());
    }

    #[test]
    fn a_reader_who_holds_nothing_continues_no_earlier_feed() {
        let open = proto::ChangesOpen {
            database_id: Bytes::from_static(&[6; 16]), after: 12, holds_nothing: true, until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
        };
        assert!(DecodedChangesOpen::try_from(&open).unwrap().holds_nothing);
        let pages = |after| Some(proto::ChangePageOptions { after, limit_events: 9, limit_bytes: 4096 });
        assert!(DecodedChangesOpen::try_from(&proto::ChangesOpen { event_pages: pages(None), pin_id: Some(27), ..open.clone() }).is_ok());
        let inside = proto::ChangeEventPosition { event_key: Bytes::from_static(&[8; 32]), interest: 9 };
        let scope = proto::OwnerScope {
            table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
            cells: Some(proto::CellWindow { start: Some(5), end: Some(9) }), owner_hint: Some(2),
        };
        for refused in [
            proto::ChangesOpen { event_pages: pages(Some(inside)), ..open.clone() },
            proto::ChangesOpen { cursor_pin_id: Some(27), ..open.clone() },
            proto::ChangesOpen { owner_scope: Some(scope), ..open },
        ] {
            assert!(DecodedChangesOpen::try_from(&refused).is_err());
            assert!(DecodedChangesOpen::try_from(&proto::ChangesOpen { holds_nothing: false, ..refused }).is_ok());
        }
    }

    #[test]
    fn changes_open_decodes_a_certified_owner_scope_with_an_existing_pin() {
        let mut open = proto::ChangesOpen {
            database: "orders".into(), database_id: Bytes::from_static(&[6; 16]), after: 12, pin_id: Some(27),
            owner_scope: Some(proto::OwnerScope {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                cells: Some(proto::CellWindow { start: Some(5), end: Some(9) }), owner_hint: Some(2),
            }),
            until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default()
        };
        let decoded = DecodedChangesOpen::try_from(&open).unwrap();
        assert_eq!(decoded.pin_id, Some(27));
        assert!(decoded.cut_evidence);
        let scope = decoded.owner_scope.unwrap();
        assert_eq!(scope.cells, rtdb_domain::cell::CellRange::new(5, Some(9)).unwrap());
        assert_eq!(scope.hint, Some(2));

        open.pin_id = None;
        open.cursor_pin_id = Some(27);
        assert!(DecodedChangesOpen::try_from(&open).is_err());
    }

    #[test]
    fn live_read_decodes_scope_evidence_and_wait_from_one_selector() {
        let database = DatabaseId([6; 16]);
        let mut request = proto::ReadRequest {
            database: "orders".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&database.0))),
            writer_epoch: Some(5),
            selector: ReadAt::Exact(12).to_wire(),
            wait_millis: u32::MAX,
            ..Default::default()
        };
        let exact = DecodedRead::try_from(&request).unwrap();
        assert_eq!(exact.database, Some(database));
        assert_eq!(exact.writer_epoch, Some(5));
        assert_eq!(exact.at, ReadAt::Exact(12));
        assert!(exact.cut_evidence);
        assert_eq!(exact.wait, crate::protocol::fields::MAX_READ_WAIT);
        assert!(exact.queries.unwrap().is_empty());

        request.selector = ReadAt::Speculative.to_wire();
        assert!(!DecodedRead::try_from(&request).unwrap().cut_evidence);
        request.require_cut_evidence = true;
        assert!(DecodedRead::try_from(&request).is_err());
        request.require_cut_evidence = false;
        request.signed_cut = Some(proto::SignedCutRequest::default());
        assert!(DecodedRead::try_from(&request).is_err(), "no writer signs a speculative head");
        request.signed_cut = None;
        request.identity = Some(proto::read_request::Identity::ByName(proto::Empty {}));
        assert!(DecodedRead::try_from(&request).is_err(), "a named position needs the id");
        request.selector = None;
        assert_eq!(DecodedRead::try_from(&request).unwrap().database, None);
        request.identity = None;
        assert!(DecodedRead::try_from(&request).is_err(), "silence names no database");
    }

    #[test]
    fn live_read_exact_cut_mismatch_returns_a_definite_ranked_continuation_refusal() {
        use rtdb_typed::{model::F64, query::{RankedCursor, RankedPosition}};
        use rtdb_value::{coord::Cut, error::{ConflictKind, Kind}};

        let cursor = typed_wire::ranked_cursor_to_wire(&RankedCursor {
            cut: Cut::new([6; 16], 12),
            generation: [2; 32],
            ranking: [3; 32],
            position: RankedPosition {
                table: None,
                score: F64(0.75), cell: 0, id: b"a".to_vec(), place: b"tenant".to_vec(),
                version: Version(11), ordinal: 7, valid_from: -10,
            },
        });
        let request = proto::ReadRequest {
            database: "orders".into(),
            identity: Some(proto::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&[6; 16]))),
            selector: ReadAt::Exact(13).to_wire(),
            queries: vec![proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                    ..Default::default()
                }),
                shape: Some(proto::query::Shape::Text(proto::query::Text {
                    after: Some(cursor), ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let Err(status) = DecodedRead::try_from(&request) else { panic!("cursor names another cut"); };
        let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        assert!(matches!(refusal.reason, Some(proto::refusal::Reason::RankedContinuationStale(_))));
        let anomaly = rtdb_wire::grpc::decode_status_anomaly(&status).unwrap();
        assert_eq!(anomaly.kind, Kind::Conflict(ConflictKind::RankedContinuationStale));
    }

    #[test]
    fn both_floor_requests_decode_the_database_identity() {
        let database_id = [11; 16].to_vec().into();
        let retained = proto::RetainedFloorRequest { database_id, ..Default::default() };
        assert_eq!(DecodedFloorRequest::try_from(retained).unwrap().0, DatabaseId([11; 16]));
        let restorable = proto::RestorableFloorsRequest { database_id: vec![7; 15].into(), ..Default::default() };
        assert_eq!(DecodedFloorRequest::try_from(restorable).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_footprint_read_of_the_zero_id_is_a_mistake_and_not_an_unknown_database() {
        let zero = Bytes::from_static(&[0; 16]);
        let retained = proto::RetainedFloorRequest { database_id: zero.clone() };
        let restorable = proto::RestorableFloorsRequest { database_id: zero.clone() };
        for refused in [DecodedFloorRequest::try_from(retained), DecodedFloorRequest::try_from(restorable)] {
            assert_eq!(refused.unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        let footprints = proto::RetainedFootprintRequest {
            databases: vec![proto::HeadQuery { database_id: zero.clone(), incarnation_name: None }],
        };
        assert_eq!(DecodedFootprintRequest::try_from(&footprints).unwrap().0, [FootprintQuery::InvalidIdentity(zero.clone())]);
        let census = [proto::LogicalCensusQuery { database_id: zero, expected_head_version: Some(1), final_at_micros: None }];
        assert_eq!(DecodedCensusRequest::try_from(CensusBatch(&census)).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn pending_dues_decode_the_table_and_half_open_range() {
        let mut request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[8; 16]),
            range: Some(proto::KeyRange {
                table: Some(proto::Table { schema: "app".into(), name: "leases".into() }),
                start: Bytes::from_static(b"a"),
                end: Some(Bytes::from_static(b"c")),
            }),
            ..Default::default()
        };
        let decoded = DecodedPendingRowDues::try_from(request.clone()).unwrap();
        assert_eq!(decoded.database, DatabaseId([8; 16]));
        assert_eq!(decoded.limit, 64);
        let range = decoded.range.unwrap();
        assert_eq!(range.table, Some(TableRef::new("app", "leases")));
        assert_eq!(range.start.as_ref(), b"a");
        assert_eq!(range.end.as_deref(), Some(b"c".as_slice()));
        assert!(decoded.place_hash.is_none() && decoded.owner.is_none() && decoded.watermark.is_none());
        request.range.as_mut().unwrap().end = Some(Bytes::from_static(b"a"));
        assert_eq!(DecodedPendingRowDues::try_from(request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    /// SHARD-v2 R78 (written unrun): the owner, the placement-coordinate window and the watermark decode; a window that is
    /// empty or leaves the coordinate, an empty or oversized watermark, and a watermark beside a continuation are refused.
    #[test]
    fn pending_dues_decode_the_owner_the_coordinate_window_and_the_watermark() {
        let request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[8; 16]),
            place_hash: Some(proto::PlaceHashRange { start: Some(4), end: 1 << 32 }),
            owner: Some(3),
            watermark: Some(Bytes::from_static(b"settled")),
            ..Default::default()
        };
        let decoded = DecodedPendingRowDues::try_from(request.clone()).unwrap();
        let window = decoded.place_hash.unwrap();
        assert_eq!((window.start(), window.end()), (4, 1 << 32));
        assert_eq!(decoded.owner, Some(3));
        assert_eq!(decoded.watermark.as_deref(), Some(b"settled".as_slice()));
        for refused in [
            proto::PendingRowDuesRequest { place_hash: Some(proto::PlaceHashRange { start: Some(4), end: 4 }), ..request.clone() },
            proto::PendingRowDuesRequest { place_hash: Some(proto::PlaceHashRange { start: Some(0), end: (1 << 32) + 1 }), ..request.clone() },
            proto::PendingRowDuesRequest { watermark: Some(Bytes::new()), ..request.clone() },
            proto::PendingRowDuesRequest { watermark: Some(Bytes::from(vec![1; PENDING_DUE_RESUME_BYTES.1 + 1])), ..request.clone() },
            proto::PendingRowDuesRequest {
                watermark: None, continuation: Some(Bytes::from(vec![1; PENDING_DUE_RESUME_BYTES.0 + 1])), ..request.clone()
            },
            proto::PendingRowDuesRequest { continuation: Some(Bytes::from_static(b"c")), ..request.clone() },
        ] {
            assert_eq!(DecodedPendingRowDues::try_from(refused).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn sealed_read_decodes_queries_and_distinguishes_invalid_predicates() {
        let database = DatabaseId([6; 16]);
        let count = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                places: vec![Bytes::from_static(b"owners")],
                valid: Some(proto::ValidSelect { select: Some(proto::valid_select::Select::All(proto::Empty {})) }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            ..Default::default()
        };
        let mut request = proto::SealedReadRequest {
            database_id: Bytes::copy_from_slice(&database.0), at: Some(15), queries: vec![count], report_work: true, require_audit_proof: false, max_page_bytes: None,
        };
        let read = DecodedSealedRead::try_from(request.clone()).unwrap();
        assert_eq!(read.database, database);
        assert_eq!(read.at, 15);
        assert_eq!(read.queries.len(), 1);
        assert!(!read.queries[0].query.predicate.every_place());
        assert!(read.work.enabled());

        request.queries[0].predicate.as_mut().unwrap().places = (0..65u32)
            .map(|index| Bytes::copy_from_slice(&index.to_be_bytes())).collect();
        let wider = DecodedSealedRead::try_from(request.clone()).unwrap();
        assert_eq!(wider.queries[0].query.predicate.places.len(), 65);
        let live = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), queries: request.queries.clone(), ..Default::default() };
        assert_eq!(DecodedRead::try_from(&live).unwrap().queries.unwrap()[0].query.predicate.places.len(), 65);
        request.queries[0].predicate.as_mut().unwrap().filter = Some(proto::Filter::default());
        assert!(matches!(DecodedSealedRead::try_from(request.clone()), Err(SealedReadDecodeError::InvalidPredicate(id, cause)) if id == database && !cause.detail.is_empty()));
        request.queries[0].shape = None;
        assert!(matches!(DecodedSealedRead::try_from(request), Err(SealedReadDecodeError::Malformed(status))
            if status.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn typed_reads_refuse_the_whole_request_byte_budget() {
        use crate::protocol::status::decode_status_refusal;
        require_read_request_budget(READ_ENVELOPE_BYTES).unwrap();
        let query = proto::Query {
            predicate: Some(proto::Predicate {
                places: vec![Bytes::from(vec![1; READ_ENVELOPE_BYTES / 2])],
                ..Default::default()
            }),
            ..Default::default()
        };
        let queries = vec![query.clone(), query];
        let live = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), queries: queries.clone(), ..Default::default() };
        let Err(live) = DecodedRead::try_from(&live) else { panic!("oversized live request admitted") };
        let sealed = proto::SealedReadRequest { queries, ..Default::default() };
        let Err(SealedReadDecodeError::Malformed(sealed)) = DecodedSealedRead::try_from(sealed)
            else { panic!("oversized sealed request did not return a typed limit") };
        for error in [live, sealed] {
            let refusal = decode_status_refusal(&error).unwrap();
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
            assert!(matches!(refusal.reason, Some(proto::refusal::Reason::LimitExceeded(limit))
                if limit.kind() == proto::refusal::LimitKind::ReadRequestBytes
                    && limit.limit == Some(READ_ENVELOPE_BYTES as u64)));
        }
    }

    #[test]
    fn a_request_that_decodes_to_more_than_its_call_may_take_is_refused_before_it_is_decoded() {
        use crate::protocol::status::decode_status_refusal;

        let refusal = |status: Status| decode_status_refusal(&status).unwrap().reason;
        let memory = DecodeMemory::alone();
        let expected = refusal(status_from_anomaly(memory.charge(usize::MAX).err().unwrap(), RefusalEffect::NotApplied));
        // An empty mutation takes two bytes on the wire and some hundred in memory.
        let mutations: Bytes = [5 << 3 | 2, 0].repeat(4 << 20).into();
        assert_eq!(proto::SubmitRequest::decode(mutations.slice(..8)).unwrap().mutations.len(), 4);
        assert_eq!(refusal(decode_checked_request::<proto::SubmitRequest>(mutations, &memory).unwrap_err()), expected);

        let queries = |count| proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), queries: vec![proto::Query::default(); count], ..Default::default() }.encode_to_vec();
        assert!(decode_read_frame::<proto::ReadRequest>(queries(64).as_slice(), &memory).is_ok());
        let refused = decode_read_frame::<proto::ReadRequest>(queries(65).as_slice(), &memory).unwrap_err();
        assert!(matches!(refusal(refused), Some(proto::refusal::Reason::LimitExceeded(limit))
            if limit.kind() == proto::refusal::LimitKind::BatchSize && limit.limit == Some(64)));
    }

    #[test]
    fn read_frames_count_bytes_that_protobuf_discards() {
        use crate::protocol::status::decode_status_refusal;

        fn repeated_field<M: ReadFrame>(request: M) {
            let encoded = request.encode_to_vec();
            let mut payload = encoded.clone();
            payload.extend_from_slice(&encoded);
            assert!(payload.len() > READ_ENVELOPE_BYTES);
            assert!(M::decode(payload.as_slice()).unwrap().encoded_len() <= READ_ENVELOPE_BYTES);
            let Some(status) = decode_read_frame::<M>(payload.as_slice(), &DecodeMemory::alone()).err() else { panic!("oversized frame admitted") };
            let refusal = decode_status_refusal(&status).unwrap();
            assert!(matches!(refusal.reason, Some(proto::refusal::Reason::LimitExceeded(limit))
                if limit.kind() == proto::refusal::LimitKind::ReadRequestBytes));
        }

        repeated_field(proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), database: "x".repeat(READ_ENVELOPE_BYTES / 2), ..Default::default() });
        repeated_field(proto::SealedReadRequest { database_id: Bytes::from(vec![1; READ_ENVELOPE_BYTES / 2]), ..Default::default() });
    }

    #[test]
    fn section_credit_counts_only_the_exact_cursor_and_its_enclosing_delimiter() {
        for token in [0, 1, 100, 127, 128, 16_384] {
            for width in [None, Some(15), Some(16), Some(17)] {
                let mut read = proto::ReadRequest { queries: vec![proto::Query::default()], ..Default::default() };
                let bare = read.encoded_len();
                read.queries[0].section_after = Some(proto::SectionCursor {
                    cut: width.map(|n| proto::Cut { database_id: vec![1; n].into(), ..Default::default() }),
                    token: vec![2; token].into(),
                });
                let encoded = read.encode_to_vec();
                let received = proto::ReadRequest::decode(encoded.as_slice()).unwrap();
                let credit = received.resume_bytes();
                if width == Some(16) && token > 0 {
                    assert_eq!(credit, encoded.len() - bare);
                    assert!(received.check_bytes(READ_ENVELOPE_BYTES + credit).is_ok());
                } else {
                    assert_eq!(credit, 0);
                }
                assert!(received.check_bytes(READ_ENVELOPE_BYTES + credit + 1).is_err());
            }
        }
    }

    #[test]
    fn live_and_sealed_reads_admit_an_issued_section_cursor_above_the_query_budget() {
        use rtdb_index::read_token::TokenSealer;
        use rtdb_typed::query::{SectionCursor, SectionPosition};
        use rtdb_value::coord::Cut;

        let database = [2; 16];
        let position = SectionCursor {
            cut: Cut::new(database, 17), context: [3; 32],
            position: SectionPosition::Aggregate { next: vec![0; READ_ENVELOPE_BYTES] },
        };
        let key = [4; 32];
        let sealer = TokenSealer::new(database);
        let token = sealer.seal::<SectionCursorToken>(0, &key, &position.encode().unwrap()).unwrap().into_bytes();
        assert!(token.len() > READ_ENVELOPE_BYTES);
        let query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            section_after: Some(proto::SectionCursor {
                cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(&database), position: Some(17), time_micros: None }),
                token: token.into(),
            }),
            ..Default::default()
        };
        let live = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), queries: vec![query.clone()], ..Default::default() };
        let admitted = decode_read_frame::<proto::ReadRequest>(live.encode_to_vec().as_slice(), &DecodeMemory::alone()).unwrap();
        assert_eq!(DecodedRead::try_from(&admitted).unwrap().at, ReadAt::Exact(17));
        let returned = admitted.queries[0].section_after.as_ref().unwrap();
        let payload = sealer.open::<SectionCursorToken>(0, &key, &returned.token).unwrap();
        assert_eq!(SectionCursor::decode(&payload).unwrap(), position);

        let sealed = proto::SealedReadRequest {
            database_id: Bytes::copy_from_slice(&database), at: Some(17), queries: vec![query], ..Default::default()
        };
        let admitted = decode_read_frame::<proto::SealedReadRequest>(sealed.encode_to_vec().as_slice(), &DecodeMemory::alone()).unwrap();
        assert!(DecodedSealedRead::try_from(admitted).is_ok());

        let mut oversized = live;
        oversized.database = "x".repeat(READ_ENVELOPE_BYTES);
        assert!(decode_read_frame::<proto::ReadRequest>(oversized.encode_to_vec().as_slice(), &DecodeMemory::alone()).is_err());
    }

    #[test]
    fn family_credit_tracks_both_delimiters_and_never_stacks_with_sections() {
        for size in [0, 1, 125, 127, 128, MAX_FAMILY_SUBJECT_CURSOR_BYTES, MAX_FAMILY_SUBJECT_CURSOR_BYTES + 1] {
            let mut query = proto::Query {
                shape: Some(proto::query::Shape::FamilySubjects(Default::default())),
                ..Default::default()
            };
            let mut read = proto::ReadRequest { queries: vec![query.clone()], ..Default::default() };
            let bare = read.encoded_len();
            let Some(proto::query::Shape::FamilySubjects(scan)) = &mut query.shape else { unreachable!() };
            scan.after = vec![3; size].into();
            read.queries[0] = query.clone();
            let added = read.encoded_len() - bare;
            assert_eq!(read.resume_bytes(), if size <= MAX_FAMILY_SUBJECT_CURSOR_BYTES { added } else { 0 });
            read.queries.push(proto::Query::default());
            assert_eq!(read.resume_bytes(), 0);
            let before = read.queries[0].encoded_len();
            query.section_after = Some(proto::SectionCursor {
                cut: Some(proto::Cut { database_id: Bytes::from_static(&[5; 16]), ..Default::default() }),
                token: Bytes::from_static(b"section"),
            });
            read.queries = vec![query];
            assert_eq!(read.resume_bytes(), read.encoded_len() - bare - added);
            assert!(read.queries[0].encoded_len() > before);
        }
    }

    #[test]
    fn a_family_read_at_the_byte_limit_has_room_for_its_continuation() {
        let mut request = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
            database: "x".repeat(READ_ENVELOPE_BYTES),
            queries: vec![proto::Query {
                shape: Some(proto::query::Shape::FamilySubjects(proto::query::FamilySubjects {
                    subject: Bytes::from_static(&[1; 32]),
                    limit: 1,
                    work_budget: Some(proto::WorkBudget { member_visits: 1, rows_scanned: 1 }),
                    after: Bytes::new(),
                })),
                ..Default::default()
            }],
            ..Default::default()
        };
        let extra = request.encoded_len() - READ_ENVELOPE_BYTES;
        request.database.truncate(READ_ENVELOPE_BYTES - extra);
        assert_eq!(request.encoded_len(), READ_ENVELOPE_BYTES);
        let Some(proto::query::Shape::FamilySubjects(scan)) = &mut request.queries[0].shape else { unreachable!() };
        scan.after = Bytes::from(vec![1; MAX_FAMILY_SUBJECT_CURSOR_BYTES]);
        assert_eq!(request.encoded_len() - request.resume_bytes(), READ_ENVELOPE_BYTES);
        assert!(decode_read_frame::<proto::ReadRequest>(request.encode_to_vec().as_slice(), &DecodeMemory::alone()).is_ok());
        request.database.push('x');
        assert!(decode_read_frame::<proto::ReadRequest>(request.encode_to_vec().as_slice(), &DecodeMemory::alone()).is_err());
    }

    #[test]
    fn a_read_at_the_byte_limit_routes_by_its_cursor() {
        let mut request = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
            database: "x".repeat(READ_ENVELOPE_BYTES),
            queries: vec![proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                    ..Default::default()
                }),
                shape: Some(proto::query::Shape::Count(proto::Empty {})),
                section_after: Some(proto::SectionCursor {
                    cut: Some(proto::Cut { database_id: Bytes::from_static(&[2; 16]), position: Some(17), time_micros: None }),
                    token: Bytes::from_static(b"section"),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let overflow = request.encoded_len() - READ_ENVELOPE_BYTES;
        request.database.truncate(request.database.len() - overflow);
        assert_eq!(request.encoded_len(), READ_ENVELOPE_BYTES);
        let decoded = DecodedRead::try_from(&request).unwrap();
        assert_eq!(decoded.at, ReadAt::Exact(17));
        assert_eq!(decoded.database, Some(DatabaseId([2; 16])));
        assert!(decoded.queries.is_ok());
        assert!(request.selector.is_none() && request.named_database().is_none());
    }

    #[test]
    fn a_read_that_asks_for_audit_proofs_is_refused_whatever_else_it_asks() {
        use crate::protocol::status::decode_status_refusal;
        let query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Rows(proto::query::Rows::default())),
            ..Default::default()
        };
        let head = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), queries: vec![query.clone()], ..Default::default() };
        assert!(!DecodedRead::try_from(&head).unwrap().cut_evidence);
        let sealed = proto::SealedReadRequest {
            database_id: Bytes::from_static(&[1; 16]), at: Some(1), queries: vec![query.clone()], ..Default::default()
        };
        assert!(DecodedSealedRead::try_from(sealed.clone()).is_ok());
        let Err(SealedReadDecodeError::Malformed(lost)) = DecodedSealedRead::try_from(proto::SealedReadRequest { at: None, ..sealed.clone() })
            else { panic!("a sealed read says its cut") };
        assert_eq!(lost.message(), "sealed_read.at is missing");

        let mut refused = Vec::new();
        for read in [
            head.clone(),
            proto::ReadRequest { require_cut_evidence: true, ..head.clone() },
            proto::ReadRequest { max_page_bytes: Some(0), ..head.clone() },
            proto::ReadRequest { queries: vec![proto::Query { shape: None, ..query.clone() }], ..head },
        ] {
            refused.push(DecodedRead::try_from(&proto::ReadRequest { require_audit_proof: true, ..read }).err().unwrap());
        }
        for read in [sealed.clone(), proto::SealedReadRequest { database_id: Bytes::new(), ..sealed }] {
            let Err(SealedReadDecodeError::Malformed(status)) =
                DecodedSealedRead::try_from(proto::SealedReadRequest { require_audit_proof: true, ..read })
            else { panic!("an audited sealed read is refused") };
            refused.push(status);
        }
        for status in refused {
            assert_eq!(status.code(), tonic::Code::Unimplemented);
            let refusal = decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
            assert!(matches!(refusal.reason, Some(proto::refusal::Reason::Unsupported(ref unsupported))
                if unsupported.feature == "data.audited-read"));
        }
    }

    #[test]
    fn read_and_sealed_read_reject_zero_max_page_bytes_and_preserve_positive_ceilings() {
        let base_query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "docs".into() }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            ..Default::default()
        };

        let zero_read = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
            queries: vec![base_query.clone()],
            max_page_bytes: Some(0),
            ..Default::default()
        };
        assert_eq!(DecodedRead::try_from(&zero_read).err().unwrap().code(), tonic::Code::InvalidArgument);

        let bounded_read = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
            queries: vec![base_query.clone()],
            max_page_bytes: Some(65_536),
            ..Default::default()
        };
        assert_eq!(DecodedRead::try_from(&bounded_read).unwrap().max_page_bytes, Some(65_536));

        let zero_sealed = proto::SealedReadRequest {
            database_id: Bytes::from_static(&[1; 16]),
            at: Some(1),
            queries: vec![base_query.clone()],
            report_work: false,
            require_audit_proof: false,
            max_page_bytes: Some(0),
        };
        assert!(matches!(
            DecodedSealedRead::try_from(zero_sealed),
            Err(SealedReadDecodeError::Malformed(status)) if status.code() == tonic::Code::InvalidArgument
        ));

        let bounded_sealed = proto::SealedReadRequest {
            database_id: Bytes::from_static(&[1; 16]),
            at: Some(1),
            queries: vec![base_query],
            report_work: false,
            require_audit_proof: false,
            max_page_bytes: Some(32_768),
        };
        assert_eq!(DecodedSealedRead::try_from(bounded_sealed).unwrap().max_page_bytes, Some(32_768));
    }

    #[test]
    fn a_read_records_answers_only_when_transactional_and_a_count_redemption_must_be() {
        let base_query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "docs".into() }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            ..Default::default()
        };

        let default_req = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
            queries: vec![base_query.clone()],
            ..Default::default()
        };
        assert_eq!(DecodedRead::try_from(&default_req).unwrap().witness, AnswerWitness::Inline);

        let transactional_req = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
            queries: vec![base_query],
            record_answers: true,
            ..Default::default()
        };
        let mut read = DecodedRead::try_from(&transactional_req).unwrap();
        assert_eq!(read.witness, AnswerWitness::Recorded);
        assert!(!read.records_all_place_series());
        read.queries.as_mut().unwrap()[0].query.shape = rtdb_typed::query::Shape::InstantSeries {
            ids: [vec![1]].into(), prefix: None, limit: 1, after: None,
        };
        assert!(read.records_all_place_series());
        read.witness = AnswerWitness::Inline;
        assert!(!read.records_all_place_series());
        read.witness = AnswerWitness::Recorded;
        read.queries.as_mut().unwrap()[0].query.predicate.places.insert(vec![1]);
        assert!(!read.records_all_place_series());

        let contributors_query = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "docs".into() }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::CountContributors(proto::query::CountContributors {
                handle: Bytes::from_static(b"witness"),
                answer_recipe: Bytes::from_static(b"recipe"),
                columns: vec!["source".into()],
                after: None,
            })),
            ..Default::default()
        };
        let invalid_req = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&[1; 16]))),
            selector: Some(proto::read_request::Selector::At(1)),
            queries: vec![contributors_query],
            ..Default::default()
        };
        assert_eq!(DecodedRead::try_from(&invalid_req).err().unwrap().code(), tonic::Code::InvalidArgument);
        let redeeming_req = proto::ReadRequest { record_answers: true, ..invalid_req };
        assert_eq!(DecodedRead::try_from(&redeeming_req).unwrap().witness, AnswerWitness::Recorded);
        let unwitnessed = proto::ReadRequest { unwitnessed: true, ..redeeming_req };
        assert_eq!(DecodedRead::try_from(&unwitnessed).err().unwrap().code(), tonic::Code::InvalidArgument);
        let unrecorded = proto::ReadRequest { record_answers: false, ..unwitnessed };
        assert_eq!(DecodedRead::try_from(&unrecorded).err().unwrap().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn an_unwitnessed_read_gets_cut_evidence_only_when_it_asks_and_records_no_answer() {
        let count = proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "docs".into() }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::CompleteCount(proto::Empty {})),
            ..Default::default()
        };
        let named = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&[1; 16]))),
            selector: Some(proto::read_request::Selector::At(1)),
            queries: vec![count],
            ..Default::default()
        };
        assert!(DecodedRead::try_from(&named).unwrap().cut_evidence);
        let unwitnessed = proto::ReadRequest { unwitnessed: true, ..named };
        let read = DecodedRead::try_from(&unwitnessed).unwrap();
        assert_eq!((read.witness, read.cut_evidence), (AnswerWitness::Unasked, false));
        let proven = proto::ReadRequest { require_cut_evidence: true, ..unwitnessed.clone() };
        let read = DecodedRead::try_from(&proven).unwrap();
        assert_eq!((read.witness, read.cut_evidence), (AnswerWitness::Unasked, true));
        let recorded = proto::ReadRequest { record_answers: true, ..unwitnessed };
        assert_eq!(DecodedRead::try_from(&recorded).err().unwrap().code(), tonic::Code::InvalidArgument);
    }
}

