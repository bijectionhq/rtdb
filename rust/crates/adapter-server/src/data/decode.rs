//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.data.v1` requests (I09-54).

use std::{collections::BTreeSet, marker::PhantomData, num::NonZeroU64, sync::LazyLock, time::Duration};

use bytes::{Buf, Bytes};
use prost::{Message, encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field}};
use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed::{self as typed_wire, DecodedQuery, ReadAt};
use rtdb_history::history_pin::FeedPinRequest;
use rtdb_history::row_deadline::{FiredKey, MAX_ROW_DEADLINE_KEY_BYTES, RowAddress};
use rtdb_database::read_tokens::MAX_FAMILY_SUBJECT_CURSOR_BYTES;
use rtdb_index::read_token::{READ_ENVELOPE_BYTES, SectionCursorToken, TokenPayload};
use rtdb_typed::changes::ChangeLimits;
use rtdb_value::{coord::{DatabaseId, Version, WriterEpoch}, error::{Anomaly, Code, IncorrectKind, Kind, Result}, id::TableRef};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use crate::protocol::verbs::{directory::MAX_HEADS, fields::{require, require_limit, table}};
use crate::protocol::interests::SealedInterests;
use crate::protocol::status::{RefusalEffect, internal_status, status_from_external};
use rtdb_adapter_api::data::v1 as proto;

pub(crate) fn require_read_request_budget(bytes: usize) -> std::result::Result<(), Status> {
    require_limit(bytes <= READ_ENVELOPE_BYTES, proto::refusal::LimitKind::ReadRequestBytes,
        READ_ENVELOPE_BYTES as u64, "the request exceeds the typed read byte budget")
}

/// A framed read checks its receive ceiling before decoding and charges the original size, including discarded bytes.
pub(crate) struct ReadCodec<Reply, Request>(ProstCodec<Reply, Request>);

impl<Reply, Request> Default for ReadCodec<Reply, Request> {
    fn default() -> Self { Self(ProstCodec::new()) }
}

impl<Reply: Message + Send + 'static, Request: ReadFrame + Send + 'static> Codec for ReadCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Request;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = ReadDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { ReadDecoder(PhantomData) }
}

pub(crate) struct ReadDecoder<Request>(PhantomData<Request>);

impl<Request: ReadFrame> Decoder for ReadDecoder<Request> {
    type Item = Request;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> std::result::Result<Option<Request>, Status> {
        decode_read_frame(frame).map(Some)
    }
}

fn decode_read_frame<M: ReadFrame>(mut frame: impl Buf) -> std::result::Result<M, Status> {
    let bytes = frame.remaining();
    require_read_frame_budget(bytes, M::resume_budget())?;
    let request = if let Some(message) = M::CHECK_FIELDS {
        let frame = frame.copy_to_bytes(bytes);
        require_current_request_fields(&frame, message)?;
        M::decode(frame)
    } else {
        M::decode(frame)
    }.map_err(|error| internal_status(error.to_string(), RefusalEffect::NotApplied))?;
    request.check_bytes(bytes)?;
    Ok(request)
}

fn require_read_frame_budget(bytes: usize, resume_budget: usize) -> std::result::Result<(), Status> {
    let limit = READ_ENVELOPE_BYTES + resume_budget;
    require_limit(bytes <= limit, proto::refusal::LimitKind::ReadRequestBytes,
        limit as u64, "the encoded read and its continuations exceed the receive budget")
}

pub(crate) trait ReadFrame: Message + Default {
    const CHECK_FIELDS: Option<RequestMessage> = None;

    fn resume_budget() -> usize { 0 }

    fn resume_bytes(&self) -> usize { 0 }

    fn check_bytes(&self, bytes: usize) -> std::result::Result<(), Status> {
        let resume_bytes = self.resume_bytes();
        require_read_frame_budget(READ_ENVELOPE_BYTES + resume_bytes, Self::resume_budget())?;
        require_read_request_budget(bytes.saturating_sub(resume_bytes))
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
            database_id: Bytes::from_static(&[0; 16]), position: u64::MAX, time_micros: Some(i64::MIN),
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
        let valid_size = (1..=SectionCursorToken::MAX_SEALED_BYTES).contains(&cursor.token.len())
            && cursor.cut.as_ref().is_some_and(|cut| cut.database_id.len() == 16);
        valid_size.then(|| section_resume_wire_bytes(query, cursor))
    }).sum()
}

fn family_resume_bytes(query: &proto::Query, scan: &proto::query::FamilySubjects) -> usize {
    if !(1..=MAX_FAMILY_SUBJECT_CURSOR_BYTES).contains(&scan.after.len()) { return 0; }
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
        if let [query] = self.queries.as_slice()
            && query.section_after.is_none()
            && let Some(proto::query::Shape::FamilySubjects(scan)) = &query.shape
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

impl ReadFrame for proto::SealedChangesRequest {
    const CHECK_FIELDS: Option<RequestMessage> = Some(RequestMessage::SealedChanges);
}

/// Inspect requests before Prost can discard retired fields.
pub(crate) struct CheckedRequestCodec<Reply, Request>(ProstCodec<Reply, Request>);

impl<Reply, Request> Default for CheckedRequestCodec<Reply, Request> {
    fn default() -> Self { Self(ProstCodec::new()) }
}

impl<Reply: Message + Send + 'static, Request: CheckedRequest + Send + 'static> Codec for CheckedRequestCodec<Reply, Request> {
    type Encode = Reply;
    type Decode = Request;
    type Encoder = ProstEncoder<Reply>;
    type Decoder = CheckedRequestDecoder<Request>;

    fn encoder(&mut self) -> Self::Encoder { self.0.encoder() }

    fn decoder(&mut self) -> Self::Decoder { CheckedRequestDecoder(PhantomData) }
}

pub(crate) struct CheckedRequestDecoder<Request>(PhantomData<Request>);

impl<Request: CheckedRequest> Decoder for CheckedRequestDecoder<Request> {
    type Item = Request;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> std::result::Result<Option<Request>, Status> {
        decode_checked_request(frame.copy_to_bytes(frame.remaining())).map(Some)
    }
}

pub(crate) trait CheckedRequest: Message + Default {
    const MESSAGE: RequestMessage;
}

impl CheckedRequest for proto::SubmitRequest {
    const MESSAGE: RequestMessage = RequestMessage::Submit;
}

impl CheckedRequest for proto::AdmitPublicationPartRequest {
    const MESSAGE: RequestMessage = RequestMessage::AdmitPart;
}

impl CheckedRequest for proto::PublishRequest {
    const MESSAGE: RequestMessage = RequestMessage::Publish;
}

impl CheckedRequest for proto::FamilyScanCommand {
    const MESSAGE: RequestMessage = RequestMessage::FamilyScan;
}

impl CheckedRequest for proto::ChangesCommand {
    const MESSAGE: RequestMessage = RequestMessage::ChangesCommand;
}

impl CheckedRequest for rtdb_adapter_api::cell::v1::CreateRequest {
    const MESSAGE: RequestMessage = RequestMessage::Create;
}

impl CheckedRequest for rtdb_adapter_api::cell::v1::ForkRequest {
    const MESSAGE: RequestMessage = RequestMessage::Fork;
}

impl CheckedRequest for rtdb_adapter_api::cell::v1::RestoreRequest {
    const MESSAGE: RequestMessage = RequestMessage::Restore;
}

#[derive(Clone, Copy)]
pub(crate) enum RequestMessage {
    Submit,
    AdmitPart,
    Publish,
    Part,
    Alternative,
    Mutation,
    TableDef,
    PlaceBy,
    PutBound,
    Put,
    SealedChanges,
    ChangesCommand,
    ChangesOpen,
    OwnerScope,
    Create,
    Fork,
    Restore,
    CutCertificate,
    FamilyScan,
}

impl RequestMessage {
    /// Only descend into messages that can contain a retired field.
    fn nested(self, tag: u32) -> Option<Self> {
        use RequestMessage::*;
        match (self, tag) {
            (Submit, 5) | (Part, 2) | (Alternative, 3) => Some(Mutation),
            (Submit, 6) | (Part, 3) => Some(Alternative),
            (AdmitPart, 5) | (Publish, 6) => Some(Part),
            (Mutation, 1) => Some(TableDef),
            (TableDef, 7) => Some(PlaceBy),
            (Mutation, 3) | (PutBound, 1) => Some(Put),
            (Mutation, 22) => Some(PutBound),
            (ChangesCommand, 1) => Some(ChangesOpen),
            (Fork, 14) => Some(CutCertificate),
            (ChangesOpen, 10) | (SealedChanges, 12) => Some(OwnerScope),
            _ => None,
        }
    }

    fn retired_field(self, tag: u32) -> Option<&'static str> {
        use RequestMessage::*;
        match (self, tag) {
            (Put, 4) => Some("Put.generation_unit is retired; use Put.generation_units"),
            (Submit, 25) | (Publish, 12) | (Create, 12) | (Fork, 15) | (Restore, 7) =>
                Some("The edep_stamp field is retired"),
            (Submit, 26) | (Publish, 13) => Some("The edep_cover field is retired"),
            (Create, 4 | 6) => Some("The old Create operand is retired"),
            (Fork, 1 | 3 | 4 | 9 | 10 | 12) => Some("The old Fork operand is retired"),
            (Restore, 1 | 3) => Some("The old Restore operand is retired"),
            (CutCertificate, 2..=11 | 13 | 14) => Some("The old CutCertificate field is retired"),
            (Submit, 24) => Some("SubmitRequest.tenancy_claims is retired"),
            (Part, 7) => Some("PublicationPart.tenancy_claims is retired"),
            (Mutation, 23) => Some("Mutation.set_tenancy is retired"),
            (PlaceBy, 2) => Some("TableDef.PlaceBy.slice is retired"),
            (PlaceBy, 3) => Some("TableDef.PlaceBy.tenancy_namespace is retired"),
            (OwnerScope, 4) => Some("OwnerScope.tenancy is retired"),
            _ => None,
        }
    }
}

fn decode_checked_request<M: CheckedRequest>(frame: Bytes) -> std::result::Result<M, Status> {
    if matches!(M::MESSAGE, RequestMessage::FamilyScan) {
        rtdb_adapter_api::evidence::retired_wire::check_family_scan_command(&frame)
            .map_err(|status| invalid_request_status(status.message()))?;
    } else {
        require_current_request_fields(&frame, M::MESSAGE)?;
    }
    M::decode(frame).map_err(malformed_request_frame)
}

fn malformed_request_frame(error: impl std::fmt::Display) -> Status {
    invalid_request_status(format!("Malformed request: {error}"))
}

fn require_current_request_fields(mut frame: &[u8], message: RequestMessage) -> std::result::Result<(), Status> {
    while frame.has_remaining() {
        let (tag, wire) = decode_key(&mut frame).map_err(malformed_request_frame)?;
        if let Some(retired) = message.retired_field(tag) {
            return Err(invalid_request_status(retired));
        }
        if wire == WireType::LengthDelimited && let Some(nested) = message.nested(tag) {
            let length = usize::try_from(decode_varint(&mut frame).map_err(malformed_request_frame)?)
                .map_err(malformed_request_frame)?;
            let (body, rest) = frame.split_at_checked(length)
                .ok_or_else(|| malformed_request_frame("truncated message"))?;
            require_current_request_fields(body, nested)?;
            frame = rest;
        } else {
            skip_field(wire, tag, &mut frame, DecodeContext::default()).map_err(malformed_request_frame)?;
        }
    }
    Ok(())
}

const INVALID_DATA_REQUEST: Code = Code::new(
    "rtdb.data-api/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// Validated byte-table name decoded once from `rtdb.data.v1.Table`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedTable {
    pub schema: String,
    pub name: String,
}

impl TryFrom<proto::Table> for DecodedTable {
    type Error = Anomaly;

    fn try_from(table: proto::Table) -> Result<Self> {
        if table.name.is_empty() {
            return Err(Anomaly::from_code(
                INVALID_DATA_REQUEST,
                "table.name must be nonempty",
            ));
        }
        let schema = if table.schema.is_empty() {
            "public".to_owned()
        } else {
            table.schema
        };
        Ok(Self {
            schema,
            name: table.name,
        })
    }
}

/// Validated half-open byte range (`[start, end)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedByteRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl TryFrom<proto::ByteRange> for DecodedByteRange {
    type Error = Anomaly;

    fn try_from(range: proto::ByteRange) -> Result<Self> {
        if let Some(end) = &range.end
            && range.start.as_ref() >= end.as_ref()
        {
            return Err(Anomaly::from_code(
                INVALID_DATA_REQUEST,
                "ByteRange start must be strictly less than end",
            ));
        }
        Ok(Self {
            start: range.start.to_vec(),
            end: range.end.map(|end| end.to_vec()),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DecodedFloorRequest(pub(crate) DatabaseId);

impl TryFrom<proto::RestorableFloorsRequest> for DecodedFloorRequest {
    type Error = Status;

    fn try_from(request: proto::RestorableFloorsRequest) -> std::result::Result<Self, Status> {
        database(&request.database_id).map(Self)
    }
}

impl TryFrom<proto::RetainedFloorRequest> for DecodedFloorRequest {
    type Error = Status;

    fn try_from(request: proto::RetainedFloorRequest) -> std::result::Result<Self, Status> {
        database(&request.database_id).map(Self)
    }
}

pub(crate) struct DecodedSealedRead {
    pub(crate) database: DatabaseId,
    pub(crate) at: u64,
    pub(crate) queries: Vec<DecodedQuery>,
    pub(crate) work: rtdb_typed::read::ReadReport,
}

pub struct DecodedPinFeed {
    pub(crate) name: String,
    pub(crate) reply_id: Bytes,
    pub(crate) order: PinFeedOrder,
}

pub(crate) enum PinFeedOrder {
    Record(FeedPinRequest),
    MissingExpiry,
    UnboundDatabase,
}

impl From<&proto::PinFeedRequest> for DecodedPinFeed {
    fn from(request: &proto::PinFeedRequest) -> Self {
        let order = if request.until_micros.is_none() {
            PinFeedOrder::MissingExpiry
        } else {
            // With an expiry, the codec can refuse only the database identifier.
            FeedPinRequest::try_from(request).map_or(PinFeedOrder::UnboundDatabase, PinFeedOrder::Record)
        };
        Self { name: request.database.clone(), reply_id: request.database_id.clone(), order }
    }
}

pub struct DecodedReleaseFeedPin {
    pub(crate) name: String,
    pub(crate) reply_id: Bytes,
    pub(crate) database: Option<DatabaseId>,
    pub(crate) pin_id: u64,
}

impl From<&proto::ReleaseFeedPinRequest> for DecodedReleaseFeedPin {
    fn from(request: &proto::ReleaseFeedPinRequest) -> Self {
        Self {
            name: request.database.clone(),
            reply_id: request.database_id.clone(),
            database: DatabaseId::from_slice(&request.database_id),
            pin_id: request.pin_id,
        }
    }
}

pub struct DecodedHandoff {
    pub(crate) database: DatabaseId,
    pub(crate) predecessor: Option<WriterEpoch>,
}

impl TryFrom<&proto::HandoffRequest> for DecodedHandoff {
    type Error = Status;

    fn try_from(request: &proto::HandoffRequest) -> std::result::Result<Self, Status> {
        Ok(Self {
            database: database(&request.database_id)?,
            predecessor: request.from_epoch.map(WriterEpoch),
        })
    }
}

pub struct DecodedEraseStatus {
    pub(crate) database: DatabaseId,
    pub(crate) erasure: [u8; 16],
    pub(crate) position: Option<Version>,
}

impl TryFrom<&proto::EraseStatusRequest> for DecodedEraseStatus {
    type Error = Status;

    fn try_from(request: &proto::EraseStatusRequest) -> std::result::Result<Self, Status> {
        let database = database(&request.database_id)?;
        let erasure = request.erasure.as_ref().try_into()
            .map_err(|_| invalid_request_status("an erasure id is 16 bytes"))?;
        let position = rtdb_typed::submit::erasure_of(erasure).map(|(position, _)| position);
        Ok(Self { database, erasure, position })
    }
}

#[derive(Clone, Copy)]
pub struct DecodedRaiseFloor {
    pub(crate) database: DatabaseId,
    pub(crate) floor: Version,
}

impl TryFrom<&proto::RaiseFloorRequest> for DecodedRaiseFloor {
    type Error = Status;

    fn try_from(request: &proto::RaiseFloorRequest) -> std::result::Result<Self, Status> {
        Ok(Self { database: database(&request.database_id)?, floor: Version(request.floor) })
    }
}

/// One admitted live change feed's routing, starting position and page requirements.
pub struct DecodedChangesOpen {
    pub(crate) name: String,
    pub(crate) database: DatabaseId,
    pub(crate) starting: proto::ChangeCursor,
    pub(crate) limit_groups: u32,
    pub(crate) event_limits: Option<ChangeLimits>,
    pub(crate) seal: Option<proto::SealKind>,
    pub(crate) cursor_pin_id: Option<u64>,
    pub(crate) owner_scope: Option<DecodedOwnerScope>,
    pub(crate) through: Option<u64>,
    pub(crate) pin_id: Option<u64>,
    pub(crate) reuse_certificates: bool,
}

impl TryFrom<&proto::ChangesOpen> for DecodedChangesOpen {
    type Error = Status;

    fn try_from(open: &proto::ChangesOpen) -> std::result::Result<Self, Status> {
        let database = database(&open.database_id)?;
        let event = open.event_pages.as_ref().and_then(|options| options.after.clone());
        if let Some(after) = &event {
            require(open.after != 0 && after.event_key.len() == 32, "invalid event cursor")?;
        }
        require(open.through.is_none_or(|through| open.after < through), "a bounded change feed ends after its opening cursor")?;
        require(open.pin_id.is_none() || open.cursor_pin_id.is_none(), "a change feed binds at most one pin")?;
        let owner_scope = open.owner_scope.as_ref().map(DecodedOwnerScope::try_from).transpose()?;
        require(owner_scope.is_none() || open.cursor_pin_id.is_none(), "an owner feed uses an already admitted named pin")?;
        let evidence = open.require_seal_evidence || open.through.is_some() || owner_scope.is_some();
        require(!open.reuse_certificates || evidence, "certificate reuse requires seal evidence")?;
        let seal = open.seal_evidence();
        require(seal == proto::SealKind::Covering || evidence,
            "an exact adapter seal is asked for with the seal evidence")?;
        Ok(Self {
            name: open.database.clone(),
            database,
            starting: proto::ChangeCursor { position: open.after, event },
            limit_groups: open.limit_groups,
            event_limits: open.event_pages.as_ref().map(|options| ChangeLimits {
                groups: 0, events: options.limit_events, bytes: options.limit_bytes,
            }),
            seal: evidence.then_some(seal),
            cursor_pin_id: open.cursor_pin_id,
            owner_scope,
            through: open.through,
            pin_id: open.pin_id,
            reuse_certificates: open.reuse_certificates,
        })
    }
}

pub(crate) struct DecodedRead {
    pub(crate) name: String,
    pub(crate) database: Option<DatabaseId>,
    pub(crate) writer_epoch: Option<u64>,
    pub(crate) at: ReadAt,
    pub(crate) describes: bool,
    pub(crate) seal: Option<proto::SealKind>,
    pub(crate) wait: Duration,
    pub(crate) work: rtdb_typed::read::ReadReport,
    pub(crate) query_count: usize,
    pub(crate) query_digest: [u8; 32],
    pub(crate) queries: std::result::Result<Vec<DecodedQuery>, proto::refusal::Reason>,
}

impl DecodedRead {
    pub(crate) fn strict_scan(&self) -> bool {
        self.queries.as_ref().is_ok_and(|queries| {
            matches!(queries.as_slice(), [query] if query.query.is_strict_scan())
        })
    }
}

impl TryFrom<&proto::ReadRequest> for DecodedRead {
    type Error = Status;

    fn try_from(request: &proto::ReadRequest) -> std::result::Result<Self, Status> {
        request.check_bytes(request.encoded_len())?;
        let cursor = typed_wire::typed_read_cursor_cut(request)
            .map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?;
        let (at, database) = match cursor {
            Some(cut) => (ReadAt::Exact(cut.position()), Some(DatabaseId(cut.database_id()))),
            None => (ReadAt::from_wire(request.selector.as_ref()), request.database_id.as_deref().map(database).transpose()?),
        };
        require(database.is_some() || at == ReadAt::Head, "a selected typed read cut requires a database id")?;
        let query_count = request.queries.len();
        let bound = rtdb_typed::model::MAX_QUERIES;
        require_limit(query_count <= bound, proto::refusal::LimitKind::BatchSize, bound as u64, "a read names at most 64 queries")?;
        let mut describes = false;
        for query in &request.queries {
            match &query.shape {
                Some(proto::query::Shape::Describe(describe)) => {
                    table(describe.table.as_ref())?;
                    describes = true;
                }
                Some(proto::query::Shape::Fuse(fuse)) => {
                    for component in &fuse.components { table(component.table.as_ref())?; }
                }
                Some(_) => table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref()))?,
                None => return Err(invalid_request_status("a query names its shape")),
            }
        }
        let redeems_count = request.queries.iter().any(|query| matches!(query.shape, Some(proto::query::Shape::CountContributors(_))));
        require(!redeems_count || (query_count == 1 && at.exact().is_some()),
            "count contributor redemption requires one query at its exact cut")?;
        let strict_scan = request.queries.iter().any(|query| matches!(query.shape, Some(proto::query::Shape::StrictScan(_))));
        require(!strict_scan || (query_count == 1 && at != ReadAt::Speculative),
            "a strict scan requires one committed query")?;
        let requested_seal = request.seal_evidence();
        if at == ReadAt::Speculative {
            require(!request.require_cut_evidence && requested_seal == proto::SealKind::Covering
                && request.queries.iter().all(|query| query.staged.is_none() && query.section_after.is_none()
                    && !matches!(&query.shape, Some(proto::query::Shape::Fuse(fuse)) if fuse.components.iter().any(|component| component.staged.is_some()))
                    && !matches!(query.shape, Some(proto::query::Shape::CompleteCount(_) | proto::query::Shape::CompleteGroups(_) | proto::query::Shape::LiveMin(_) | proto::query::Shape::EmptyRange(_)))),
                "a speculative read carries no cut evidence, staged edits or retained section cursor")?;
        }
        require(at.exact().is_some() || requested_seal == proto::SealKind::Covering || request.require_cut_evidence,
            "an exact adapter seal is asked for with the cut evidence")?;
        let seal = if strict_scan || at.exact().is_some() { Some(proto::SealKind::Exact) }
            else { request.require_cut_evidence.then_some(requested_seal) };
        Ok(Self {
            name: request.database.clone(),
            database,
            writer_epoch: request.writer_epoch,
            at,
            describes,
            seal,
            wait: Duration::from_millis(u64::from(request.wait_millis)).min(crate::protocol::verbs::MAX_READ_WAIT),
            work: request.report_work.into(),
            query_count,
            query_digest: rtdb_adapter_api::evidence::read_selection::query_digest(&request.queries),
            queries: typed_wire::queries(&request.queries).map_err(|_| proto::refusal::Reason::InvalidPredicate(proto::Empty {})),
        })
    }
}

pub(crate) struct DecodedReadIndex {
    pub(crate) name: String,
    pub(crate) database: Option<DatabaseId>,
    pub(crate) writer_epoch: Option<u64>,
    pub(crate) want_covering_seal: bool,
}

impl TryFrom<proto::ReadIndexRequest> for DecodedReadIndex {
    type Error = Status;

    fn try_from(request: proto::ReadIndexRequest) -> std::result::Result<Self, Status> {
        Ok(Self {
            name: request.database,
            database: request.database_id.as_deref().map(database).transpose()?,
            writer_epoch: request.writer_epoch,
            want_covering_seal: request.want_covering_seal,
        })
    }
}

impl DecodedReadIndex {
    pub(crate) fn require_database(&self, bound: DatabaseId) -> std::result::Result<(), proto::refusal::Reason> {
        if self.database.is_some_and(|expected| expected != bound) {
            return Err(crate::protocol::database::rebound(bound));
        }
        Ok(())
    }

    pub(crate) fn to_wire(&self) -> proto::ReadIndexRequest {
        proto::ReadIndexRequest {
            database: self.name.clone(),
            database_id: self.database.map(crate::protocol::database::to_wire),
            writer_epoch: self.writer_epoch,
            want_covering_seal: self.want_covering_seal,
        }
    }
}

#[derive(Debug)]
pub(crate) enum SealedReadDecodeError {
    Malformed(Status),
    InvalidPredicate(DatabaseId),
}

#[derive(Clone, Copy)]
pub(crate) struct SealedChangeRange {
    pub(crate) database: DatabaseId,
    pub(crate) after: u64,
    pub(crate) through: Option<u64>,
    pub(crate) limit_groups: u32,
    pub(crate) indexed: bool,
    pub(crate) owner_scoped: bool,
    pub(crate) pin_id: Option<u64>,
}

#[derive(Clone, Debug)]
pub(crate) struct DecodedOwnerScope {
    pub(crate) table: rtdb_typed::model::TableName,
    pub(crate) cells: rtdb_value::cell::CellRange,
    pub(crate) hint: Option<rtdb_format::log_record::shard::ShardId>,
}

impl TryFrom<&proto::OwnerScope> for DecodedOwnerScope {
    type Error = Status;

    fn try_from(scope: &proto::OwnerScope) -> std::result::Result<Self, Status> {
        let table = scope.table.as_ref().and_then(|table| rtdb_typed::model::TableName::new(&table.schema, &table.name))
            .ok_or_else(|| invalid_request_status("an owner scope names one typed table"))?;
        let cells = scope.cells.as_ref().ok_or_else(|| invalid_request_status("an owner scope names a cell window"))?;
        let cells = rtdb_value::cell::CellRange::new(cells.start, cells.end)
            .map_err(|_| invalid_request_status("an owner scope names a nonempty cell window"))?;
        Ok(Self { table, cells, hint: scope.owner_hint.map(rtdb_format::log_record::shard::ShardId) })
    }
}

pub(crate) struct DecodedSealedChanges {
    pub(crate) range: SealedChangeRange,
    pub(crate) interests: SealedInterests,
    pub(crate) owner_scope: Option<DecodedOwnerScope>,
    pub(crate) expected_registry_digest: Option<[u8; 32]>,
}

impl TryFrom<proto::SealedChangesRequest> for DecodedSealedChanges {
    type Error = Status;

    fn try_from(request: proto::SealedChangesRequest) -> std::result::Result<Self, Status> {
        require_read_request_budget(request.encoded_len())?;
        let database = database(&request.database_id)?;
        require(request.through.is_none_or(|through| request.after <= through),
            "adapter sealed changes cursor is above the requested cut")?;
        let interests = SealedInterests::decode(&request.interests)?;
        let owner_scope = request.owner_scope.as_ref().map(DecodedOwnerScope::try_from).transpose()?;
        require(owner_scope.is_none() || request.writer_epoch.is_none(), "an owner archive has no writer epoch")?;
        require(owner_scope.is_none() || !interests.is_indexed(), "an owner archive selects rows in one table")?;
        require(request.expected_registry_digest.as_ref().is_none_or(|digest| interests.is_indexed() && digest.len() == 32),
            "a registry digest names an indexed selection and is 32 bytes")?;
        let expected_registry_digest = request.expected_registry_digest.map(|digest| {
            let mut array = [0; 32];
            array.copy_from_slice(digest.as_ref());
            array
        });
        let range = SealedChangeRange { database, after: request.after, through: request.through,
            limit_groups: request.limit_groups, indexed: interests.is_indexed(), owner_scoped: owner_scope.is_some(),
            pin_id: request.pin_id };
        Ok(Self { range, interests, owner_scope, expected_registry_digest })
    }
}

impl TryFrom<proto::SealedReadRequest> for DecodedSealedRead {
    type Error = SealedReadDecodeError;

    fn try_from(request: proto::SealedReadRequest) -> std::result::Result<Self, Self::Error> {
        use SealedReadDecodeError::{InvalidPredicate, Malformed};
        request.check_bytes(request.encoded_len()).map_err(Malformed)?;
        let database = database(&request.database_id).map_err(Malformed)?;
        require(!request.queries.is_empty(), "a sealed read names at least one query").map_err(Malformed)?;
        require_limit(request.queries.len() <= rtdb_typed::model::MAX_QUERIES,
            proto::refusal::LimitKind::BatchSize, rtdb_typed::model::MAX_QUERIES as u64,
            "a read names at most 64 queries").map_err(Malformed)?;
        for query in &request.queries {
            match &query.shape {
                Some(proto::query::Shape::Fuse(fuse)) => {
                    for component in &fuse.components { table(component.table.as_ref()).map_err(Malformed)?; }
                }
                Some(_) => { table(query.predicate.as_ref().and_then(|predicate| predicate.table.as_ref())).map_err(Malformed)?; }
                None => return Err(Malformed(invalid_request_status("a query names its shape"))),
            }
        }
        let queries = typed_wire::queries(&request.queries).map_err(|_| InvalidPredicate(database))?;
        Ok(Self { database, at: request.at, queries, work: request.report_work.into() })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CensusQuery {
    pub(crate) database: DatabaseId,
    pub(crate) expected_head_version: NonZeroU64,
}

#[derive(Debug)]
pub(crate) struct DecodedCensusRequest(pub(crate) Vec<CensusQuery>);

impl TryFrom<&proto::LogicalCensusRequest> for DecodedCensusRequest {
    type Error = Status;

    fn try_from(request: &proto::LogicalCensusRequest) -> std::result::Result<Self, Status> {
        const SIZE: &str = "a logical census names 1 to 1024 databases";
        require(!request.databases.is_empty(), SIZE)?;
        require_limit(request.databases.len() <= MAX_HEADS,
            proto::refusal::LimitKind::BatchSize, MAX_HEADS as u64, SIZE)?;
        let mut ids = BTreeSet::new();
        let mut queries = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            let database = database(&query.database_id)?;
            let expected_head_version = NonZeroU64::new(query.expected_head_version)
                .ok_or_else(|| invalid_request_status("a logical census names a positive head version"))?;
            require(ids.insert(database), "a logical census names each database once")?;
            queries.push(CensusQuery { database, expected_head_version });
        }
        Ok(Self(queries))
    }
}

/// Footprint lookup preserves a malformed identity in its own refusal entry.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FootprintQuery {
    Database(DatabaseId),
    InvalidIdentity(Bytes),
}

#[derive(Debug)]
pub(crate) struct DecodedFootprintRequest(pub(crate) Vec<FootprintQuery>);

impl TryFrom<&proto::RetainedFootprintRequest> for DecodedFootprintRequest {
    type Error = Status;

    fn try_from(request: &proto::RetainedFootprintRequest) -> std::result::Result<Self, Status> {
        require_limit(request.databases.len() <= MAX_HEADS,
            proto::refusal::LimitKind::BatchSize, MAX_HEADS as u64, "a retained footprint read names at most 1024 databases")?;
        let mut ids = BTreeSet::new();
        let mut queries = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            require(ids.insert(query.database_id.as_ref()), "a retained footprint read names each database once")?;
            let database = DatabaseId::from_slice(&query.database_id)
                .map_or_else(|| FootprintQuery::InvalidIdentity(query.database_id.clone()), FootprintQuery::Database);
            queries.push(database);
        }
        Ok(Self(queries))
    }
}

#[derive(Debug)]
pub(crate) struct PendingDueRange {
    pub(crate) table: Option<TableRef>,
    pub(crate) start: Bytes,
    pub(crate) end: Option<Bytes>,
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
pub(crate) struct DecodedPendingRowDues {
    pub(crate) database: DatabaseId,
    pub(crate) range: Option<PendingDueRange>,
    pub(crate) continuation: Option<Bytes>,
    /// The window of the placement coordinate the read is scoped to (SHARD-v2 R78); every coordinate when absent.
    pub(crate) place_hash: Option<rtdb_value::cell::KeyHashRange>,
    /// The one owner the read is scoped to (SHARD-v2 R78); every owner when absent.
    pub(crate) owner: Option<rtdb_format::log_record::shard::ShardId>,
    /// The watermark of an earlier page to resume after at any cut (SHARD-v2 R78); never with a continuation.
    pub(crate) watermark: Option<Bytes>,
    pub(crate) limit: usize,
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
    (cursor.encoded_len(), watermark.encoded_len())
});

impl TryFrom<proto::PendingRowDuesRequest> for DecodedPendingRowDues {
    type Error = Status;

    fn try_from(request: proto::PendingRowDuesRequest) -> std::result::Result<Self, Status> {
        let database = database(&request.database_id)?;
        let range = request.range.map(PendingDueRange::try_from).transpose()?;
        require_limit(request.limit <= 128, proto::refusal::LimitKind::PageSize, 128, "invalid pending row due page size")?;
        let (cursor_bytes, watermark_bytes) = *PENDING_DUE_RESUME_BYTES;
        require(request.continuation.as_ref().is_none_or(|bytes| !bytes.is_empty() && bytes.len() <= cursor_bytes),
            "invalid pending row due continuation")?;
        require(request.watermark.as_ref().is_none_or(|bytes| !bytes.is_empty() && bytes.len() <= watermark_bytes),
            "invalid pending row due watermark")?;
        require(request.continuation.is_none() || request.watermark.is_none(),
            "a pending row due read resumes from a continuation or a watermark, not both")?;
        let place_hash = request.place_hash
            .map(|window| rtdb_value::cell::KeyHashRange::new(window.start, window.end))
            .map(|window| window.ok_or_else(|| invalid_request_status("pending row due place hash window must be increasing within the placement coordinate")))
            .transpose()?;
        let owner = request.owner.map(rtdb_format::log_record::shard::ShardId);
        let limit = if request.limit == 0 { 64 } else { request.limit as usize };
        Ok(Self { database, range, continuation: request.continuation, place_hash, owner, watermark: request.watermark, limit })
    }
}

pub(crate) fn database(bytes: &[u8]) -> std::result::Result<DatabaseId, Status> {
    DatabaseId::from_slice(bytes).ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested_fields(tags: &[u32], body: &[u8]) -> Bytes {
        use prost::encoding::{encode_key, encode_varint};

        tags.iter().rev().fold(Bytes::copy_from_slice(body), |body, &tag| {
            let mut field = Vec::new();
            encode_key(tag, WireType::LengthDelimited, &mut field);
            encode_varint(body.len() as u64, &mut field);
            field.extend_from_slice(&body);
            field.into()
        })
    }

    fn assert_retired_generation_attachment_is_refused<M: CheckedRequest>(tags: &[u32]) {
        let unit = proto::GenerationUnit { protection: Bytes::from_static(&[7; 32]), generation: 9 };
        let old_field = nested_fields(&[4], &unit.encode_to_vec());
        let frame = nested_fields(tags, &old_field);
        assert!(M::decode(frame.clone()).is_ok());
        let status = decode_checked_request::<M>(frame).err().unwrap();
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

    fn assert_retired_custody_field_is_refused<M: CheckedRequest>(tags: &[u32]) {
        let frame = nested_fields(tags, &[]);
        assert!(M::decode(frame.clone()).is_ok());
        let status = decode_checked_request::<M>(frame).err().unwrap();
        let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
        assert!(matches!(refusal.reason.as_ref(), Some(proto::refusal::Reason::InvalidRequest(_))));
        assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
    }

    #[test]
    fn retired_custody_fields_refuse_all_write_carriers() {
        for tags in [&[24][..], &[25], &[26], &[5, 23], &[6, 3, 23], &[5, 1, 7, 2], &[6, 3, 1, 7, 3]] {
            assert_retired_custody_field_is_refused::<proto::SubmitRequest>(tags);
        }
        for tags in [&[5, 7][..], &[5, 2, 23], &[5, 3, 3, 1, 7, 3]] {
            assert_retired_custody_field_is_refused::<proto::AdmitPublicationPartRequest>(tags);
        }
        for tags in [&[6, 7][..], &[12], &[13], &[6, 3, 3, 23], &[6, 2, 1, 7, 2]] {
            assert_retired_custody_field_is_refused::<proto::PublishRequest>(tags);
        }
    }

    #[test]
    fn retired_cell_operands_are_refused_before_prost() {
        use rtdb_adapter_api::cell::v1 as cell;
        assert_retired_custody_field_is_refused::<cell::CreateRequest>(&[12]);
        assert_retired_custody_field_is_refused::<cell::ForkRequest>(&[15]);
        assert_retired_custody_field_is_refused::<cell::ForkRequest>(&[14, 11]);
        assert_retired_custody_field_is_refused::<cell::RestoreRequest>(&[7]);
        let request = cell::CreateRequest { custody_edep: Some(0), ..Default::default() };
        assert_eq!(decode_checked_request::<cell::CreateRequest>(request.encode_to_vec().into()).unwrap().custody_edep, Some(0));
    }

    #[test]
    fn retired_owner_scope_field_is_refused_before_feed_admission() {
        let live = nested_fields(&[1, 10, 4], &[]);
        let sealed = nested_fields(&[12, 4], &[]);
        assert!(proto::ChangesCommand::decode(live.clone()).is_ok());
        assert!(proto::SealedChangesRequest::decode(sealed.clone()).is_ok());
        for status in [
            decode_checked_request::<proto::ChangesCommand>(live).unwrap_err(),
            decode_read_frame::<proto::SealedChangesRequest>(sealed).unwrap_err(),
        ] {
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert!(matches!(refusal.reason.as_ref(), Some(proto::refusal::Reason::InvalidRequest(_))));
            assert_eq!(refusal.effect(), proto::refusal::Effect::NotApplied);
        }
    }

    #[test]
    fn repeated_generation_attachment_survives_write_frame_admission() {
        let unit = proto::GenerationUnit { protection: Bytes::from_static(&[7; 32]), generation: 9 };
        let put = proto::Put { generation_units: vec![unit], ..Default::default() };
        let mut frame = nested_fields(&[5, 3], &put.encode_to_vec()).to_vec();
        let old_field = nested_fields(&[4], &put.generation_units[0].encode_to_vec());
        frame.extend_from_slice(&nested_fields(&[10, 2], &old_field));
        let decoded = decode_checked_request::<proto::SubmitRequest>(frame.into()).unwrap();
        assert_eq!(decoded.mutations[0].op.as_ref(), Some(&proto::mutation::Op::Put(put)));
        assert_eq!(decoded.rows[0].arrow_ipc, old_field);
    }

    #[test]
    fn read_index_binds_an_optional_database_and_round_trips_the_admitted_ask() {
        let database = DatabaseId([6; 16]);
        let mut wire = proto::ReadIndexRequest {
            database: "orders".into(),
            database_id: Some(crate::protocol::database::to_wire(database)),
            writer_epoch: Some(12),
            want_covering_seal: true,
        };
        let decoded = DecodedReadIndex::try_from(wire.clone()).unwrap();
        assert_eq!(decoded.to_wire(), wire);
        assert_eq!(decoded.require_database(database), Ok(()));
        let rebound = DatabaseId([7; 16]);
        assert_eq!(decoded.require_database(rebound), Err(crate::protocol::database::rebound(rebound)));
        wire.database_id = None;
        assert_eq!(DecodedReadIndex::try_from(wire.clone()).unwrap().require_database(rebound), Ok(()));
        wire.database_id = Some(Bytes::from_static(&[6; 15]));
        assert!(DecodedReadIndex::try_from(wire).is_err());
    }

    #[test]
    fn erase_status_decodes_the_position_and_preserves_receipt_identity() {
        let erasure = rtdb_typed::submit::erasure_id(Version(12), 7);
        let mut request = proto::EraseStatusRequest {
            database_id: Bytes::from_static(&[6; 16]), erasure: Bytes::copy_from_slice(&erasure),
            ..Default::default()
        };
        let decoded = DecodedEraseStatus::try_from(&request).unwrap();
        assert_eq!(decoded.database, DatabaseId([6; 16]));
        assert_eq!(decoded.erasure, erasure);
        assert_eq!(decoded.position, Some(Version(12)));

        request.erasure = Bytes::from_static(&[0; 16]);
        assert_eq!(DecodedEraseStatus::try_from(&request).unwrap().position, None);
        request.erasure = Bytes::from_static(&[0; 15]);
        assert!(DecodedEraseStatus::try_from(&request).is_err());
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
            owner_scope: None,
            through: None,
            pin_id: None,
            reuse_certificates: true,
            require_seal_evidence: true,
            seal_evidence: proto::SealKind::Exact.into(),
        };
        let admitted = DecodedChangesOpen::try_from(&open).unwrap();
        assert_eq!(admitted.name, "orders");
        assert_eq!(admitted.database, DatabaseId([6; 16]));
        assert_eq!(admitted.starting, proto::ChangeCursor { position: 12, event: Some(event) });
        assert_eq!(admitted.limit_groups, 3);
        assert_eq!(admitted.event_limits, Some(ChangeLimits { groups: 0, events: 9, bytes: 4096 }));
        assert_eq!(admitted.cursor_pin_id, Some(0));
        assert_eq!(admitted.seal, Some(proto::SealKind::Exact));
        assert!(admitted.reuse_certificates);

        open.after = 0;
        assert!(DecodedChangesOpen::try_from(&open).is_err());
        open.after = 12;
        open.event_pages.as_mut().unwrap().after.as_mut().unwrap().event_key = Bytes::from_static(&[8; 31]);
        assert!(DecodedChangesOpen::try_from(&open).is_err());
        open.event_pages = None;
        open.require_seal_evidence = false;
        assert!(DecodedChangesOpen::try_from(&open).is_err());
    }

    #[test]
    fn changes_open_binds_a_named_pin_without_enrolling_a_cursor_pin() {
        let mut open = proto::ChangesOpen {
            database_id: Bytes::from_static(&[6; 16]), after: 12, through: Some(19), pin_id: Some(27),
            ..Default::default()
        };
        let admitted = DecodedChangesOpen::try_from(&open).unwrap();
        assert_eq!(admitted.pin_id, Some(27));
        open.cursor_pin_id = Some(27);
        assert!(DecodedChangesOpen::try_from(&open).is_err());
    }

    #[test]
    fn changes_open_decodes_a_certified_owner_scope_with_an_existing_pin() {
        let mut open = proto::ChangesOpen {
            database: "orders".into(), database_id: Bytes::from_static(&[6; 16]), after: 12, pin_id: Some(27),
            owner_scope: Some(proto::OwnerScope {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                cells: Some(proto::CellWindow { start: 5, end: Some(9) }), owner_hint: Some(2),
            }),
            ..Default::default()
        };
        let decoded = DecodedChangesOpen::try_from(&open).unwrap();
        assert_eq!(decoded.pin_id, Some(27));
        assert!(decoded.seal.is_some());
        let scope = decoded.owner_scope.unwrap();
        assert_eq!(scope.cells, rtdb_value::cell::CellRange::new(5, Some(9)).unwrap());
        assert_eq!(scope.hint, Some(rtdb_format::log_record::shard::ShardId(2)));

        open.pin_id = None;
        open.cursor_pin_id = Some(27);
        assert!(DecodedChangesOpen::try_from(&open).is_err());
    }

    #[test]
    fn live_read_decodes_scope_evidence_and_wait_from_one_selector() {
        let database = DatabaseId([6; 16]);
        let mut request = proto::ReadRequest {
            database: "orders".into(),
            database_id: Some(Bytes::copy_from_slice(&database.0)),
            writer_epoch: Some(5),
            selector: ReadAt::Exact(12).to_wire(),
            wait_millis: u32::MAX,
            ..Default::default()
        };
        let exact = DecodedRead::try_from(&request).unwrap();
        assert_eq!(exact.database, Some(database));
        assert_eq!(exact.writer_epoch, Some(5));
        assert_eq!(exact.at, ReadAt::Exact(12));
        assert_eq!(exact.seal, Some(proto::SealKind::Exact));
        assert_eq!(exact.wait, crate::protocol::verbs::MAX_READ_WAIT);
        assert!(exact.queries.unwrap().is_empty());

        request.selector = ReadAt::Speculative.to_wire();
        assert!(DecodedRead::try_from(&request).unwrap().seal.is_none());
        request.require_cut_evidence = true;
        assert!(DecodedRead::try_from(&request).is_err());
        request.require_cut_evidence = false;
        request.database_id = None;
        assert!(DecodedRead::try_from(&request).is_err());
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
                score: F64(0.75), id: b"a".to_vec(), place: b"tenant".to_vec(),
                version: Version(11), ordinal: 7, valid_from: -10,
            },
        });
        let request = proto::ReadRequest {
            database: "orders".into(),
            database_id: Some(Bytes::copy_from_slice(&[6; 16])),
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
    fn decode_rejects_inverted_byte_range() {
        let bad_range = proto::ByteRange {
            start: b"z".to_vec().into(),
            end: Some(b"a".to_vec().into()),
        };
        assert!(DecodedByteRange::try_from(bad_range).is_err());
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
            place_hash: Some(proto::PlaceHashRange { start: 4, end: 1 << 32 }),
            owner: Some(3),
            watermark: Some(Bytes::from_static(b"settled")),
            ..Default::default()
        };
        let decoded = DecodedPendingRowDues::try_from(request.clone()).unwrap();
        let window = decoded.place_hash.unwrap();
        assert_eq!((window.start(), window.end()), (4, 1 << 32));
        assert_eq!(decoded.owner, Some(rtdb_format::log_record::shard::ShardId(3)));
        assert_eq!(decoded.watermark.as_deref(), Some(b"settled".as_slice()));
        for refused in [
            proto::PendingRowDuesRequest { place_hash: Some(proto::PlaceHashRange { start: 4, end: 4 }), ..request.clone() },
            proto::PendingRowDuesRequest { place_hash: Some(proto::PlaceHashRange { start: 0, end: (1 << 32) + 1 }), ..request.clone() },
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
            database_id: Bytes::copy_from_slice(&database.0), at: 15, queries: vec![count], report_work: true,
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
        let live = proto::ReadRequest { queries: request.queries.clone(), ..Default::default() };
        assert_eq!(DecodedRead::try_from(&live).unwrap().queries.unwrap()[0].query.predicate.places.len(), 65);
        request.queries[0].predicate.as_mut().unwrap().filter = Some(proto::Filter::default());
        assert!(matches!(DecodedSealedRead::try_from(request.clone()), Err(SealedReadDecodeError::InvalidPredicate(id)) if id == database));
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
        let live = proto::ReadRequest { queries: queries.clone(), ..Default::default() };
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
    fn read_frames_count_bytes_that_protobuf_discards() {
        use crate::protocol::status::decode_status_refusal;

        fn repeated_field<M: ReadFrame>(request: M) {
            let encoded = request.encode_to_vec();
            let mut payload = encoded.clone();
            payload.extend_from_slice(&encoded);
            assert!(payload.len() > READ_ENVELOPE_BYTES);
            assert!(M::decode(payload.as_slice()).unwrap().encoded_len() <= READ_ENVELOPE_BYTES);
            let Some(status) = decode_read_frame::<M>(payload.as_slice()).err() else { panic!("oversized frame admitted") };
            let refusal = decode_status_refusal(&status).unwrap();
            assert!(matches!(refusal.reason, Some(proto::refusal::Reason::LimitExceeded(limit))
                if limit.kind() == proto::refusal::LimitKind::ReadRequestBytes));
        }

        repeated_field(proto::ReadRequest { database: "x".repeat(READ_ENVELOPE_BYTES / 2), ..Default::default() });
        repeated_field(proto::SealedReadRequest { database_id: Bytes::from(vec![1; READ_ENVELOPE_BYTES / 2]), ..Default::default() });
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
                cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(&database), position: 17, time_micros: None }),
                token: token.into(),
            }),
            ..Default::default()
        };
        let live = proto::ReadRequest { queries: vec![query.clone()], ..Default::default() };
        let admitted = decode_read_frame::<proto::ReadRequest>(live.encode_to_vec().as_slice()).unwrap();
        assert_eq!(DecodedRead::try_from(&admitted).unwrap().at, ReadAt::Exact(17));
        let returned = admitted.queries[0].section_after.as_ref().unwrap();
        let payload = sealer.open::<SectionCursorToken>(0, &key, &returned.token).unwrap();
        assert_eq!(SectionCursor::decode(&payload).unwrap(), position);

        let sealed = proto::SealedReadRequest {
            database_id: Bytes::copy_from_slice(&database), at: 17, queries: vec![query], ..Default::default()
        };
        let admitted = decode_read_frame::<proto::SealedReadRequest>(sealed.encode_to_vec().as_slice()).unwrap();
        assert!(DecodedSealedRead::try_from(admitted).is_ok());

        let mut oversized = live;
        oversized.database = "x".repeat(READ_ENVELOPE_BYTES);
        assert!(decode_read_frame::<proto::ReadRequest>(oversized.encode_to_vec().as_slice()).is_err());
    }

    #[test]
    fn a_family_read_at_the_byte_limit_has_room_for_its_continuation() {
        let mut request = proto::ReadRequest {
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
        assert!(decode_read_frame::<proto::ReadRequest>(request.encode_to_vec().as_slice()).is_ok());
        request.database.push('x');
        assert!(decode_read_frame::<proto::ReadRequest>(request.encode_to_vec().as_slice()).is_err());
    }

    #[test]
    fn a_read_at_the_byte_limit_routes_by_its_cursor() {
        let mut request = proto::ReadRequest {
            database: "x".repeat(READ_ENVELOPE_BYTES),
            queries: vec![proto::Query {
                predicate: Some(proto::Predicate {
                    table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                    ..Default::default()
                }),
                shape: Some(proto::query::Shape::Count(proto::Empty {})),
                section_after: Some(proto::SectionCursor {
                    cut: Some(proto::Cut { database_id: Bytes::from_static(&[2; 16]), position: 17, time_micros: None }),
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
        assert!(request.selector.is_none() && request.database_id.is_none());
    }
}
