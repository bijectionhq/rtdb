//! Admits a message only if its table has every field that it carries. Prost drops the others, so a request with a retired
//! field, or with one of a later build, would run without what it asks for, and a client would take an answer for whole.
//! The same walk sums what Prost may allocate for a request, so that its codec charges the memory before it decodes.

use std::{collections::{BTreeMap, HashMap, HashSet}, marker::PhantomData, sync::LazyLock};

use bytes::Buf;
use prost::{
    Message, Name,
    encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorSet, field_descriptor_proto::{Label, Type},
};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use rtdb_typed::model::MAX_QUERIES;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind};
use rtdb_wire::told::table::{Outside, field_at};

use crate::data::v1::{self as data, refusal::{InvalidRequest, Reason, UnreadField}};

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

/// An answer carries a field that this build does not have. What it tells of may have happened.
pub const UNREAD_ANSWER: Code = Code::new("rtdb.adapter/unread-answer", Kind::Incorrect(IncorrectKind::Invalid));

type AdmitReply = fn(&[u8]) -> Result<(), Status>;

struct MessageSchema {
    /// The full name, as a refusal tells it.
    name: String,
    /// Numbers of a placed certificate, which this build cannot check.
    critical: Vec<u32>,
    /// The number of each field, in the order of `fields`.
    numbers: Vec<u32>,
    fields: Vec<FieldSchema>,
    admit: Option<AdmitReply>,
}

struct FieldSchema {
    /// The place of a message field's type in [`Schemas::messages`].
    child: Option<usize>,
    memory: FieldMemory,
    /// Whether the field holds the queries of a read, of which there are at most [`MAX_QUERIES`].
    queries: bool,
}

/// What Prost may allocate for one occurrence of a field, beside what the messages in it take themselves.
#[derive(Clone, Copy, Default)]
struct FieldMemory {
    each: usize,
    /// For each byte of a body that is no message: the copy of a string, or the numbers of a packed list.
    per_byte: usize,
}

/// A list grows by doubling, and holds its former part while it moves. Its first entry makes room for up to four. So the list
/// takes at most four times its entries.
const GROWTH: usize = 4;
/// A map also keeps places free and a byte for each place, which this covers in every entry.
const MAP_ENTRY_BYTES: usize = 24;
/// What the allocation of a string or of bytes takes beside them.
const TEXT_BYTES: usize = 64;

impl FieldMemory {
    /// `size` is that of the message in the field, or zero.
    fn of(field: &FieldDescriptorProto, size: usize, map: bool) -> Self {
        let listed = |size: usize| if field.label() == Label::Repeated { GROWTH * size } else { 0 };
        let text = |size| Self { each: listed(size) + TEXT_BYTES, per_byte: 2 };
        let number = |size: usize, wire: usize| Self { each: listed(size.max(2)), per_byte: listed(size).div_ceil(wire) };
        match field.r#type() {
            Type::Message if map => Self { each: listed(size + MAP_ENTRY_BYTES), per_byte: 0 },
            // A message that leads back to its own type is boxed.
            Type::Message => Self { each: listed(size).max(size), per_byte: 0 },
            Type::String => text(size_of::<String>()),
            Type::Bytes => text(size_of::<bytes::Bytes>()),
            Type::Double | Type::Fixed64 | Type::Sfixed64 => number(8, 8),
            Type::Float | Type::Fixed32 | Type::Sfixed32 => number(4, 4),
            Type::Int64 | Type::Uint64 | Type::Sint64 => number(8, 1),
            Type::Int32 | Type::Uint32 | Type::Sint32 | Type::Enum => number(4, 1),
            Type::Bool => number(1, 1),
            Type::Group => Self::default(),
        }
    }
}

/// What the walk through a request found.
#[derive(Clone, Copy, Debug, Default)]
pub struct Walked {
    /// At least what Prost allocates for the message, its own size and its bytes included.
    pub memory: usize,
    /// Whether a read in it names more than [`MAX_QUERIES`] queries.
    pub too_many_queries: bool,
}

macro_rules! reply_admission {
    ($($message:ty),+ $(,)?) => {
        HashMap::<String, AdmitReply>::from([
            $((
                format!(".{}", <$message as Name>::full_name()),
                (|bytes| {
                    let reply = <$message>::decode(bytes).map_err(malformed_reply)?;
                    reply.admitted_edep().map(drop).map_err(crate::status::edep_refusal)
                }) as AdmitReply,
            )),+
        ])
    };
}

#[allow(clippy::expect_used, reason = "The build embeds the descriptor, so a bad one fails the first check of any build.")]
static SCHEMAS: LazyLock<Schemas> = LazyLock::new(|| {
    let descriptors = [include_bytes!(concat!(env!("OUT_DIR"), "/adapter-descriptor.bin")).as_slice(), rtdb_wire::DESCRIPTOR];
    let files = descriptors.into_iter().flat_map(|descriptor| {
        FileDescriptorSet::decode(descriptor).expect("Prost emits each descriptor and its messages from the same schema").file
    });
    let admission = reply_admission![
        data::Refusal,
        data::WitnessInvalidated,
        data::FamilyMemberPageReply,
        data::OwnerCounterPage,
        data::PlaceCensusReply,
        data::PlanJoinOrderAnswer,
    ];
    let mut messages = BTreeMap::new();
    for file in files {
        let package = file.package.unwrap_or_default();
        let package = if package.is_empty() { package } else { format!(".{package}") };
        for message in file.message_type {
            collect(&mut messages, &package, message);
        }
    }
    let sizes: HashMap<&str, usize> = MESSAGE_SIZES.iter().chain(rtdb_wire::MESSAGE_SIZES).copied().collect();
    let places: HashMap<String, usize> = messages.keys().cloned().zip(0..).collect();
    let maps: HashSet<String> = messages.iter()
        .filter(|(_, message)| message.options.as_ref().is_some_and(|options| options.map_entry()))
        .map(|(name, _)| name.clone()).collect();
    let children = Children { places: &places, sizes: &sizes, maps: &maps };
    let messages = messages.into_iter().map(|(name, message)| MessageSchema::of(&name, message, &children, &admission)).collect();
    Schemas { messages, places }
});

struct Schemas {
    messages: Vec<MessageSchema>,
    places: HashMap<String, usize>,
}

/// Takes `message` and the messages declared in it, each under its full name.
fn collect(messages: &mut BTreeMap<String, DescriptorProto>, parent: &str, mut message: DescriptorProto) {
    let name = format!("{parent}.{}", message.name());
    for nested in std::mem::take(&mut message.nested_type) {
        collect(messages, &name, nested);
    }
    messages.insert(name, message);
}

/// What the schema of a message says of the messages in its fields, by their type names.
struct Children<'a> {
    places: &'a HashMap<String, usize>,
    sizes: &'a HashMap<&'a str, usize>,
    maps: &'a HashSet<String>,
}

impl MessageSchema {
    #[allow(clippy::expect_used, reason = "protoc declares the type of every message field in the embedded descriptors, and the build writes the size of each.")]
    fn of(
        name: &str, message: DescriptorProto, children: &Children<'_>, admission: &HashMap<String, AdmitReply>,
    ) -> Self {
        let (numbers, fields) = message.field.into_iter().map(|field| {
            let child = (field.r#type() == Type::Message)
                .then(|| *children.places.get(field.type_name()).expect("a message field has a declared type"));
            let size = child.map_or(0, |_| *children.sizes.get(field.type_name()).expect("a declared message has a size"));
            let memory = FieldMemory::of(&field, size, children.maps.contains(field.type_name()));
            let queries = matches!(name, ".rtdb.data.v1.ReadRequest" | ".rtdb.data.v1.SealedReadRequest") && field.name() == "queries";
            (field.number() as u32, FieldSchema { child, memory, queries })
        }).unzip();
        let critical = match name {
            ".rtdb.data.v1.EdepEvidence" => vec![2],
            ".rtdb.data.v1.CutCertificate" => vec![17],
            ".rtdb.data.v1.ReadPage" => vec![12, 13],
            ".rtdb.data.v1.OwnerFrame.Sealed" => vec![3, 4, 5],
            ".rtdb.data.v1.Applied" => vec![14],
            ".rtdb.cell.v1.PoolWatchHead" => vec![12, 13],
            ".rtdb.cell.v1.HeadEvidence" => vec![14, 15],
            ".rtdb.cell.v1.ForkBirthEvidence" => vec![3],
            ".rtdb.cell.v1.ForkRequest" => vec![14],
            ".rtdb.cell.v1.RestoreDone" => vec![7, 8, 9, 10, 11],
            _ => Vec::new(),
        };
        let admit = admission.get(name).copied();
        Self { name: name.trim_start_matches('.').to_owned(), critical, numbers, fields, admit }
    }
}

fn schema<M: Name>() -> Result<&'static MessageSchema, Status> {
    let name = format!(".{}", M::full_name());
    SCHEMAS.places.get(&name).map(|place| &SCHEMAS.messages[*place])
        .ok_or_else(|| Status::internal(format!("The adapter descriptor has no message {name}")))
}

/// What the message is. Every kind is refused for a field that its table does not have.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    /// Refused before anything is done for it.
    Request,
    /// The details of a refusal, whose evidence its reader admits.
    Refusal,
    Reply,
}

/// The refusal of a message for the field `number`, which would be lost. What an answer that cannot be read tells of is
/// unknown, so its refusal never says that nothing was applied.
fn unread(schema: &MessageSchema, number: u32, mode: Check) -> Status {
    let request = crate::status::unread_field_status(&schema.name, number);
    if mode == Check::Request {
        return request;
    }
    let status = rtdb_wire::grpc::anomaly(Anomaly::from_code(UNREAD_ANSWER, request.message()).with_prior_use_unknown());
    let refusal = data::Refusal::new(Reason::InvalidRequest(InvalidRequest {
        unread: Some(UnreadField { message: schema.name.clone(), number }), ..Default::default()
    }), data::RefusalEffect::MayHaveApplied);
    Status::with_details_and_metadata(
        status.code(), status.message(), refusal.encode_to_vec().into(), status.metadata().clone(),
    )
}

// Bound this traversal before Prost's own recursion checks run.
const PROTO_RECURSION_LIMIT: usize = 100;

fn malformed_reply(error: prost::DecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn check(bytes: &[u8], schema: &MessageSchema, mode: Check, depth: usize) -> Result<Walked, Status> {
    let mut fields = bytes;
    let (mut walked, mut queries) = (Walked::default(), 0);
    while !fields.is_empty() {
        let (tag, wire) = decode_key(&mut fields).map_err(malformed_reply)?;
        let field = match field_at(&schema.numbers, &schema.critical, tag) {
            Ok(place) => &schema.fields[place],
            Err(Outside::Extension) => return Err(crate::status::edep_refusal(super::certificate::unsupported_extension())),
            Err(Outside::NoField) => return Err(unread(schema, tag, mode)),
        };
        let memory = field.memory;
        walked.memory = walked.memory.saturating_add(memory.each);
        if field.queries {
            queries += 1;
            walked.too_many_queries |= queries > MAX_QUERIES;
        }
        if wire == WireType::LengthDelimited
            && let Some(nested) = field.child
        {
            let remaining = depth.checked_sub(1)
                .ok_or_else(|| Status::invalid_argument("Protobuf message nesting is too deep"))?;
            let length = usize::try_from(decode_varint(&mut fields).map_err(malformed_reply)?)
                .map_err(|_| Status::invalid_argument("Protobuf message is too large"))?;
            let (body, rest) = fields.split_at_checked(length)
                .ok_or_else(|| Status::invalid_argument("Protobuf message is truncated"))?;
            let inner = check(body, &SCHEMAS.messages[nested], mode, remaining)?;
            walked.memory = walked.memory.saturating_add(inner.memory);
            walked.too_many_queries |= inner.too_many_queries;
            fields = rest;
        } else {
            let before = fields.len();
            skip_field(wire, tag, &mut fields, DecodeContext::default()).map_err(malformed_reply)?;
            if wire == WireType::LengthDelimited {
                walked.memory = walked.memory.saturating_add(memory.per_byte.saturating_mul(before - fields.len()));
            }
        }
    }
    if let (Check::Reply, Some(admit)) = (mode, schema.admit) {
        admit(bytes)?;
    }
    Ok(walked)
}

/// Rejects a request that carries a field which its table, or that of a message in it, does not have, before Prost decodes it.
pub fn check_request_fields<M: Name>(bytes: &[u8]) -> Result<Walked, Status> {
    let walked = check(bytes, schema::<M>()?, Check::Request, PROTO_RECURSION_LIMIT)?;
    // The bytes of a request may stay with the message, whose fields point into them.
    let own = bytes.len().saturating_add(size_of::<M>() + TEXT_BYTES);
    Ok(Walked { memory: walked.memory.saturating_add(own), ..walked })
}

/// Decodes the wire shape for status relays. Client code uses `crate::status::decode_refusal`.
pub fn decode_refusal(bytes: &[u8]) -> Result<data::Refusal, Status> {
    check(bytes, schema::<data::Refusal>()?, Check::Refusal, PROTO_RECURSION_LIMIT)?;
    data::Refusal::decode(bytes).map_err(malformed_reply)
}

/// The codec of a client. An answer with a field that this build does not have is refused, and never taken without it.
pub struct CheckedReplyCodec<W, R> {
    prost: ProstCodec<W, R>,
}

impl<W, R> Default for CheckedReplyCodec<W, R> {
    fn default() -> Self { Self::new() }
}

impl<W, R> CheckedReplyCodec<W, R> {
    pub fn new() -> Self {
        Self { prost: ProstCodec::new() }
    }
}

impl<W: Message + Send + 'static, R: Name + Default + Send + 'static> Codec for CheckedReplyCodec<W, R> {
    type Encode = W;
    type Decode = R;
    type Encoder = ProstEncoder<W>;
    type Decoder = CheckedReply<R>;

    fn encoder(&mut self) -> Self::Encoder { self.prost.encoder() }

    fn decoder(&mut self) -> Self::Decoder {
        CheckedReply {
            schema: schema::<R>(),
            message: PhantomData,
        }
    }
}

pub struct CheckedReply<R> {
    schema: Result<&'static MessageSchema, Status>,
    message: PhantomData<R>,
}

impl<R: Message + Default> Decoder for CheckedReply<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let bytes = frame.copy_to_bytes(frame.remaining());
        let schema = self.schema.as_ref().map_err(Clone::clone)?;
        check(&bytes, schema, Check::Reply, PROTO_RECURSION_LIMIT)?;
        R::decode(bytes).map(Some).map_err(malformed_reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{evidence::certificate::UNSUPPORTED_CUT_EXTENSION, status};
    use data::edep_evidence::Observation;
    use prost::encoding::bytes::encode;

    fn assert_unread(status: Status, message: &str, number: u32, effect: data::RefusalEffect) {
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        let refusal = status::decode_refusal(&status).unwrap().unwrap();
        assert_eq!(refusal, data::Refusal::new(Reason::InvalidRequest(InvalidRequest {
            unread: Some(UnreadField { message: message.into(), number }), ..Default::default()
        }), effect));
    }

    fn check_reply<R: Name>(reply: R) -> Result<(), Status> {
        check(&reply.encode_to_vec(), schema::<R>()?, Check::Reply, PROTO_RECURSION_LIMIT).map(drop)
    }

    fn assert_unsupported_cut(status: Status) {
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(
            status::decode_refusal(&status).unwrap().unwrap().reason,
            Some(Reason::Unsupported(data::refusal::Unsupported { feature: UNSUPPORTED_CUT_EXTENSION.name.to_owned() })),
        );
    }

    #[test]
    fn client_checks_dependency_evidence_before_yielding_pages_witnesses_or_refusals() {
        let base = data::EdepEvidence { observation: Some(Observation::Base(0)) };
        let replies = |edep_evidence: Option<data::EdepEvidence>| {
            let cut = Some(data::Cut::default());
            [
                check_reply(data::PlaceCensusReply { cut: cut.clone(), edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::FamilyMemberPageReply { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::OwnerCounterPage { through: cut.clone(), edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::ChangesReply {
                    outcome: Some(data::changes_reply::Outcome::WitnessInvalidated(data::WitnessInvalidated {
                        observed: cut, edep_evidence: edep_evidence.clone(), ..Default::default()
                    })),
                    ..Default::default()
                }),
                check_reply(data::ReadReply {
                    outcome: Some(data::read_reply::Outcome::Refusal(data::Refusal {
                        edep_evidence, ..Default::default()
                    })),
                    ..Default::default()
                }),
            ]
        };
        let none = data::EdepEvidence { observation: Some(Observation::NoneThrough(0)) };
        for result in replies(Some(none)).into_iter().chain(replies(Some(base))) {
            result.unwrap();
        }
        let [census, family, counters, witness, refusal] = replies(None);
        for page in [census, family, counters, witness] {
            page.unwrap_err();
        }
        refusal.unwrap();
        let placed = [18, 2, 8, 0];
        let field = |tag, bytes: &[u8]| {
            let mut out = Vec::new();
            encode(tag, &bytes.to_vec(), &mut out);
            out
        };
        assert_unsupported_cut(check_request_fields::<data::PlaceCensusReply>(&field(8, &placed)).unwrap_err());
        assert_unsupported_cut(check_request_fields::<data::FamilyMemberPageReply>(&field(10, &placed)).unwrap_err());
        assert_unsupported_cut(check_request_fields::<data::OwnerCounterPage>(&field(10, &placed)).unwrap_err());
        assert_unsupported_cut(check_request_fields::<data::WitnessInvalidated>(&field(5, &placed)).unwrap_err());
        assert_unsupported_cut(check_request_fields::<data::Refusal>(&field(141, &placed)).unwrap_err());
    }

    #[test]
    fn registry_owner_evidence_is_admitted_even_when_the_refusal_has_no_top_level_observation() {
        let owner = |observation| data::refusal::RegistryOwnerEvidence {
            owner: 2, edep_evidence: Some(data::EdepEvidence { observation: Some(observation) }),
        };
        let mut refusal = data::Refusal::new(Reason::InvalidRequest(Default::default()), data::RefusalEffect::NotApplied);
        refusal.registry_owners.push(owner(Observation::Base(0)));
        assert_eq!(
            refusal.admitted_edep().unwrap_err().code,
            super::super::certificate::CERTIFICATE_INVALID,
        );
        let mut owner = Vec::new();
        encode(4, &vec![18, 2, 8, 0], &mut owner);
        let mut bytes = Vec::new();
        encode(135, &owner, &mut bytes);
        let mut reply = Vec::new();
        encode(2, &bytes, &mut reply);
        assert_unsupported_cut(check_request_fields::<data::ReadReply>(&reply).unwrap_err());
        let details = Status::with_details(tonic::Code::InvalidArgument, "Refused", bytes.into());
        assert_unsupported_cut(status::decode_refusal(&details).unwrap_err());
    }

    #[test]
    fn retired_operator_pool_is_refused_on_grant_root_replies() {
        use crate::operator::v1::{GrantRootSet, GrantRootsEdited};

        let mut reply = Vec::new();
        encode(1, &b"pool-a".to_vec(), &mut reply);
        for schema in [schema::<GrantRootSet>().unwrap(), schema::<GrantRootsEdited>().unwrap()] {
            assert_eq!(check(&reply, schema, Check::Reply, PROTO_RECURSION_LIMIT).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

    #[test]
    fn retired_fields_cannot_turn_into_absence_on_relay() {
        let mut footprint = Vec::new();
        encode(10, &Vec::new(), &mut footprint);
        let mut answer = Vec::new();
        encode(22, &footprint, &mut answer);
        let mut page = Vec::new();
        encode(2, &answer, &mut page);
        let mut reply = Vec::new();
        encode(1, &page, &mut reply);
        assert!(data::ReadReply::decode(reply.as_slice()).is_ok());
        assert!(check_request_fields::<data::ReadReply>(&reply).is_err());
        let mut registry_owner = Vec::new();
        encode(3, &Vec::new(), &mut registry_owner);
        let mut refusal = Vec::new();
        encode(135, &registry_owner, &mut refusal);
        assert!(decode_refusal(&refusal).is_err());
    }

    #[test]
    fn retired_shard_movement_is_refused_before_relay() {
        let mut refusal = Vec::new();
        encode(127, &Vec::new(), &mut refusal);
        assert_eq!(decode_refusal(&refusal).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn retired_keyed_topology_tags_are_refused_in_every_request_envelope() {
        let field = |tag, bytes: Vec<u8>| {
            let mut out = Vec::new();
            encode(tag, &bytes, &mut out);
            out
        };
        for edit in [
            field(4, field(3, Vec::new())),
            field(5, field(4, Vec::new())),
            field(5, field(5, Vec::new())),
        ] {
            let mutation = field(12, edit);
            let alternative = field(3, mutation.clone());
            assert!(check_request_fields::<data::SubmitRequest>(&field(5, mutation.clone())).is_err());
            assert!(check_request_fields::<data::SubmitRequest>(&field(6, alternative.clone())).is_err());
            let part = field(2, mutation);
            let false_part = field(3, alternative);
            for part in [part, false_part] {
                assert!(check_request_fields::<data::AdmitPublicationPartRequest>(&field(5, part.clone())).is_err());
                assert!(check_request_fields::<data::PublishRequest>(&field(6, part)).is_err());
            }
        }
        for tag in [5, 6] {
            assert!(check_request_fields::<data::LookupReactionLaneReply>(&field(tag, Vec::new())).is_err());
        }
    }

    #[test]
    fn a_field_that_the_build_does_not_have_is_named_wherever_it_stands() {
        let unknown = |mut request: Vec<u8>| { encode(4000, &vec![1], &mut request); request };
        let head = data::ReadRequest { database: "orders".into(), writer_epoch: Some(3), ..Default::default() };
        let named = data::ReadRequest { selector: Some(data::read_request::Selector::At(7)), ..head.clone() };
        let checked = check_request_fields::<data::ReadRequest>;
        for request in [head.encode_to_vec(), named.encode_to_vec()] {
            checked(&request).unwrap();
            assert_unread(checked(&unknown(request)).unwrap_err(), "rtdb.data.v1.ReadRequest", 4000, data::RefusalEffect::NotApplied);
        }
        let mut nested = Vec::new();
        encode(3, &unknown(Vec::new()), &mut nested);
        assert_unread(checked(&nested).unwrap_err(), "rtdb.data.v1.Query", 4000, data::RefusalEffect::NotApplied);
        let mut retired = head.encode_to_vec();
        prost::encoding::bool::encode(19, &true, &mut retired);
        assert_unread(checked(&retired).unwrap_err(), "rtdb.data.v1.ReadRequest", 19, data::RefusalEffect::NotApplied);
        assert_unread(
            decode_refusal(&unknown(Vec::new())).unwrap_err(), "rtdb.data.v1.Refusal", 4000, data::RefusalEffect::MayHaveApplied,
        );
    }

    #[test]
    fn a_retired_field_is_refused_whatever_it_asked_for() {
        use crate::cell::v1 as cell;

        fn refused<M: Name>(tag: u32, nested: &[u32]) {
            let mut bytes = Vec::new();
            encode(tag, &b"asked".to_vec(), &mut bytes);
            for outer in nested.iter().rev() {
                let mut envelope = Vec::new();
                encode(*outer, &bytes, &mut envelope);
                bytes = envelope;
            }
            let refusal = status::decode_refusal(&check_request_fields::<M>(&bytes).unwrap_err()).unwrap().unwrap();
            assert!(matches!(refusal.reason, Some(Reason::InvalidRequest(InvalidRequest { unread: Some(UnreadField { number, .. }), .. }))
                if number == tag), "{} {tag}", M::NAME);
        }
        refused::<cell::AttachRequest>(4, &[]);
        refused::<data::FamilyMemberPageRequest>(4, &[]);
        refused::<data::ReadRequest>(4, &[3, 27]);
        refused::<data::SealedReadRequest>(4, &[3, 27]);
        refused::<data::FamilyMemberPageRequest>(4, &[2, 3, 27]);

        // It asked only for evidence beside the same rows.
        refused::<data::ReadRequest>(8, &[]);
    }

    #[test]
    fn a_native_write_is_checked_as_a_typed_one_is() {
        use rtdb_wire::v1 as native;
        let checked = check_request_fields::<native::TransactRequest>;
        let put = native::Op { op: Some(native::op::Op::Put(native::Put { table: "docs".into(), ..Default::default() })) };
        let request = native::TransactRequest { ops: vec![put], ..Default::default() }.encode_to_vec();
        checked(&request).unwrap();
        let mut retired = request.clone();
        encode(11, &Vec::new(), &mut retired);
        assert_unread(checked(&retired).unwrap_err(), "rtdb.v1.TransactRequest", 11, data::RefusalEffect::NotApplied);
        let nested = |tags: &[u32], leaf: Vec<u8>| tags.iter().rev().fold(leaf, |body, tag| {
            let mut outer = Vec::new();
            encode(*tag, &body, &mut outer);
            outer
        });
        assert!(checked(&nested(&[5, 1, 1], b"side".to_vec())).is_err(), "a put that names a branch");
        assert!(checked(&nested(&[5, 4, 3], native::Index { name: "by_day".into(), ..Default::default() }.encode_to_vec())).is_ok());
        assert!(checked(&nested(&[5, 4, 3, 5000], Vec::new())).is_err(), "an index with options of an unknown kind");
    }

    #[test]
    fn retired_cut_evidence_refuses_even_if_a_later_oneof_arm_replaces_the_page() {
        let mut retired = Vec::new();
        encode(11, &vec![0], &mut retired);
        let mut page = Vec::new();
        encode(11, &retired, &mut page);
        let mut reply = Vec::new();
        encode(1, &page, &mut reply);
        encode(2, &Vec::new(), &mut reply);

        assert!(data::ChangesReply::decode(reply.as_slice()).is_ok());
        assert!(check_request_fields::<data::ChangesReply>(&reply).is_err());
    }
}

#[cfg(test)]
mod placed_wire_tests {
    use super::*;
    use crate::{cell::v1 as cell, data::v1 as data};

    fn rejected<M: Name>(tag: u32) {
        let mut bytes = Vec::new();
        prost::encoding::bytes::encode(tag, &Vec::new(), &mut bytes);
        let refused = check_request_fields::<M>(&bytes).unwrap_err();
        assert_eq!(refused.code(), tonic::Code::Unimplemented);
        let reason = crate::status::decode_refusal(&refused).unwrap().unwrap().reason;
        assert_eq!(reason, Some(data::refusal::Reason::Unsupported(data::refusal::Unsupported {
            feature: super::super::certificate::UNSUPPORTED_CUT_EXTENSION.name.to_owned(),
        })));
    }

    #[test]
    fn changes_refuses_the_retired_certificate_reuse_flag() {
        let retired_open = [13 << 3, 1];
        let mut command = Vec::new();
        prost::encoding::bytes::encode(1, &retired_open.to_vec(), &mut command);

        assert!(check_request_fields::<data::ChangesCommand>(&[10, 0]).is_ok());
        let refusal = check_request_fields::<data::ChangesCommand>(&command).unwrap_err();
        assert_eq!(refusal.code(), tonic::Code::InvalidArgument);
        assert!(refusal.message().contains("rtdb.data.v1.ChangesOpen"));
    }

    #[test]
    fn retired_placed_openings_refuse_before_prost_discards_them() {
        rejected::<data::CutCertificate>(17);
        rejected::<data::EdepEvidence>(2);
        rejected::<data::ReadPage>(12);
        rejected::<data::ReadPage>(13);
        for tag in [3, 4, 5] { rejected::<data::owner_frame::Sealed>(tag); }
        rejected::<data::Applied>(14);
        for tag in [12, 13] { rejected::<cell::PoolWatchHead>(tag); }
        for tag in [14, 15] { rejected::<cell::HeadEvidence>(tag); }
        rejected::<cell::ForkBirthEvidence>(3);
        rejected::<cell::ForkRequest>(14);
        for tag in 7..=11 { rejected::<cell::RestoreDone>(tag); }
    }
}
