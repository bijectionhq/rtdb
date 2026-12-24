//! Admit the declared protobuf shape before decoding can discard retired fields, or a choice that this build does not know.
//! The same walk sums what Prost may allocate for a request, so that its codec charges the memory before it decodes.

use std::{collections::{BTreeMap, HashMap, HashSet}, marker::PhantomData, sync::LazyLock};

use bytes::Buf;
use prost::{
    Message, Name,
    encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
};
use prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorSet, descriptor_proto::ReservedRange, field_descriptor_proto::{Label, Type},
};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use rtdb_typed::model::MAX_QUERIES;

use crate::data::v1 as data;

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

type AdmitReply = fn(&[u8]) -> Result<(), Status>;

struct MessageSchema {
    critical: Vec<u32>,
    /// Retired numbers that a request may carry, because they asked only for evidence beside the same rows.
    advisory: &'static [u32],
    /// Retired numbers that no request may carry, because what is done without them is not what the request asks for.
    binding: &'static [u32],
    reserved: Vec<ReservedRange>,
    fields: HashMap<u32, FieldSchema>,
    /// One bit for each oneof of the message.
    choices: u64,
    admit: Option<AdmitReply>,
}

struct FieldSchema {
    /// The place of a message field's type in [`Schemas::messages`].
    child: Option<usize>,
    /// The bit of the oneof that the field is an arm of, or zero.
    choice: u64,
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
        let fields: HashMap<u32, FieldSchema> = message.field.into_iter().map(|field| {
            // protoc declares an optional scalar as a oneof of its own, whose absence is no choice.
            let choice = field.oneof_index.filter(|_| !field.proto3_optional()).map_or(0, |index| 1 << index);
            let child = (field.r#type() == Type::Message)
                .then(|| *children.places.get(field.type_name()).expect("a message field has a declared type"));
            let size = child.map_or(0, |_| *children.sizes.get(field.type_name()).expect("a declared message has a size"));
            let memory = FieldMemory::of(&field, size, children.maps.contains(field.type_name()));
            let queries = matches!(name, ".rtdb.data.v1.ReadRequest" | ".rtdb.data.v1.SealedReadRequest") && field.name() == "queries";
            (field.number() as u32, FieldSchema { child, choice, memory, queries })
        }).collect();
        let choices = fields.values().fold(0, |choices, field| choices | field.choice);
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
        let advisory: &[u32] = match name {
            // observe_receiver_clock and custody_release_evidence.
            ".rtdb.v1.QueryRequest" => &[6, 7],
            // custody_release_evidence.
            ".rtdb.v1.ChangesRequest" => &[11],
            _ => &[],
        };
        let binding: &[u32] = match name {
            // offset: the page would begin at the first contributor again.
            ".rtdb.data.v1.Query.CountContributors" => &[4],
            // keyset: the page would begin at the first subject again.
            ".rtdb.data.v1.FamilyMemberPageRequest" => &[4],
            // grants: the tenants it names would not be admitted.
            ".rtdb.cell.v1.AttachRequest" => &[4],
            _ => &[],
        };
        let admit = admission.get(name).copied();
        Self { critical, advisory, binding, reserved: message.reserved_range, fields, choices, admit }
    }
}

fn schema<M: Name>() -> Result<&'static MessageSchema, Status> {
    let name = format!(".{}", M::full_name());
    SCHEMAS.places.get(&name).map(|place| &SCHEMAS.messages[*place])
        .ok_or_else(|| Status::internal(format!("The adapter descriptor has no message {name}")))
}

#[derive(Clone, Copy)]
enum Check {
    RetiredFields,
    /// A request. A choice that this build does not know is refused, because an absent one has a meaning of its own.
    Request,
    /// A request whose retired fields its decoder ignores, unless one is critical or binding.
    Choices,
    Reply,
}

impl Check {
    fn refuses_retired(self) -> bool { !matches!(self, Self::Choices) }

    fn refuses_unknown_choice(self) -> bool { matches!(self, Self::Request | Self::Choices) }
}

// Bound this traversal before Prost's own recursion checks run.
const PROTO_RECURSION_LIMIT: usize = 100;

fn malformed_reply(error: prost::DecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn check(bytes: &[u8], schema: &MessageSchema, mode: Check, depth: usize) -> Result<Walked, Status> {
    let mut fields = bytes;
    let (mut chosen, mut unknown) = (0, false);
    let (mut walked, mut queries) = (Walked::default(), 0);
    while !fields.is_empty() {
        let (tag, wire) = decode_key(&mut fields).map_err(malformed_reply)?;
        if schema.critical.contains(&tag) {
            return Err(crate::status::edep_refusal(super::certificate::unsupported_extension()));
        }
        let retired = schema.reserved.iter().any(|range| (range.start()..range.end()).contains(&(tag as i32)));
        if retired && (mode.refuses_retired() && !schema.advisory.contains(&tag) || schema.binding.contains(&tag)) {
            return Err(Status::invalid_argument("Message carries a retired protobuf field"));
        }
        let field = schema.fields.get(&tag);
        chosen |= field.map_or(0, |field| field.choice);
        unknown |= field.is_none() && !retired;
        let memory = field.map_or(FieldMemory::default(), |field| field.memory);
        walked.memory = walked.memory.saturating_add(memory.each);
        if field.is_some_and(|field| field.queries) {
            queries += 1;
            walked.too_many_queries |= queries > MAX_QUERIES;
        }
        if wire == WireType::LengthDelimited
            && let Some(nested) = field.and_then(|field| field.child)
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
    if mode.refuses_unknown_choice() && unknown && chosen != schema.choices {
        return Err(Status::invalid_argument("Message leaves a choice open and carries a field that this build does not know"));
    }
    if let (Check::Reply, Some(admit)) = (mode, schema.admit) {
        admit(bytes)?;
    }
    Ok(walked)
}

fn check_request<M: Name>(bytes: &[u8], mode: Check) -> Result<Walked, Status> {
    let walked = check(bytes, schema::<M>()?, mode, PROTO_RECURSION_LIMIT)?;
    // The bytes of a request may stay with the message, whose fields point into them.
    let own = bytes.len().saturating_add(size_of::<M>() + TEXT_BYTES);
    Ok(Walked { memory: walked.memory.saturating_add(own), ..walked })
}

/// Rejects reserved numbers, except the advisory ones, and unknown choices in a request and its declared message fields before Prost decodes it.
pub fn check_request_fields<M: Name>(bytes: &[u8]) -> Result<Walked, Status> {
    check_request::<M>(bytes, Check::Request)
}

/// Rejects a request, or a message in it, that leaves a oneof without an arm and carries a field unknown to this build. Prost
/// drops the field, so a new arm would pass for the absent choice: a read at a cut that a later build can name would answer the head.
pub fn check_request_choices<M: Name>(bytes: &[u8]) -> Result<Walked, Status> {
    check_request::<M>(bytes, Check::Choices)
}

/// Decodes the wire shape for status relays. Client code uses `crate::status::decode_refusal`.
pub fn decode_refusal(bytes: &[u8]) -> Result<data::Refusal, Status> {
    check(bytes, schema::<data::Refusal>()?, Check::RetiredFields, PROTO_RECURSION_LIMIT)?;
    data::Refusal::decode(bytes).map_err(malformed_reply)
}

pub(crate) struct CheckedReplyCodec<W, R> {
    prost: ProstCodec<W, R>,
}

impl<W, R> CheckedReplyCodec<W, R> {
    pub(crate) fn new() -> Self {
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

pub(crate) struct CheckedReply<R> {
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
    use data::{edep_evidence::Observation, refusal::Reason};
    use prost::encoding::bytes::encode;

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
    fn an_unknown_arm_of_a_choice_never_passes_for_an_absent_choice() {
        let unknown = |mut request: Vec<u8>| { encode(4000, &vec![1], &mut request); request };
        let head = data::ReadRequest { database: "orders".into(), writer_epoch: Some(3), ..Default::default() };
        let named = data::ReadRequest { selector: Some(data::read_request::Selector::At(7)), ..head.clone() };
        let checks = [check_request_choices::<data::ReadRequest>, check_request_fields::<data::ReadRequest>];
        for check in checks {
            check(&head.encode_to_vec()).unwrap();
            check(&unknown(named.encode_to_vec())).unwrap();
            assert_eq!(check(&unknown(head.encode_to_vec())).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        let mut nested = Vec::new();
        encode(3, &unknown(Vec::new()), &mut nested);
        assert!(check_request_choices::<data::ReadRequest>(&nested).is_err(), "a query of an unknown shape");
        let mut retired = head.encode_to_vec();
        prost::encoding::bool::encode(19, &true, &mut retired);
        check_request_choices::<data::ReadRequest>(&retired).unwrap();
        assert!(decode_refusal(&unknown(Vec::new())).is_ok(), "a reply may grow");
    }

    #[test]
    fn a_request_that_asks_for_something_else_in_a_retired_field_is_refused_whatever_checks_it() {
        use crate::cell::v1 as cell;

        fn refused<M: Name>(tag: u32, nested: &[u32]) {
            let mut bytes = Vec::new();
            encode(tag, &b"asked".to_vec(), &mut bytes);
            for outer in nested.iter().rev() {
                let mut envelope = Vec::new();
                encode(*outer, &bytes, &mut envelope);
                bytes = envelope;
            }
            for check in [check_request_choices::<M>, check_request_fields::<M>] {
                assert_eq!(check(&bytes).unwrap_err().message(), "Message carries a retired protobuf field", "{} {tag}", M::NAME);
            }
        }
        refused::<cell::AttachRequest>(4, &[]);
        refused::<data::FamilyMemberPageRequest>(4, &[]);
        refused::<data::ReadRequest>(4, &[3, 27]);
        refused::<data::SealedReadRequest>(4, &[3, 27]);
        refused::<data::FamilyMemberPageRequest>(4, &[2, 3, 27]);

        let mut ignored = Vec::new();
        encode(8, &b"evidence".to_vec(), &mut ignored);
        check_request_choices::<data::ReadRequest>(&ignored).unwrap();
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
        assert_eq!(checked(&retired).unwrap_err().message(), "Message carries a retired protobuf field");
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
        assert_eq!(refusal.message(), "Message carries a retired protobuf field");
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
