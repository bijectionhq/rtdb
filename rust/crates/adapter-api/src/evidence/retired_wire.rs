//! Admit the declared protobuf shape before decoding can discard retired fields.

use std::{collections::HashMap, marker::PhantomData, sync::LazyLock};

use bytes::Buf;
use prost::{
    Message, Name,
    encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
};
use prost_types::{
    DescriptorProto, FileDescriptorSet, descriptor_proto::ReservedRange, field_descriptor_proto::Type,
};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use super::certificate::CutVerifier;
use crate::data::v1 as data;

type AdmitReply = fn(&[u8], Option<&'static dyn CutVerifier>) -> Result<(), Status>;

struct MessageSchema {
    reserved: Vec<ReservedRange>,
    children: HashMap<u32, String>,
    admit: Option<AdmitReply>,
}

macro_rules! reply_admission {
    ($($message:ty),+ $(,)?) => {
        HashMap::<String, AdmitReply>::from([
            $((
                format!(".{}", <$message as Name>::full_name()),
                (|bytes, verifier| {
                    let reply = <$message>::decode(bytes).map_err(malformed_reply)?;
                    reply.admitted_edep(verifier).map(drop).map_err(crate::status::edep_refusal)
                }) as AdmitReply,
            )),+
        ])
    };
}

static SCHEMAS: LazyLock<HashMap<String, MessageSchema>> = LazyLock::new(|| {
    let descriptor = include_bytes!(concat!(env!("OUT_DIR"), "/adapter-descriptor.bin"));
    let files = FileDescriptorSet::decode(descriptor.as_slice())
        .expect("Prost emits the adapter descriptor and messages from the same schema");
    let admission = reply_admission![
        data::Refusal,
        data::WitnessInvalidated,
        data::FamilyMemberPageReply,
        data::OwnerCounterPage,
        data::PlaceCensusReply,
    ];
    let mut schemas = HashMap::new();
    for file in files.file {
        let package = file.package.unwrap_or_default();
        let package = if package.is_empty() { package } else { format!(".{package}") };
        for message in file.message_type {
            register(&mut schemas, &admission, &package, message);
        }
    }
    schemas
});

fn register(
    schemas: &mut HashMap<String, MessageSchema>,
    admission: &HashMap<String, AdmitReply>,
    parent: &str,
    message: DescriptorProto,
) {
    let name = format!("{parent}.{}", message.name());
    let children = message.field.into_iter()
        .filter(|field| field.r#type() == Type::Message)
        .map(|field| (field.number() as u32, field.type_name.expect("a message field has a type name")))
        .collect();
    for nested in message.nested_type {
        register(schemas, admission, &name, nested);
    }
    let admit = admission.get(&name).copied();
    schemas.insert(name, MessageSchema { reserved: message.reserved_range, children, admit });
}

fn schema<M: Name>() -> Result<&'static MessageSchema, Status> {
    let name = M::full_name();
    SCHEMAS.get(&format!(".{name}"))
        .ok_or_else(|| Status::internal(format!("The adapter descriptor has no message {name}")))
}

#[derive(Clone, Copy)]
enum Check {
    RetiredFields,
    Reply(Option<&'static dyn CutVerifier>),
}

// Bound this traversal before Prost's own recursion checks run.
const PROTO_RECURSION_LIMIT: usize = 100;

fn malformed_reply(error: prost::DecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn check(bytes: &[u8], schema: &MessageSchema, mode: Check, depth: usize) -> Result<(), Status> {
    let mut fields = bytes;
    while !fields.is_empty() {
        let (tag, wire) = decode_key(&mut fields).map_err(malformed_reply)?;
        if schema.reserved.iter().any(|range| (range.start()..range.end()).contains(&(tag as i32))) {
            return Err(Status::invalid_argument("Message carries a retired protobuf field"));
        }
        if wire == WireType::LengthDelimited
            && let Some(nested) = schema.children.get(&tag)
        {
            let remaining = depth.checked_sub(1)
                .ok_or_else(|| Status::invalid_argument("Protobuf message nesting is too deep"))?;
            let length = usize::try_from(decode_varint(&mut fields).map_err(malformed_reply)?)
                .map_err(|_| Status::invalid_argument("Protobuf message is too large"))?;
            let (body, rest) = fields.split_at_checked(length)
                .ok_or_else(|| Status::invalid_argument("Protobuf message is truncated"))?;
            check(body, &SCHEMAS[nested], mode, remaining)?;
            fields = rest;
        } else {
            skip_field(wire, tag, &mut fields, DecodeContext::default()).map_err(malformed_reply)?;
        }
    }
    if let (Check::Reply(verifier), Some(admit)) = (mode, schema.admit) {
        admit(bytes, verifier)?;
    }
    Ok(())
}

/// Rejects reserved numbers in a request and its declared message fields before Prost decodes it.
pub fn check_request_fields<M: Name>(bytes: &[u8]) -> Result<(), Status> {
    check(bytes, schema::<M>()?, Check::RetiredFields, PROTO_RECURSION_LIMIT)
}

/// Decodes the wire shape for status relays. Client code uses `crate::status::decode_refusal`.
pub fn decode_refusal(bytes: &[u8]) -> Result<data::Refusal, Status> {
    check_request_fields::<data::Refusal>(bytes)?;
    data::Refusal::decode(bytes).map_err(malformed_reply)
}

pub(crate) struct CheckedReplyCodec<W, R> {
    prost: ProstCodec<W, R>,
    verifier: Option<&'static dyn CutVerifier>,
}

impl<W, R> CheckedReplyCodec<W, R> {
    pub(crate) fn new(verifier: Option<&'static dyn CutVerifier>) -> Self {
        Self { prost: ProstCodec::new(), verifier }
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
            verifier: self.verifier,
            message: PhantomData,
        }
    }
}

pub(crate) struct CheckedReply<R> {
    schema: Result<&'static MessageSchema, Status>,
    verifier: Option<&'static dyn CutVerifier>,
    message: PhantomData<R>,
}

impl<R: Message + Default> Decoder for CheckedReply<R> {
    type Item = R;
    type Error = Status;

    fn decode(&mut self, frame: &mut DecodeBuf<'_>) -> Result<Option<R>, Status> {
        let bytes = frame.copy_to_bytes(frame.remaining());
        let schema = self.schema.as_ref().map_err(Clone::clone)?;
        check(&bytes, schema, Check::Reply(self.verifier), PROTO_RECURSION_LIMIT)?;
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
        check(&reply.encode_to_vec(), schema::<R>()?, Check::Reply(None), PROTO_RECURSION_LIMIT)
    }

    fn assert_unsupported_cut(status: Status) {
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(
            status::decode_refusal(&status, None).unwrap().unwrap().reason,
            Some(Reason::Unsupported(data::refusal::Unsupported { feature: UNSUPPORTED_CUT_EXTENSION.name.to_owned() })),
        );
    }

    #[test]
    fn client_checks_dependency_evidence_before_yielding_pages_witnesses_or_refusals() {
        let placed = data::EdepEvidence {
            observation: Some(Observation::CriticalPlaced(data::PlacedEdepEvidence { version: Some(0) })),
        };
        let base = data::EdepEvidence { observation: Some(Observation::Base(0)) };
        let replies = |edep_evidence: Option<data::EdepEvidence>| {
            [
                check_reply(data::PlaceCensusReply { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::FamilyMemberPageReply { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::OwnerCounterPage { edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::ChangesReply {
                    outcome: Some(data::changes_reply::Outcome::WitnessInvalidated(data::WitnessInvalidated {
                        edep_evidence: edep_evidence.clone(), ..Default::default()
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
        for result in replies(None).into_iter().chain(replies(Some(base))) {
            result.unwrap();
        }
        for result in replies(Some(placed)) {
            assert_unsupported_cut(result.unwrap_err());
        }
    }

    #[test]
    fn registry_owner_evidence_is_admitted_even_when_the_refusal_has_no_top_level_observation() {
        let owner = |observation| data::refusal::RegistryOwnerEvidence {
            owner: 2, edep_evidence: Some(data::EdepEvidence { observation: Some(observation) }),
        };
        let mut refusal = data::Refusal::new(Reason::InvalidRequest(data::Empty {}), data::RefusalEffect::NotApplied);
        refusal.registry_owners.push(owner(Observation::Base(0)));
        assert_eq!(
            refusal.admitted_edep(None).unwrap_err().code,
            super::super::certificate::CERTIFICATE_INVALID,
        );
        refusal.registry_owners[0] = owner(Observation::CriticalPlaced(data::PlacedEdepEvidence { version: Some(0) }));
        assert_unsupported_cut(check_reply(data::ReadReply {
            outcome: Some(data::read_reply::Outcome::Refusal(refusal.clone())),
            ..Default::default()
        }).unwrap_err());
        let details = Status::with_details(tonic::Code::InvalidArgument, "Refused", refusal.encode_to_vec().into());
        assert_unsupported_cut(status::decode_refusal(&details, None).unwrap_err());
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
