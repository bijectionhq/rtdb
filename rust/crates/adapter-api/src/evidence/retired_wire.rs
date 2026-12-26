//! Admits a message only if its table has every field that it carries. Prost drops the others, so a request with a retired
//! field, or with one of a later build, would run without what it asks for, and a client would take an answer for whole.
//! `rtdb_wire::fields` has the walk, and this file has the rules of the adapter's protocols and their refusals.
//! The same walk sums what Prost may allocate for a request, so that its codec charges the memory before it decodes.

use std::{collections::HashMap, marker::PhantomData, sync::LazyLock};

use bytes::Buf;
use prost::{Message, Name};
use tonic::{Status, codec::{Codec, DecodeBuf, Decoder}};
use tonic_prost::{ProstCodec, ProstEncoder};

use rtdb_typed::model::MAX_QUERIES;
use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind};
pub use rtdb_wire::fields::Walked;
use rtdb_wire::fields::{Admit, Fault, Rules, Schemas, TEXT_BYTES};

use crate::data::v1::{self as data, refusal::{InvalidRequest, Reason, UnreadField}};

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

/// An answer carries a field that this build does not have. What it tells of may have happened.
pub const UNREAD_ANSWER: Code = Code::new("rtdb.adapter/unread-answer", Kind::Incorrect(IncorrectKind::Invalid));

type AdmitReply = Admit<Status>;
type MessageSchema = rtdb_wire::fields::MessageSchema<Status>;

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

static SCHEMAS: LazyLock<Schemas<Status>> = LazyLock::new(|| {
    let admission = reply_admission![
        data::Refusal,
        data::ReadPage,
        data::RowChangePage,
        data::WitnessInvalidated,
        data::FamilyMemberPageReply,
        data::OwnerCounterPage,
        data::PlaceCensusReply,
        data::PlanJoinOrderAnswer,
    ];
    let descriptors: [(&[u8], &[(&str, usize)]); 2] = [
        (include_bytes!(concat!(env!("OUT_DIR"), "/adapter-descriptor.bin")), MESSAGE_SIZES),
        (rtdb_wire::DESCRIPTOR, rtdb_wire::MESSAGE_SIZES),
    ];
    Schemas::of(&descriptors, &Rules { extensions: &extensions, most: &most, admit: &|name| admission.get(name).copied() })
});

/// Numbers of a placed certificate, which this build cannot check.
fn extensions(message: &str) -> &'static [u32] {
    match message {
        ".rtdb.data.v1.EdepEvidence" => &[2],
        ".rtdb.data.v1.CutCertificate" => &[17],
        ".rtdb.data.v1.ReadPage" => &[12, 13],
        ".rtdb.data.v1.OwnerFrame.Sealed" => &[3, 4, 5],
        ".rtdb.data.v1.Applied" => &[14],
        ".rtdb.cell.v1.PoolWatchHead" => &[12, 13],
        ".rtdb.cell.v1.HeadEvidence" => &[14, 15],
        ".rtdb.cell.v1.ForkBirthEvidence" => &[3],
        ".rtdb.cell.v1.ForkRequest" => &[14],
        ".rtdb.cell.v1.RestoreDone" => &[7, 8, 9, 10, 11],
        _ => &[],
    }
}

/// A read names at most [`MAX_QUERIES`] queries.
fn most(message: &str, field: &str) -> Option<usize> {
    (matches!(message, ".rtdb.data.v1.ReadRequest" | ".rtdb.data.v1.SealedReadRequest") && field == "queries").then_some(MAX_QUERIES)
}

fn schema<M: Name>() -> Result<&'static MessageSchema, Status> {
    SCHEMAS.schema::<M>().ok_or_else(|| Status::internal(format!("The adapter descriptor has no message {}", M::full_name())))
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
fn unread(message: &str, number: u32, mode: Check) -> Status {
    let request = crate::status::unread_field_status(message, number);
    if mode == Check::Request {
        return request;
    }
    let status = rtdb_wire::grpc::anomaly(Anomaly::from_code(UNREAD_ANSWER, request.message()).with_prior_use_unknown());
    let refusal = data::Refusal::new(Reason::InvalidRequest(InvalidRequest {
        unread: Some(UnreadField { message: message.to_owned(), number }), ..Default::default()
    }), data::RefusalEffect::MayHaveApplied);
    Status::with_details_and_metadata(
        status.code(), status.message(), refusal.encode_to_vec().into(), status.metadata().clone(),
    )
}

fn malformed_reply(error: prost::DecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn check(bytes: &[u8], schema: &'static MessageSchema, mode: Check) -> Result<Walked, Status> {
    SCHEMAS.walk(schema, bytes, mode == Check::Reply).map_err(|fault| match fault {
        Fault::NoField { message, number } => unread(message, number, mode),
        Fault::Extension => crate::status::edep_refusal(super::certificate::unsupported_extension()),
        Fault::Refused(status) => status,
        fault @ (Fault::Malformed(_) | Fault::TooDeep | Fault::TooLarge | Fault::Truncated | Fault::NoSchema) => {
            Status::invalid_argument(fault.to_string())
        }
    })
}

/// Rejects a request that carries a field which its table, or that of a message in it, does not have, before Prost decodes it.
pub fn check_request_fields<M: Name>(bytes: &[u8]) -> Result<Walked, Status> {
    let walked = check(bytes, schema::<M>()?, Check::Request)?;
    // The bytes of a request may stay with the message, whose fields point into them.
    let own = bytes.len().saturating_add(size_of::<M>() + TEXT_BYTES);
    Ok(Walked { memory: walked.memory.saturating_add(own), ..walked })
}

/// Before decoding metadata or a reply assembled from pages, admit its fields as for a single reply frame.
/// An unknown field here leaves a write open, even if the remaining fields would say it did nothing.
pub fn check_reply_fields<M: Name>(bytes: &[u8]) -> Result<(), Status> {
    check(bytes, schema::<M>()?, Check::Reply).map(drop)
}

/// Decodes the wire shape for status relays. Client code uses `crate::status::decode_refusal`.
pub fn decode_refusal(bytes: &[u8]) -> Result<data::Refusal, Status> {
    check(bytes, schema::<data::Refusal>()?, Check::Refusal)?;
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
        check(&bytes, schema, Check::Reply)?;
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
        check(&reply.encode_to_vec(), schema::<R>()?, Check::Reply).map(drop)
    }

    #[test]
    fn unread_error_metadata_is_never_an_unapplied_request() {
        type Error = rtdb_wire::error::v1::Error;
        let mut bytes = Error::default().encode_to_vec();
        assert!(check_reply_fields::<Error>(&bytes).is_ok());
        bytes.extend_from_slice(&[0xf8, 0x7f, 0x01]);
        let status = check_reply_fields::<Error>(&bytes).unwrap_err();
        let refusal = status::decode_refusal(&status).unwrap().unwrap();
        assert_eq!(refusal.effect(), data::refusal::Effect::MayHaveApplied);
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
            let cut = Some(data::Cut { database_id: vec![0; 16].into(), position: Some(0), ..Default::default() });
            [
                check_reply(data::PlaceCensusReply { cut: cut.clone(), edep_evidence: edep_evidence.clone(), ..Default::default() }),
                check_reply(data::FamilyMemberPageReply { ceiling: Some(0), edep_evidence: edep_evidence.clone(), ..Default::default() }),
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
    fn checked_replies_apply_custody_without_a_certificate() {
        let cut = Some(data::Cut { database_id: vec![0; 16].into(), position: Some(2), ..Default::default() });
        let evidence = |n| Some(data::EdepEvidence { observation: Some(Observation::NoneThrough(n)) });
        let mut page = data::ReadPage {
            cut: cut.clone(), edep_evidence: evidence(2), answers: vec![data::Answer {
                summary_footprint: Some(data::ReadFootprint { edep_evidence: evidence(3), ..Default::default() }),
                ..Default::default()
            }], ..Default::default()
        };
        assert!(check_reply(page.clone()).is_err());
        page.edep_evidence = evidence(3);
        check_reply(page).unwrap();
        let change = data::RowChangePage { through: cut, edep_evidence: evidence(1), ..Default::default() };
        assert!(check_reply(change).is_err());
    }

    #[test]
    fn registry_owner_evidence_is_admitted_even_when_the_refusal_has_no_top_level_observation() {
        let owner = |observation| data::refusal::RegistryOwnerEvidence {
            owner: Some(2), edep_evidence: Some(data::EdepEvidence { observation: Some(observation) }),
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
            assert_eq!(check(&reply, schema, Check::Reply).unwrap_err().code(), tonic::Code::InvalidArgument);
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
