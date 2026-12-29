//! Admits a message only if its table has every field that it carries. Prost drops the others, so a request with a retired
//! field, or with one of a later build, would run without what it asks for, and a client would take an answer for whole.
//! `rtdb_wire::fields` has the walk, and this file has the rules of the adapter's protocols and their refusals.
//! The same walk sums what Prost may allocate for a request, so that its codec charges the memory before it decodes.

use std::sync::LazyLock;

use prost::{Message, Name};

use crate::MAX_QUERIES;
use rtdb_value::error::{Anomaly, Code, Kind, UnsupportedKind};
pub use rtdb_wire::fields::Walked;
use rtdb_wire::{fields::{Fault, Rules, Schemas, TEXT_BYTES}, status::Status};

use super::retired_wire_step::{Check, admit_evidence, query_limit, request_memory, unread_effect_unknown};
use crate::v1::tables::{self as data, Reason, refusal::{InvalidRequest, UnreadField}};

#[cfg(feature = "grpc")]
mod codec;
#[cfg(feature = "grpc")]
pub use codec::{AdapterFields, Affordable, CheckedReply, CheckedReplyCodec};

include!(concat!(env!("OUT_DIR"), "/message-sizes.rs"));

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const UNSUPPORTED_CUT_EXTENSION: Code = Code {
    name: "rtdb.adapter/unsupported-cut-extension",
    kind: Kind::Unsupported(UnsupportedKind::Unsupported),
    detail: None,
};

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.raised_by(UNSUPPORTED_CUT_EXTENSION), out.message is Some,
))]
pub(crate) fn unsupported_extension() -> Anomaly {
    Anomaly::from_code(UNSUPPORTED_CUT_EXTENSION, "The cut requires an installed cut verifier")
}

pub use rtdb_wire::fields::UNREAD_ANSWER;

type MessageSchema = rtdb_wire::fields::MessageSchema<Status>;

static SCHEMAS: LazyLock<Schemas<Status>> = LazyLock::new(|| {
    let descriptors: [(&[u8], &[(&str, usize)]); 2] = [
        (include_bytes!(concat!(env!("OUT_DIR"), "/adapter-descriptor.bin")), MESSAGE_SIZES),
        (rtdb_wire::DESCRIPTOR, rtdb_wire::MESSAGE_SIZES),
    ];
    Schemas::of(&descriptors, &Rules { extensions: &rtdb_wire::fields::adapter_extensions, most: &most, admit: &|_| None })
});

/// A read names at most [`MAX_QUERIES`] queries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if message@ == ".rtdb.v1.QueryRequest"@ && field@ == "queries"@ {
        Some(MAX_QUERIES)
    } else {
        None
    },
))]
fn most(message: &str, field: &str) -> Option<usize> {
    query_limit(message, field, MAX_QUERIES)
}

fn schema<M: Name>() -> Result<&'static MessageSchema, Status> {
    SCHEMAS.schema::<M>().ok_or_else(|| Status::internal(format!("The adapter descriptor has no message {}", M::full_name())))
}

/// The refusal of a message for the field `number`, which would be lost. What an answer that cannot be read tells of is
/// unknown, so its refusal never says that nothing was applied.
fn unread(message: &str, number: u32, mode: Check) -> Status {
    let request = crate::status::unread_field_status(message, number);
    if !unread_effect_unknown(mode) {
        return request;
    }
    let error = Anomaly::from_code(UNREAD_ANSWER, request.message()).with_prior_use_unknown();
    let refusal = data::Refusal::new(Reason::InvalidRequest(InvalidRequest {
        unread: Some(UnreadField { message: message.to_owned(), number }), ..Default::default()
    }), data::RefusalEffect::MayHaveApplied);
    rtdb_wire::status::anomaly_with_details(error, refusal.encode_to_vec().into())
}

fn malformed_reply(error: prost::DecodeError) -> Status {
    Status::invalid_argument(error.to_string())
}

fn check(bytes: &[u8], schema: &'static MessageSchema, mode: Check) -> Result<Walked, Status> {
    SCHEMAS.walk(schema, bytes, admit_evidence(mode)).map_err(|fault| match fault {
        Fault::NoField { message, number } => unread(message, number, mode),
        Fault::Extension => crate::status::extension_refusal(unsupported_extension()),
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
    let memory = request_memory(walked.memory, bytes.len(), size_of::<M>(), TEXT_BYTES);
    Ok(Walked { memory, ..walked })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status;
    use prost::encoding::bytes::encode;

    #[test]
    fn only_queries_on_the_read_message_have_a_descriptor_limit() {
        let message = ".rtdb.v1.QueryRequest";
        assert_eq!(most(message, "queries"), Some(MAX_QUERIES));
        assert_eq!(most(message, "query"), None);
        assert_eq!(most(message, "Queries"), None);
        for other in ["rtdb.v1.QueryRequest", ".rtdb.v1.QueryRequestExtra", ".rtdb.v1.tables.ReadPage"] {
            assert_eq!(most(other, "queries"), None);
        }
    }

    #[test]
    fn request_charge_saturates_during_retention_and_during_the_final_sum() {
        assert_eq!(request_memory(5, 7, 11, 13), 36);
        assert_eq!(request_memory(0, 0, usize::MAX, 1), usize::MAX);
        assert_eq!(request_memory(0, usize::MAX, 1, 0), usize::MAX);
        assert_eq!(request_memory(1, usize::MAX, 0, 0), usize::MAX);
    }

    fn assert_unread(status: Status, message: &str, number: u32, effect: data::RefusalEffect) {
        assert_eq!(status.code(), rtdb_wire::status::Code::InvalidArgument);
        let refusal = status::decode_refusal(&status).unwrap().unwrap();
        assert_eq!(refusal, data::Refusal::new(Reason::InvalidRequest(InvalidRequest {
            unread: Some(UnreadField { message: message.into(), number }), ..Default::default()
        }), effect));
    }

    fn check_reply<R: Name>(reply: R) -> Result<(), Status> {
        check(&reply.encode_to_vec(), schema::<R>()?, Check::Reply).map(drop)
    }

    #[test]
    fn retirement_admits_both_wire_messages_and_adapter_refusals() {
        use crate::operator::v1::{RetirePoolReply, retire_pool_reply::Outcome};
        let retired = rtdb_wire::operator::v1::PoolRetired { pool: "east".into(), position: 1 };
        let refusal = data::Refusal::new(Reason::InvalidRequest(Default::default()), data::RefusalEffect::NotApplied);
        for outcome in [Outcome::Retired(retired), Outcome::Refusal(refusal)] {
            let bytes = RetirePoolReply { outcome: Some(outcome) }.encode_to_vec();
            check_reply_fields::<RetirePoolReply>(&bytes).unwrap();
        }
        let mut nested = Vec::new();
        encode(4000, &Vec::new(), &mut nested);
        let mut bytes = Vec::new();
        encode(1, &nested, &mut bytes);
        assert_unread(check_reply_fields::<RetirePoolReply>(&bytes).unwrap_err(),
            "rtdb.operator.v1.PoolRetired", 4000, data::RefusalEffect::MayHaveApplied);
    }

    #[test]
    fn changes_refuses_retired_delivery_evidence() {
        let mut bytes = Vec::new();
        encode(102, &Vec::new(), &mut bytes);
        let status = check_reply_fields::<crate::v1::ChangesFrame>(&bytes).unwrap_err();
        assert_unread(status, "rtdb.v1.ChangesFrame", 102, data::RefusalEffect::MayHaveApplied);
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

    #[test]
    fn a_retired_refusal_field_is_refused_on_a_reply_and_in_status_details() {
        for number in [113, 135, 177] {
            let mut bytes = Vec::new();
            encode(number, &vec![8, 0], &mut bytes);
            let mut reply = Vec::new();
            encode(5, &bytes, &mut reply);
            assert!(check_request_fields::<crate::v1::QueryFrame>(&reply).is_err(), "{number}");
            let details = Status::with_details(rtdb_wire::status::Code::InvalidArgument, "Refused", bytes.into());
            assert!(status::decode_refusal(&details).is_err(), "{number}");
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
        encode(4, &page, &mut reply);
        assert!(crate::v1::QueryFrame::decode(reply.as_slice()).is_ok());
        assert!(check_request_fields::<crate::v1::QueryFrame>(&reply).is_err());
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
        assert_eq!(decode_refusal(&refusal).unwrap_err().code(), rtdb_wire::status::Code::InvalidArgument);
    }

    #[test]
    fn a_field_that_the_build_does_not_have_is_named_wherever_it_stands() {
        let unknown = |mut request: Vec<u8>| { encode(4000, &vec![1], &mut request); request };
        let head = crate::v1::QueryRequest { database: "orders".into(), writer_epoch: Some(3), ..Default::default() };
        let named = crate::v1::QueryRequest { selector: Some(crate::v1::query_request::Selector::At(7)), ..head.clone() };
        let checked = check_request_fields::<crate::v1::QueryRequest>;
        for request in [head.encode_to_vec(), named.encode_to_vec()] {
            checked(&request).unwrap();
            assert_unread(checked(&unknown(request)).unwrap_err(), "rtdb.v1.QueryRequest", 4000, data::RefusalEffect::NotApplied);
        }
        let mut nested = Vec::new();
        encode(3, &unknown(Vec::new()), &mut nested);
        assert_unread(checked(&nested).unwrap_err(), "rtdb.v1.tables.Query", 4000, data::RefusalEffect::NotApplied);
        let mut retired = head.encode_to_vec();
        prost::encoding::bool::encode(19, &true, &mut retired);
        assert_unread(checked(&retired).unwrap_err(), "rtdb.v1.QueryRequest", 19, data::RefusalEffect::NotApplied);
        assert_unread(
            decode_refusal(&unknown(Vec::new())).unwrap_err(), "rtdb.v1.tables.Refusal", 4000, data::RefusalEffect::MayHaveApplied,
        );
    }

    #[test]
    fn a_retired_field_is_refused_whatever_it_asked_for() {
        use crate::peer::observation::v1 as cell;

        fn refused<M: Name>(tag: u32, nested: &[u32]) {
            let mut bytes = Vec::new();
            encode(tag, &b"asked".to_vec(), &mut bytes);
            for outer in nested.iter().rev() {
                let mut envelope = Vec::new();
                encode(*outer, &bytes, &mut envelope);
                bytes = envelope;
            }
            let refusal = status::decode_refusal(&check_request_fields::<M>(&bytes).unwrap_err()).unwrap().unwrap();
            assert!(matches!(refusal.reason(), Some(Reason::InvalidRequest(InvalidRequest { unread: Some(UnreadField { number, .. }), .. }))
                if number == tag), "{} {tag}", M::NAME);
        }
        refused::<crate::v1::QueryRequest>(4, &[3, 27]);

        // It asked only for evidence beside the same rows.
        for tag in [8, 24, 31, 32, 41] {
            refused::<crate::v1::QueryRequest>(tag, &[]);
        }
    }

    #[test]
    fn a_native_write_is_checked_as_a_typed_one_is() {
        use crate::v1 as native;
        let checked = check_request_fields::<crate::v1::TransactRequest>;
        let put = crate::v1::tables::Mutation { op: Some(crate::v1::tables::mutation::Op::PutRows(native::Put { table: "docs".into(), ..Default::default() })) };
        let request = crate::v1::TransactRequest { mutations: vec![put], ..Default::default() }.encode_to_vec();
        checked(&request).unwrap();
        let mut retired = request.clone();
        encode(8, &Vec::new(), &mut retired);
        assert_unread(checked(&retired).unwrap_err(), "rtdb.v1.TransactRequest", 8, data::RefusalEffect::NotApplied);
        let nested = |tags: &[u32], leaf: Vec<u8>| tags.iter().rev().fold(leaf, |body, tag| {
            let mut outer = Vec::new();
            encode(*tag, &body, &mut outer);
            outer
        });
        assert!(checked(&nested(&[5, 32, 1], b"side".to_vec())).is_err(), "a put that names a branch");
        assert!(checked(&nested(&[5, 35, 3], native::Index { name: "by_day".into(), ..Default::default() }.encode_to_vec())).is_ok());
        assert!(checked(&nested(&[5, 35, 3, 5000], Vec::new())).is_err(), "an index with options of an unknown kind");
    }

    #[test]
    fn retired_cut_evidence_refuses_even_if_a_later_oneof_arm_replaces_the_page() {
        let mut retired = Vec::new();
        encode(11, &vec![0], &mut retired);
        let mut page = Vec::new();
        encode(11, &retired, &mut page);
        let mut reply = Vec::new();
        encode(22, &page, &mut reply);
        encode(23, &Vec::new(), &mut reply);

        assert!(crate::v1::ChangesFrame::decode(reply.as_slice()).is_ok());
        assert!(check_request_fields::<crate::v1::ChangesFrame>(&reply).is_err());
    }
}

#[cfg(test)]
mod placed_wire_tests {
    use super::*;
    use crate::{peer::observation::v1 as cell, v1::tables as data};

    fn rejected<M: Name>(tag: u32) {
        let mut bytes = Vec::new();
        prost::encoding::bytes::encode(tag, &Vec::new(), &mut bytes);
        let refused = check_request_fields::<M>(&bytes).unwrap_err();
        assert_eq!(refused.code(), rtdb_wire::status::Code::Unimplemented);
        let reason = crate::status::decode_refusal(&refused).unwrap().unwrap().reason();
        assert_eq!(reason, Some(data::Reason::Unsupported(data::Unsupported {
            feature: UNSUPPORTED_CUT_EXTENSION.name.to_owned(),
        })));
    }

    #[test]
    fn changes_accepts_direct_commands_and_rejects_retired_envelopes() {
        use crate::v1::{ChangesRequest, changes_request::Command};

        for command in [Command::Scan(Default::default()), Command::Open(Default::default())] {
            let request = ChangesRequest { command: Some(command) };
            let bytes = request.encode_to_vec();
            assert!(check_request_fields::<ChangesRequest>(&bytes).is_ok());
            assert_eq!(ChangesRequest::decode(bytes.as_slice()).unwrap(), request);
        }
        for retired in [[10, 0], [18, 0]] {
            assert!(check_request_fields::<ChangesRequest>(&retired).is_err());
        }
    }

    #[test]
    fn changes_refuses_the_retired_certificate_reuse_flag() {
        let retired_open = [13 << 3, 1];
        let mut command = Vec::new();
        prost::encoding::bytes::encode(22, &retired_open.to_vec(), &mut command);

        assert!(check_request_fields::<crate::v1::ChangesRequest>(&[0xb2, 1, 0]).is_ok());
        let refusal = check_request_fields::<crate::v1::ChangesRequest>(&command).unwrap_err();
        assert_eq!(refusal.code(), rtdb_wire::status::Code::InvalidArgument);
        assert!(refusal.message().contains("rtdb.v1.tables.ChangesOpen"));
    }

    #[test]
    fn retired_placed_openings_refuse_before_prost_discards_them() {
        rejected::<data::CutCertificate>(17);
        rejected::<data::ReadPage>(12);
        rejected::<data::ReadPage>(13);
        for tag in [3, 4, 5] { rejected::<data::owner_frame::Sealed>(tag); }
        rejected::<data::Applied>(14);
        for tag in [12, 13] { rejected::<crate::peer::directory::v1::PoolWatchHead>(tag); }
        for tag in [14, 15] { rejected::<cell::HeadEvidence>(tag); }
        rejected::<cell::ForkBirthEvidence>(3);
        for tag in 7..=11 { rejected::<cell::RestoreDone>(tag); }
    }
}
