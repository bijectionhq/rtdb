//! Status details shared by the adapter codec and request admission.
//!
//! Every refusal carries the same caller class as the gRPC error header.
//! A recorded rejection also binds the writer's cut and decision evidence.
//! The effect covers all attempts under the original key, while appended_nothing covers this call alone.

mod anomaly;
mod received;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod retired_wire;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retired_wire_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;

pub use anomaly::{absent_reason, anomaly_refusal, busy_refusal, reason_for_anomaly};
pub use received::{anomaly_of_reason, refused};

#[cfg(feature = "grpc")]
pub mod admission;
pub mod storage;
pub mod verdict;

use prost::Message;
use rtdb_value::error::Anomaly;
use rtdb_wire::status::{Code, Status};

use crate::v1::tables::{Refusal, RefusalEffect, Reason, refusal::{self}};

pub fn invalid_request_status(message: impl Into<String>) -> Status {
    let refusal = Refusal::new(Reason::InvalidRequest(Default::default()), RefusalEffect::NotApplied);
    rtdb_wire::status::anomaly_with_details(Anomaly::from_code(rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(), message.into()), refusal.encode_to_vec().into())
}

/// Refuses a request for a field that it leaves out or that cannot be read, and names the field.
pub fn field_refused(refused: rtdb_wire::told::field::Refused) -> Status { invalid_request_status(refused.to_string()) }

/// Refuses a request that carries a field which this build does not read, and names the field. `message` is the full name of
/// the message that carries it.
///
/// The effect is that of a request that nobody has read. A write under a retry key says beside it that its key stays unsettled.
pub fn unread_field_status(message: &str, number: u32) -> Status {
    let refusal = Refusal::new(Reason::InvalidRequest(refusal::InvalidRequest {
        unread: Some(refusal::UnreadField { message: message.to_owned(), number }), ..Default::default()
    }), RefusalEffect::NotApplied);
    rtdb_wire::status::anomaly_with_details(Anomaly::from_code(rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
        format!("Field {number} of {message} is not one that this build reads")),
        refusal.encode_to_vec().into())
}

/// Decodes and admits a status's refusal details before exposing them to a client.
pub fn decode_refusal(status: &Status) -> Result<Option<Refusal>, Status> {
    if status.details().is_empty() {
        return Ok(None);
    }
    let refusal = retired_wire::decode_refusal(status.details())?;
    let effect = crate::message_step::status_effect(refusal.reason().is_some(), refusal.effect);
    Ok(effect.map(|_| refusal))
}

pub(crate) fn extension_refusal(error: Anomaly) -> Status {
    let reason = match refusal_step::evidence_feature(&error.kind, error.code.name) {
        Some(feature) => Reason::Unsupported(crate::v1::tables::Unsupported { feature: feature.to_owned() }),
        None => Reason::InvalidRequest(Default::default()),
    };
    let refusal = Refusal::new(reason, RefusalEffect::MayHaveApplied);
    rtdb_wire::status::anomaly_with_details(error, refusal.encode_to_vec().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evidence_errors_preserve_the_feature_and_leave_the_effect_open() {
        use rtdb_value::error::{Kind, IncorrectKind, UnsupportedKind};
        for kind in [Kind::Unsupported(UnsupportedKind::BehindSchema), Kind::Incorrect(IncorrectKind::Invalid)] {
            let code = kind.code();
            let name = code.name;
            let status = extension_refusal(Anomaly::from_code(code, "evidence"));
            let refusal = Refusal::decode(status.details()).unwrap();
            assert_eq!(refusal.effect(), refusal::Effect::MayHaveApplied);
            match kind {
                Kind::Unsupported(_) => assert!(matches!(refusal.reason(), Some(Reason::Unsupported(feature)) if feature.feature == name)),
                _ => assert!(matches!(refusal.reason(), Some(Reason::InvalidRequest(_)))),
            }
        }
    }

    #[test]
    fn status_details_preserve_both_effects_and_require_a_known_tag_and_reason() {
        let decode = |refusal: &Refusal| {
            decode_refusal(&Status::with_details(Code::InvalidArgument, "refused", refusal.encode_to_vec().into())).unwrap()
        };
        for effect in [RefusalEffect::NotApplied, RefusalEffect::MayHaveApplied] {
            let mut value = Refusal::new(Reason::InvalidRequest(Default::default()), effect);
            assert_eq!(value.effect(), refusal::Effect::from(effect));
            assert_eq!(decode(&value).as_ref(), Some(&value));
            value.error = None;
            assert!(decode(&value).is_none());
        }
        for effect in [i32::MIN, 0, 3, i32::MAX] {
            let value = Refusal::from_reason(Reason::InvalidRequest(Default::default()), effect);
            assert!(decode(&value).is_none());
        }
    }
}
