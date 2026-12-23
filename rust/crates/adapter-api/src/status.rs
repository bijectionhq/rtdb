//! Status details shared by the adapter codec and request admission.

mod anomaly;

pub use anomaly::{absent_reason, anomaly_refusal, busy_refusal, reason_for_anomaly};

use prost::Message;
use rtdb_value::error::{Anomaly, Kind};
use tonic::{Code, Status};

use crate::data::v1::{Refusal, RefusalEffect, refusal::{self, Reason}};
use crate::evidence::retired_wire;

pub fn invalid_request_status(message: impl Into<String>) -> Status {
    let refusal = Refusal::new(Reason::InvalidRequest(Default::default()), RefusalEffect::NotApplied);
    Status::with_details(Code::InvalidArgument, message, refusal.encode_to_vec().into())
}

/// Refuses a capability chain of more than `limit` bytes, before anything reads it. The bytes are those of the header.
pub fn chain_too_long_status(limit: usize) -> Status {
    let refusal = Refusal::new(Reason::LimitExceeded(refusal::LimitExceeded {
        kind: refusal::LimitKind::CapabilityChainBytes.into(), limit: Some(limit as u64), feed_item: None,
    }), RefusalEffect::NotApplied);
    Status::with_details(Code::InvalidArgument, format!("The capability chain is too long: its header has more than {limit} bytes"),
        refusal.encode_to_vec().into())
}

/// Decodes and admits a status's refusal details before exposing them to a client.
pub fn decode_refusal(status: &Status) -> Result<Option<Refusal>, Status> {
    if status.details().is_empty() {
        return Ok(None);
    }
    let refusal = retired_wire::decode_refusal(status.details())?;
    refusal.admitted_edep().map_err(edep_refusal)?;
    Ok((refusal.reason.is_some() && refusal.effect() != refusal::Effect::Unspecified).then_some(refusal))
}

pub(crate) fn edep_refusal(error: Anomaly) -> Status {
    let reason = match &error.kind {
        Kind::Unsupported(_) => Reason::Unsupported(refusal::Unsupported { feature: error.code.name.to_owned() }),
        _ => Reason::InvalidRequest(Default::default()),
    };
    let status = rtdb_wire::grpc::anomaly(error);
    let refusal = Refusal::new(reason, RefusalEffect::MayHaveApplied);
    Status::with_details_and_metadata(
        status.code(), status.message(), refusal.encode_to_vec().into(), status.metadata().clone(),
    )
}
