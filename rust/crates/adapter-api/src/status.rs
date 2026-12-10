//! Status details shared by the adapter codec and request admission.

use prost::Message;
use tonic::{Code, Status};

use crate::data::v1::{Empty, Refusal, RefusalEffect, refusal::Reason};

pub fn invalid_request_status(message: impl Into<String>) -> Status {
    let refusal = Refusal::new(Reason::InvalidRequest(Empty {}), RefusalEffect::NotApplied);
    Status::with_details(Code::InvalidArgument, message, refusal.encode_to_vec().into())
}
