//! The founder operations of Control's Operator.Admin service. A raise receipt belongs
//! to the authenticated operator principal and the original retry key.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use tonic::Status;
use uuid::Uuid;

use crate::{operator::v1::{AdminReply, AdminRequest}, status::invalid_request_status};

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum FounderRequest {
    ReadStaleWorkBound { founder: Uuid },
    RaiseStaleWorkBound {
        founder: Uuid,
        expected_revision: NonZeroU64,
        bound_micros: NonZeroU64,
        /// Nonnegative big-endian Unix milliseconds followed by a nonzero 24-byte nonce.
        retry_key: [u8; 32],
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FounderBound {
    pub founder: Uuid,
    pub revision: NonZeroU64,
    pub bound_micros: Option<NonZeroU64>,
}

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    StaleWorkBound { founder: Uuid, revision: NonZeroU64, bound_micros: Option<NonZeroU64> },
}

impl FounderRequest {
    fn founder(&self) -> Uuid {
        match *self {
            Self::ReadStaleWorkBound { founder } | Self::RaiseStaleWorkBound { founder, .. } => founder,
        }
    }

    pub fn encode(&self) -> Result<AdminRequest, Status> {
        if self.founder().is_nil() {
            return Err(invalid_request_status("Missing founder identity"));
        }
        if let Self::RaiseStaleWorkBound { retry_key, .. } = self {
            let (stamp, nonce) = retry_key.split_at(8);
            if stamp.first().is_none_or(|first| first & 0x80 != 0) || nonce.iter().all(|byte| *byte == 0) {
                return Err(invalid_request_status("Invalid founder retry key"));
            }
        }
        let json = serde_json::to_vec(self).map_err(|_| invalid_request_status("Invalid founder order"))?;
        Ok(AdminRequest { json })
    }

    pub fn decode(&self, reply: AdminReply) -> Result<FounderBound, Status> {
        let Reply::StaleWorkBound { founder, revision, bound_micros } = serde_json::from_slice(&reply.json)
            .map_err(|_| Status::data_loss("Malformed founder bound"))?;
        if founder != self.founder() {
            return Err(Status::data_loss("Control answered for a different founder"));
        }
        if let Self::RaiseStaleWorkBound { expected_revision, bound_micros: requested, .. } = *self {
            // An unchanged bound keeps its revision. An increase advances exactly once.
            if bound_micros != Some(requested) || (revision != expected_revision
                && expected_revision.get().checked_add(1) != Some(revision.get())) {
                return Err(Status::data_loss("Control answered a different founder raise"));
            }
        }
        Ok(FounderBound { founder, revision, bound_micros })
    }
}
