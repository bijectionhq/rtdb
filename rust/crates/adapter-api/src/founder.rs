//! The founder operations of Control's Operator.Admin service. A raise receipt belongs
//! to the authenticated operator principal and the original retry key.

use std::num::NonZeroU64;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

use serde::{Deserialize, Serialize};
use rtdb_wire::status::Status;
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
            if !step::valid_key(retry_key) {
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
            if !step::answers_raise(expected_revision.get(), requested.get(), revision.get(), bound_micros.map(NonZeroU64::get)) {
                return Err(Status::data_loss("Control answered a different founder raise"));
            }
        }
        Ok(FounderBound { founder, revision, bound_micros })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_nonce_after_the_stamp_counts_and_the_revision_cannot_wrap() {
        let founder = Uuid::from_u128(42);
        let order = |retry_key| FounderRequest::RaiseStaleWorkBound {
            founder, expected_revision: NonZeroU64::MAX, bound_micros: NonZeroU64::MIN, retry_key,
        };
        let mut key = [0; 32];
        key[7] = 1;
        assert!(order(key).encode().is_err());
        key[31] = 1;
        assert!(order(key).encode().is_ok());
        key[0] = 128;
        assert!(order(key).encode().is_err());
        key[0] = 127;
        let reply = |revision, bound| AdminReply {
            json: serde_json::to_vec(&serde_json::json!({
                "outcome": "stale_work_bound", "founder": founder, "revision": revision, "bound_micros": bound
            })).unwrap(),
        };
        assert!(order(key).decode(reply(u64::MAX, 1)).is_ok());
        assert!(order(key).decode(reply(1, 1)).is_err());
        assert!(order(key).decode(reply(u64::MAX, 2)).is_err());
    }
}
