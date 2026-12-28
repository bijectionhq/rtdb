//! The founder operations of Control's operator service. A raise receipt belongs
//! to the authenticated operator principal and the original retry key.

use std::num::NonZeroU64;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

use rtdb_wire::status::Status;
use uuid::Uuid;

use crate::{operator::v1::StaleWorkBound, status::invalid_request_status};

#[derive(Clone, Copy)]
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

impl FounderRequest {
    fn founder(&self) -> Uuid {
        match *self {
            Self::ReadStaleWorkBound { founder } | Self::RaiseStaleWorkBound { founder, .. } => founder,
        }
    }

    pub fn validate(&self) -> Result<(), Status> {
        let raise_key = match self {
            Self::ReadStaleWorkBound { .. } => None,
            Self::RaiseStaleWorkBound { retry_key, .. } => Some(step::valid_key(retry_key)),
        };
        match step::order_fault(!self.founder().is_nil(), raise_key) {
            Some(step::OrderFault::MissingFounder) => Err(invalid_request_status("Missing founder identity")),
            Some(step::OrderFault::InvalidKey) => Err(invalid_request_status("Invalid founder retry key")),
            None => Ok(()),
        }
    }

    pub fn decode(&self, reply: StaleWorkBound) -> Result<FounderBound, Status> {
        let malformed = || Status::data_loss("Malformed founder bound");
        let founder = Uuid::from_slice(&reply.founder).map_err(|_| malformed())?;
        let revision = NonZeroU64::new(reply.revision).ok_or_else(malformed)?;
        let bound_micros = reply.bound_micros.map(|bound| NonZeroU64::new(bound).ok_or_else(malformed)).transpose()?;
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
        assert!(FounderRequest::ReadStaleWorkBound { founder: Uuid::nil() }.validate().is_err());
        assert!(FounderRequest::ReadStaleWorkBound { founder }.validate().is_ok());
        let order = |retry_key| FounderRequest::RaiseStaleWorkBound {
            founder, expected_revision: NonZeroU64::MAX, bound_micros: NonZeroU64::MIN, retry_key,
        };
        let mut key = [0; 32];
        key[7] = 1;
        assert!(order(key).validate().is_err());
        key[31] = 1;
        assert!(order(key).validate().is_ok());
        key[0] = 128;
        assert!(order(key).validate().is_err());
        key[0] = 127;
        let reply = |revision, bound| StaleWorkBound {
            founder: founder.as_bytes().to_vec(), revision, bound_micros: Some(bound),
        };
        assert!(order(key).decode(reply(u64::MAX, 1)).is_ok());
        assert!(order(key).decode(reply(1, 1)).is_err());
        assert!(order(key).decode(reply(u64::MAX, 2)).is_err());
    }
}
