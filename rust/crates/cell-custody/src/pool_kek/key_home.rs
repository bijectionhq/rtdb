//! The adapter from Control's pool KEK requests to the key home that this node seals its segments with.

#[path = "key_home_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_step;

use std::sync::Arc;

use async_trait::async_trait;
use keyhome::Rotation;
use logkeeper_segment_keys::SegmentKeys;
use key_home_step::{Refusal, refusal};
use rtdb_cell_registers::pool_kek::{PoolKekAnswer, PoolKekRequest, PoolKeks};
use rtdb_store::register::Pool;
use rtdb_value::error::{Anomaly, Result};

/// The KEK generations of the pools of one key home.
///
/// It shares the segment keys of the log client, so this node seals under a new generation at once. Every other node of
/// the pool finds it within `logkeeper_primitives::L_KEY`.
pub struct KeyHomePoolKeks(Arc<SegmentKeys>);

impl KeyHomePoolKeks {
    pub fn new(keys: Arc<SegmentKeys>) -> Self { Self(keys) }
}

#[async_trait]
impl PoolKeks for KeyHomePoolKeks {
    async fn answer(&self, pool: &Pool, request: PoolKekRequest) -> Result<PoolKekAnswer> {
        match request {
            PoolKekRequest::Newest => {
                let generation = self.0.group_kek_generation(pool.as_str()).await.map_err(refused)?;
                Ok(PoolKekAnswer::Newest { generation })
            }
            PoolKekRequest::Replace { from } => match self.0.rotate_group_kek(pool.as_str(), from).await.map_err(refused)? {
                Rotation::Replaced { by } => Ok(PoolKekAnswer::Replaced { by }),
                Rotation::Refused { newest } => Ok(PoolKekAnswer::Other { newest }),
            },
        }
    }
}

/// A key home that gave no answer can be asked again, also through another node. Every other error is definite.
fn refused(error: keyhome::Error) -> Anomaly {
    match error {
        keyhome::Error::Denied { operation, object } => rtdb_log::storage_denied(operation, object),
        error => match refusal(is_unanswered(&error)) {
            Refusal::AskAgain =>
                Anomaly::from_code(rtdb_cell_registers::errors::KEY_HOME, format!("The key home did not settle the pool's KEK: {error}")),
            Refusal::Definite =>
                Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, format!("The key home refused the pool's KEK: {error}")),
        },
    }
}

/// Whether the key home left the outcome of the request open.
fn is_unanswered(error: &keyhome::Error) -> bool {
    matches!(error, keyhome::Error::Busy(_) | keyhome::Error::Unavailable(_) | keyhome::Error::Unsettled(_) | keyhome::Error::Conflict)
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::Retry;

    use super::*;

    #[test]
    fn only_an_unanswered_key_home_is_asked_again() {
        let denied = refused(keyhome::Error::Denied { operation: bijection_object_store::ObjectOperation::Put, object: "kek/p".into() });
        assert_eq!(denied.retry(), Retry::Never);
        assert_eq!(refused(keyhome::Error::Invalid("exhausted".into())).retry(), Retry::Never);
        for error in [keyhome::Error::Busy("slow".into()), keyhome::Error::Unavailable("down".into()), keyhome::Error::Unsettled("lost".into())] {
            assert_ne!(refused(error).retry(), Retry::Never);
        }
    }
}
