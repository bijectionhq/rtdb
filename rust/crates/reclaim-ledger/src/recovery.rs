//! Custody of sealed unit bytes in a cell's unversioned recovery history bucket.

use std::sync::Arc;

use bytes::Bytes;
use bijection_object_store::{Bucket, Condition, RegisterError, Versioning};
use rtdb_unit_contract::{ObjectKey, error::{Error, Result}};
use rtdb_unit_store::unit_store::RecoveryCopies;
use rtdb_value::error::Anomaly;
use tokio::sync::OnceCell;

use ship_step::{Retirement, RetirementReply, Stands};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ship_step;

// No history carrier has an empty encoding. A tombstone removes the bytes and permanently
// reserves the name, including against a ship that was in flight at the time of retirement.
const RETIRED: Bytes = Bytes::new();
const CAS_ATTEMPTS: usize = 16;

/// What `found` says of `copy`, or of no copy in particular.
fn stands<T>(found: Option<&(Bytes, T)>, copy: Option<&Bytes>) -> Stands {
    ship_step::stands(found.map(|(current, _)| (!ship_step::payload(current.len()), copy == Some(current))))
}

#[derive(Clone)]
pub struct RecoveryHistory {
    bucket: Arc<dyn Bucket>,
    unversioned: Arc<OnceCell<()>>,
}

impl RecoveryHistory {
    pub fn new(bucket: Arc<dyn Bucket>) -> Self {
        Self { bucket, unversioned: Arc::default() }
    }

    async fn require_unversioned(&self, key: &ObjectKey) -> Result<()> {
        self.unversioned.get_or_try_init(|| async {
            let posture = self.bucket.versioning().await.map_err(|error| register_error(key, error, false))?;
            if posture != Versioning::Unversioned {
                return Err(Error::probe_refused(self.bucket.name(), "Recovery history needs a never-versioned bucket"));
            }
            Ok(())
        }).await?;
        Ok(())
    }

    async fn already_shipped(&self, key: &ObjectKey, bytes: &Bytes, uncertain: bool) -> Result<bool> {
        let found = self.bucket.get(key.as_str()).await.map_err(|error| register_error(key, error, uncertain))?;
        ship_step::readback(stands(found.as_ref(), Some(bytes))).map_err(|failure| match failure {
            ship_step::ReadbackFailure::Erased => Error::ErasedUnderView,
            ship_step::ReadbackFailure::Conflict => Error::ConflictingObject(key.to_string()),
        })
    }

    async fn retire_once(&self, key: &ObjectKey, uncertain: bool) -> Result<RetirementReply> {
        let found = self.bucket.get(key.as_str()).await.map_err(|error| register_error(key, error, uncertain))?;
        let condition = match ship_step::retirement(found.map(|(current, tag)| (current.len(), tag))) {
            Retirement::Already => return Ok(RetirementReply::Retired),
            Retirement::Create => Condition::Absent,
            Retirement::Replace(tag) => Condition::Matches(tag),
        };
        let reply = self.bucket.put_if(key.as_str(), RETIRED, condition).await;
        Self::tombstone_reply(key, uncertain, reply)
    }

    fn tombstone_reply<T>(key: &ObjectKey, uncertain: bool, reply: std::result::Result<T, RegisterError>) -> Result<RetirementReply> {
        match reply {
            Ok(_) => Ok(RetirementReply::Retired),
            Err(RegisterError::Lost) => Ok(RetirementReply::Lost),
            Err(RegisterError::Ambiguous) => Ok(RetirementReply::Ambiguous),
            Err(error) => Err(register_error(key, error, uncertain)),
        }
    }
}

#[async_trait::async_trait]
impl RecoveryCopies for RecoveryHistory {
    /// Stable physical destination within the cell's provider namespace.
    fn bucket_name(&self) -> &str { self.bucket.name() }

    /// Ships already sealed history. A lost or ambiguous put counts only on exact readback.
    async fn ship(&self, key: &ObjectKey, sealed: Bytes) -> Result<()> {
        if !ship_step::payload(sealed.len()) {
            return Err(Error::Unsent("Recovery history cannot publish an empty object".into()));
        }
        self.require_unversioned(key).await?;
        match self.bucket.put_if(key.as_str(), sealed.clone(), Condition::Absent).await {
            Ok(_) => Ok(()),
            Err(error @ (RegisterError::Lost | RegisterError::Ambiguous)) => {
                let uncertain = error == RegisterError::Ambiguous;
                let exact = self.already_shipped(key, &sealed, uncertain).await?;
                ship_step::confirm_ship(exact, error).map_err(|why| register_error(key, why, false))
            }
            Err(error) => Err(register_error(key, error, false)),
        }
    }

    /// The shipped bytes of `key`, where a copy stands. A tombstone is refused, because its name takes no object again.
    async fn read(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
        self.require_unversioned(key).await?;
        let found = self.bucket.get(key.as_str()).await.map_err(|error| register_error(key, error, false))?;
        match stands(found.as_ref(), None) {
            Stands::Retired => Err(Error::ErasedUnderView),
            Stands::Nothing | Stands::Shipped | Stands::Other => Ok(found.map(|(current, _)| current)),
        }
    }

    /// Replaces the live object with a payload-free tombstone. An absent key is tombstoned too,
    /// so a delayed create can never resurrect a copy after the retirement returned.
    async fn retire(&self, key: &ObjectKey) -> Result<()> {
        self.require_unversioned(key).await?;
        let mut attempt = Some((CAS_ATTEMPTS, false));
        while let Some((left, uncertain)) = attempt {
            let reply = self.retire_once(key, uncertain).await?;
            attempt = ship_step::next_attempt(left, uncertain, reply)
                .map_err(|doubt| register_error(key, RegisterError::Busy, doubt))?;
        }
        Ok(())
    }
}

/// A later refusal still names its cause even when an earlier conditional put may have landed.
fn register_error(key: &ObjectKey, error: RegisterError, uncertain: bool) -> Error {
    let unknown = ship_step::prior_unknown(uncertain, matches!(&error, RegisterError::Ambiguous));
    let cause = register_cause(error).with_context("key", serde_json::Value::String(key.to_string()));
    Error::Anomaly(if unknown { cause.with_prior_use_unknown() } else { cause })
}

fn register_cause(error: RegisterError) -> Anomaly {
    match error {
        RegisterError::Denied { operation, object } => Anomaly::from_code(
            rtdb_unit_contract::error::PERMISSION_DENIED, format!("Storage denied {operation} of {object}"),
        )
            .with_context("operation", serde_json::Value::String(operation.to_string()))
            .with_context("object", serde_json::Value::String(object)),
        RegisterError::Failed(detail) => Anomaly::from_code(rtdb_log::errors::REFUSED_FAULT, detail),
        RegisterError::Unprovisioned { object } => Anomaly::from_code(
            rtdb_log::errors::REFUSED_FAULT, format!("Required recovery object {object} is absent"),
        ),
        reply @ (RegisterError::Lost | RegisterError::Busy | RegisterError::Ambiguous) => {
            write_cause(ship_step::write_refusal(reply == RegisterError::Busy, reply == RegisterError::Ambiguous))
        }
    }
}

fn write_cause(refusal: ship_step::WriteRefusal) -> Anomaly {
    use ship_step::WriteRefusal;
    match refusal {
        WriteRefusal::Conflict => Anomaly::from_code(rtdb_log::errors::REFUSED_CONFLICT, "The recovery object changed"),
        WriteRefusal::Busy => Anomaly::from_code(rtdb_log::errors::REFUSED_BUSY, "The recovery store is busy"),
        WriteRefusal::Unknown => Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, "The recovery write did not settle"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bijection_object_store::ObjectOperation;

    #[test]
    fn exhaustion_keeps_uncertainty_even_after_a_lost_comparison() {
        assert_eq!(ship_step::next_attempt(2, false, RetirementReply::Ambiguous), Ok(Some((1, true))));
        assert_eq!(ship_step::next_attempt(1, true, RetirementReply::Lost), Err(true));
        assert_eq!(ship_step::next_attempt(1, false, RetirementReply::Lost), Err(false));
        assert_eq!(ship_step::next_attempt(1, true, RetirementReply::Retired), Ok(None));
    }

    #[test]
    fn readback_preserves_the_refusal_and_any_earlier_write_doubt() {
        let key = ObjectKey::new("history/object").unwrap();
        let denied = RegisterError::Denied { operation: ObjectOperation::Get, object: key.to_string() };
        for uncertain in [false, true] {
            let error = register_error(&key, denied.clone(), uncertain);
            assert_eq!(error.is_unknown_write(), uncertain);
            let cause = Anomaly::from(error);
            assert_eq!(cause.code, rtdb_unit_contract::error::PERMISSION_DENIED);
            assert_eq!(cause.context.get("object").and_then(serde_json::Value::as_str), Some(key.as_str()));
        }
        assert!(!register_error(&key, RegisterError::Busy, false).is_unknown_write());
        assert!(register_error(&key, RegisterError::Ambiguous, false).is_unknown_write());
    }
}
