//! Passive access to a cell's unversioned recovery history bucket.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_proto::{Bucket, Condition, RegisterError, Versioning};
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use rtdb_value::error::Anomaly;
use tokio::sync::OnceCell;

use ship_step::{Retirement, Stands};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
mod segments;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ship_step;
pub use segments::SegmentShipper;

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

    /// Stable physical destination within the cell's provider namespace.
    pub fn bucket_name(&self) -> &str { self.bucket.name() }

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

    /// Ships already sealed history. A lost or ambiguous put counts only on exact readback.
    pub async fn ship(&self, key: &ObjectKey, sealed: Bytes) -> Result<()> {
        if !ship_step::payload(sealed.len()) {
            return Err(Error::Unsent("Recovery history cannot publish an empty object".into()));
        }
        self.require_unversioned(key).await?;
        match self.bucket.put_if(key.as_str(), sealed.clone(), Condition::Absent).await {
            Ok(_) => Ok(()),
            Err(error @ (RegisterError::Lost | RegisterError::Ambiguous)) => {
                let uncertain = error == RegisterError::Ambiguous;
                if self.already_shipped(key, &sealed, uncertain).await? {
                    Ok(())
                } else {
                    Err(register_error(key, error, false))
                }
            }
            Err(error) => Err(register_error(key, error, false)),
        }
    }

    async fn already_shipped(&self, key: &ObjectKey, bytes: &Bytes, uncertain: bool) -> Result<bool> {
        let found = self.bucket.get(key.as_str()).await.map_err(|error| register_error(key, error, uncertain))?;
        match stands(found.as_ref(), Some(bytes)) {
            Stands::Nothing => Ok(false),
            Stands::Shipped => Ok(true),
            Stands::Retired => Err(Error::ErasedUnderView),
            Stands::Other => Err(Error::ConflictingObject(key.to_string())),
        }
    }

    /// The shipped bytes of `key`, where a copy stands. A tombstone is refused, because its name takes no object again.
    pub async fn read(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
        self.require_unversioned(key).await?;
        let found = self.bucket.get(key.as_str()).await.map_err(|error| register_error(key, error, false))?;
        match stands(found.as_ref(), None) {
            Stands::Retired => Err(Error::ErasedUnderView),
            Stands::Nothing | Stands::Shipped | Stands::Other => Ok(found.map(|(current, _)| current)),
        }
    }

    /// Replaces the live object with a payload-free tombstone. An absent key is tombstoned too,
    /// so a delayed create can never resurrect a copy after the retirement returned.
    pub async fn retire(&self, key: &ObjectKey) -> Result<()> {
        self.require_unversioned(key).await?;
        let mut uncertain = false;
        for _ in 0..CAS_ATTEMPTS {
            let found = self.bucket.get(key.as_str()).await.map_err(|error| register_error(key, error, uncertain))?;
            let condition = match ship_step::retirement(found.map(|(current, tag)| (current.len(), tag))) {
                Retirement::Already => return Ok(()),
                Retirement::Create => Condition::Absent,
                Retirement::Replace(tag) => Condition::Matches(tag),
            };
            match self.bucket.put_if(key.as_str(), RETIRED, condition).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(RegisterError::Ambiguous) => uncertain = true,
                Err(error) => return Err(register_error(key, error, uncertain)),
            }
        }
        Err(register_error(key, RegisterError::Busy, uncertain))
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
        RegisterError::Denied { operation, object } => crate::storage_denied(operation, object),
        RegisterError::Refused { code, detail } => crate::refusal::judge_anomaly(&code, detail),
        RegisterError::Failed(detail) => Anomaly::from_code(crate::errors::REFUSED_FAULT, detail),
        RegisterError::Unprovisioned { object } => Anomaly::from_code(
            crate::errors::REFUSED_FAULT, format!("Required recovery object {object} is absent"),
        ),
        RegisterError::Lost => Anomaly::from_code(crate::errors::REFUSED_CONFLICT, "The recovery object changed"),
        RegisterError::Busy => Anomaly::from_code(crate::errors::REFUSED_BUSY, "The recovery store is busy"),
        RegisterError::Ambiguous => Anomaly::from_code(crate::errors::LOG_UNKNOWN, "The recovery write did not settle"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::ObjectOperation;

    #[test]
    fn readback_preserves_the_refusal_and_any_earlier_write_doubt() {
        let key = ObjectKey::new("history/object").unwrap();
        let denied = RegisterError::Denied { operation: ObjectOperation::Get, object: key.to_string() };
        for uncertain in [false, true] {
            let error = register_error(&key, denied.clone(), uncertain);
            assert_eq!(error.is_unknown_write(), uncertain);
            let cause = Anomaly::from(error);
            assert_eq!(cause.code, rtdb_blob::error::PERMISSION_DENIED);
            assert_eq!(crate::register_denial(&cause, ObjectOperation::Put), Some(denied.clone()));
            let refused = RegisterError::Refused { code: crate::errors::HISTORY_LOST.name.to_owned(), detail: "gone".into() };
            let error = register_error(&key, refused, uncertain);
            assert_eq!(error.is_unknown_write(), uncertain);
            assert_eq!(Anomaly::from(error).code, crate::errors::HISTORY_LOST);
        }
        assert!(!register_error(&key, RegisterError::Busy, false).is_unknown_write());
        assert!(register_error(&key, RegisterError::Ambiguous, false).is_unknown_write());
    }
}
