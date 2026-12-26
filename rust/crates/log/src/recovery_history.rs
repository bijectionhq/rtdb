//! Passive access to a cell's unversioned recovery history bucket.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_proto::{Bucket, Condition, RegisterError, Versioning};
use rtdb_blob::{ObjectKey, error::{Error, Result}};
use tokio::sync::OnceCell;

use ship_step::{Retirement, Stands};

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
            let posture = self.bucket.versioning().await.map_err(|error| unavailable(key, &error))?;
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
            Err(RegisterError::Lost | RegisterError::Ambiguous) => {
                if self.already_shipped(key, &sealed).await? {
                    Ok(())
                } else {
                    Err(unavailable(key, &RegisterError::Ambiguous))
                }
            }
            Err(error) => Err(unavailable(key, &error)),
        }
    }

    async fn already_shipped(&self, key: &ObjectKey, bytes: &Bytes) -> Result<bool> {
        self.require_unversioned(key).await?;
        let found = self.bucket.get(key.as_str()).await.map_err(|error| unavailable(key, &error))?;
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
        let found = self.bucket.get(key.as_str()).await.map_err(|error| unavailable(key, &error))?;
        match stands(found.as_ref(), None) {
            Stands::Retired => Err(Error::ErasedUnderView),
            Stands::Nothing | Stands::Shipped | Stands::Other => Ok(found.map(|(current, _)| current)),
        }
    }

    /// Replaces the live object with a payload-free tombstone. An absent key is tombstoned too,
    /// so a delayed create can never resurrect a copy after the retirement returned.
    pub async fn retire(&self, key: &ObjectKey) -> Result<()> {
        self.require_unversioned(key).await?;
        for _ in 0..CAS_ATTEMPTS {
            let found = self.bucket.get(key.as_str()).await.map_err(|error| unavailable(key, &error))?;
            let condition = match ship_step::retirement(found.map(|(current, tag)| (current.len(), tag))) {
                Retirement::Already => return Ok(()),
                Retirement::Create => Condition::Absent,
                Retirement::Replace(tag) => Condition::Matches(tag),
            };
            match self.bucket.put_if(key.as_str(), RETIRED, condition).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost | RegisterError::Ambiguous) => continue,
                Err(error) => return Err(unavailable(key, &error)),
            }
        }
        Err(unavailable(key, &RegisterError::Busy))
    }
}

fn unavailable(key: &ObjectKey, error: &RegisterError) -> Error {
    Error::Remote { key: key.to_string(), message: format!("Recovery history did not settle: {error:?}") }
}
