//! Physical writes belonging to a reserved fork staging attempt, and the staging custody that
//! admits them (pass L's `ForkStaging` handle).

pub mod staging;

use serde::{Deserialize, Serialize};

use rtdb_blob::{ForkUploadId, ForkUploadToken, error::Result, key::ObjectKey};

/// Only an attached upload may send payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkUploadFence {
    Unarmed,
    /// Cleanup owns the native allocation, but no payload request is authorized.
    Allocated(ForkUploadToken),
    Attached(ForkUploadToken),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkUpload {
    pub id: ForkUploadId,
    pub key: ObjectKey,
    pub length: u64,
    pub digest: [u8; 32],
    pub fence: ForkUploadFence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadOutcome {
    /// The allocation never acquired payload authority. No object observation is implied.
    Allocation(rtdb_blob::ForkCancellation),
    Transfer(logkeeper_law::CancelSettlement),
}

/// A provider verdict belongs to one exact slot, including its payload authority.
/// Only a scoped provider operation can issue this receipt.
pub struct UploadReceipt {
    upload: ForkUpload,
    outcome: UploadOutcome,
}

impl UploadReceipt {
    pub fn into_outcome(self, expected: &ForkUpload) -> Option<UploadOutcome> {
        (&self.upload == expected).then_some(self.outcome)
    }
}

impl ForkUpload {
    pub async fn settle(&self, units: &rtdb_blob::UnitSpace) -> Result<UploadReceipt> {
        let outcome = match &self.fence {
            ForkUploadFence::Unarmed => return Err(rtdb_blob::error::Error::Closed("missing fork allocation".into())),
            ForkUploadFence::Allocated(token) =>
                UploadOutcome::Allocation(units.cancel_fork(&self.key, self.id, token).await?),
            ForkUploadFence::Attached(token) => UploadOutcome::Transfer(
                units.settle_attached(&self.key, self.id, token, self.digest, self.length).await?,
            ),
        };
        Ok(UploadReceipt { upload: self.clone(), outcome })
    }
}

/// The store that fences and settles the uploads of a closed fork-staging attempt, so drain can trust what each left.
#[async_trait::async_trait]
pub trait ForkUploadSettler: Send + Sync {
    async fn settle_fork_upload(&self, upload: &ForkUpload) -> Result<UploadReceipt>;
}

