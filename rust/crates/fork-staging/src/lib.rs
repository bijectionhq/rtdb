//! The physical writes of a reserved fork staging attempt, and the durable custody that admits and settles them.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cancellation;
pub mod errors;
pub mod staging;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staging_step;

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
    Transfer(rtdb_blob::CancelSettlement),
}

/// The staging register key carries the domain, child and attempt.
/// Its revision may change while this particular obligation remains identical.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkObligation {
    attempt: rtdb_register_schema::register::RegisterKey,
    upload: ForkUpload,
}

/// A provider verdict belongs to one exact slot, including its payload authority.
/// Only a scoped provider operation can issue this receipt.
pub struct UploadReceipt {
    obligation: ForkObligation,
    outcome: UploadOutcome,
}

impl UploadReceipt {
    pub fn into_outcome(self, expected: &ForkObligation) -> Option<UploadOutcome> {
        (&self.obligation == expected).then_some(self.outcome)
    }
}

impl ForkObligation {
    pub fn attempt(&self) -> &rtdb_register_schema::register::RegisterKey { &self.attempt }

    pub fn upload(&self) -> &ForkUpload { &self.upload }

    pub async fn settle(&self, units: &rtdb_blob::spaces::ForkSpace<'_>) -> Result<UploadReceipt> {
        let upload = &self.upload;
        let outcome = match &upload.fence {
            ForkUploadFence::Unarmed => return Err(rtdb_blob::error::Error::Closed("missing fork allocation".into())),
            ForkUploadFence::Allocated(token) =>
                UploadOutcome::Allocation(units.cancel_fork(&upload.key, upload.id, token).await?),
            ForkUploadFence::Attached(token) => UploadOutcome::Transfer(
                units.settle_attached(&upload.key, upload.id, token, upload.digest, upload.length).await?,
            ),
        };
        Ok(UploadReceipt { obligation: self.clone(), outcome })
    }
}

/// The store that fences and settles the uploads of a closed fork-staging attempt, so drain can trust what each left.
#[async_trait::async_trait]
pub trait ForkUploadSettler: Send + Sync {
    async fn settle_fork_upload(&self, obligation: &ForkObligation) -> Result<UploadReceipt>;
}

