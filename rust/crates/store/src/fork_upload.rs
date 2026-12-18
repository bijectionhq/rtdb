//! Physical writes belonging to a reserved fork staging attempt, and the staging custody that
//! admits them (pass L's `ForkStaging` handle).

pub mod staging;

use serde::{Deserialize, Serialize};

use rtdb_blob::{ForkUploadId, ForkUploadToken, error::Result, key::ObjectKey};

/// Only an attached upload may send payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkUploadFence {
    Unarmed,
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
    /// THIS exact single-use fork upload operation committed the expected immutable object
    /// (`CancelSettlement::Committed`), even if provider cancellation was unconfirmed.
    Committed,
    /// Provider cancellation was fenced and another operation already placed identical
    /// immutable bytes at the key (`CancelSettlement::ConvergedOther`).
    ConvergedOther,
    /// Provider cancellation was fenced and the key is absent (`CancelSettlement::Abandoned`).
    Abandoned,
    /// Provider cancellation was unconfirmed and this exact upload is not observed committed
    /// (`CancelSettlement::Pending`): a delayed physical write cannot be ruled out.
    Pending,
}

impl UploadOutcome {
    /// Maps this provider fork settlement outcome into Logkeeper's pure [`logkeeper_law::CancelSettlement`].
    pub const fn cancel_settlement(self) -> logkeeper_law::CancelSettlement {
        match self {
            Self::Committed => logkeeper_law::CancelSettlement::Committed,
            Self::ConvergedOther => logkeeper_law::CancelSettlement::ConvergedOther,
            Self::Abandoned => logkeeper_law::CancelSettlement::Abandoned,
            Self::Pending => logkeeper_law::CancelSettlement::Pending,
        }
    }
}

/// The store that fences and settles the uploads of a closed fork-staging attempt, so drain can trust what each left.
#[async_trait::async_trait]
pub trait ForkUploadSettler: Send + Sync {
    async fn settle_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome>;
}

