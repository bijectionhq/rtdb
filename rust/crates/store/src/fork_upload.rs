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
    #[serde(with = "object_key")]
    pub key: ObjectKey,
    pub length: u64,
    pub digest: [u8; 32],
    pub fence: ForkUploadFence,
}

mod object_key {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};
    use rtdb_blob::key::ObjectKey;

    pub fn serialize<S: Serializer>(key: &ObjectKey, output: S) -> Result<S::Ok, S::Error> {
        output.serialize_str(key.as_str())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<ObjectKey, D::Error> {
        ObjectKey::new(String::deserialize(input)?).map_err(D::Error::custom)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UploadOutcome {
    Written,
    Abandoned,
    Pending,
}

/// The store that fences and settles the uploads of a closed fork-staging attempt, so drain can trust what each left.
#[async_trait::async_trait]
pub trait ForkUploadSettler: Send + Sync {
    async fn settle_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome>;
}

