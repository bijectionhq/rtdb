//! Physical writes belonging to a reserved fork staging attempt, and the staging custody that
//! admits them (pass L's `ForkStaging` handle).

pub mod staging;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_blob::{error::Result, key::ObjectKey};

/// How a store fences an in-flight fork-staging upload before drain can trust absence (Pass L §3.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkUploadFence {
    /// Local filesystem store: kernel lock keyed by `ForkUpload::id`.
    LocalLock,
    /// Cloud provider leaf: create-only `UploadIntent` object key in `ImmutableSpace`.
    Intent(#[serde(with = "object_key")] ObjectKey),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkUpload {
    pub id: Uuid,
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
}

/// The store that fences and settles the uploads of a closed fork-staging attempt, so drain can trust what each left.
#[async_trait::async_trait]
pub trait ForkUploadSettler: Send + Sync {
    async fn settle_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome>;
}

