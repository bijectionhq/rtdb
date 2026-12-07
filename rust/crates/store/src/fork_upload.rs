//! Physical writes belonging to a reserved fork staging attempt, and the staging custody that
//! admits them (pass L's `ForkStaging` handle).

pub mod staging;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_blob::{error::{Error, Result}, key::ObjectKey};

/// The authority the provider must revoke before an absent object can settle.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadFence {
    Multipart(String),
    Local,
    AzureStaging(Uuid),
    AzureAttaching(Uuid),
    GcsResumable(String),
    GcsAttaching(String),
}

impl std::fmt::Debug for UploadFence {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(match self {
            Self::Multipart(_) => "Multipart",
            Self::Local => "Local",
            Self::AzureStaging(_) => "AzureStaging",
            Self::AzureAttaching(_) => "AzureAttaching",
            Self::GcsResumable(_) => "GcsResumable",
            Self::GcsAttaching(_) => "GcsAttaching",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkUpload {
    pub id: Uuid,
    #[serde(with = "object_key")]
    pub key: ObjectKey,
    pub length: u64,
    pub digest: [u8; 32],
    pub fence: UploadFence,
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

impl ForkUpload {
    pub(crate) fn invalid_provider(&self) -> Error {
        Error::Closed(format!("The store cannot fence fork staging at {}", self.key))
    }

}
