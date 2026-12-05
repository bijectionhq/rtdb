//! Physical writes belonging to a reserved fork staging attempt.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{error::{Error, Result}, key::ObjectKey};

/// The authority the provider must revoke before an absent object can settle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UploadFence {
    Multipart(String),
    Local,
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
    use crate::key::ObjectKey;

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

    pub fn multipart(&self) -> Result<&str> {
        match &self.fence {
            UploadFence::Multipart(upload) => Ok(upload),
            UploadFence::Local => Err(self.invalid_provider()),
        }
    }
}
