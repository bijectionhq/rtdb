//! Typed submissions, guards, mutations, recorded decisions and columnar submit batches.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]
#![forbid(unsafe_code)]

pub mod submit;

/// Records with optional fields that require a self-describing checkpoint representation.
pub mod checkpoint {
    use rtdb_schema::model::Defined;
    use crate::submit::Recorded;

    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct Catalog {
        pub definitions: Vec<Defined>,
    }

    /// Writes a value of a type with optional fields as its self-describing bytes, inside a form that is not.
    pub(crate) mod self_describing {
        use serde::{Deserialize, Deserializer, Serialize, Serializer, de::{DeserializeOwned, Error as _}, ser::Error as _};

        pub(crate) fn serialize<T: Serialize, S: Serializer>(value: &T, into: S) -> Result<S::Ok, S::Error> {
            serde_json::to_vec(value).map_err(S::Error::custom)?.serialize(into)
        }

        pub(crate) fn deserialize<'de, T: DeserializeOwned, D: Deserializer<'de>>(from: D) -> Result<T, D::Error> {
            serde_json::from_slice(&Vec::<u8>::deserialize(from)?).map_err(D::Error::custom)
        }
    }

    impl Catalog {
        pub fn encode(&self) -> serde_json::Result<Vec<u8>> { serde_json::to_vec(self) }
        pub fn decode(bytes: &[u8]) -> serde_json::Result<Self> { serde_json::from_slice(bytes) }
    }

    impl Recorded {
        pub fn checkpoint_bytes(&self) -> serde_json::Result<Vec<u8>> { serde_json::to_vec(self) }
        pub fn from_checkpoint_bytes(bytes: &[u8]) -> serde_json::Result<Self> { serde_json::from_slice(bytes) }
    }
}
