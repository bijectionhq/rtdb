//! RTDB deployment credentials, provider mounts and issuer register reads on S3.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(feature = "provider")]
pub mod open;
pub mod acts;
pub mod registers;

use serde::{Deserialize, Serialize};

/// Leaf-owned configuration schema for Amazon S3 (Pass L §3.1, I12-34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: Option<String>,
    pub endpoint: Option<String>,
    #[serde(default)]
    pub path_style_access_enabled: bool,
    /// Explicitly accept requester billing on data and listing requests.
    #[serde(default)]
    pub requester_pays: bool,
}

impl S3Config {
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            prefix: None,
            endpoint: None,
            path_style_access_enabled: false,
            requester_pays: false,
        }
    }
}
