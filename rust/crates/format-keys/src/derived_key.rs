//! Components of a derived artefact's storage key.

use std::{fmt, num::NonZeroU32, str::FromStr};

use rtdb_storage_encoding::ordered_hex;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use crate::derived_step as step;

/// The physical format of a derived object within its kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FormatGeneration(NonZeroU32);

impl FormatGeneration {
    pub const fn new(generation: u32) -> Option<Self> {
        match NonZeroU32::new(generation) {
            Some(generation) => Some(Self(generation)),
            None => None,
        }
    }

    pub const fn get(self) -> u32 { self.0.get() }
}

impl fmt::Display for FormatGeneration {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { fmt::Display::fmt(&self.0, out) }
}

impl Serialize for FormatGeneration {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_u32(self.get())
    }
}

impl<'de> Deserialize<'de> for FormatGeneration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let generation = u32::deserialize(deserializer)?;
        Self::new(generation).ok_or_else(|| serde::de::Error::custom("format generation must be non-zero"))
    }
}

/// Whether a derived record comes from a declared side index or from the host's intrinsic entity history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DerivedOrigin {
    Declared { generation: u64 },
    Intrinsic,
}

impl DerivedOrigin {
    pub fn key_segment(self) -> String {
        match self {
            Self::Declared { generation } => format!("d{generation}"),
            Self::Intrinsic => "intrinsic".into(),
        }
    }
}

/// Unique per-build identity minted by the job that builds it and never reused (cross-pass X8'''').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BuildId([u8; 16]);

impl BuildId {
    /// The job that builds draws the bytes for each attempt.
    pub const fn from_bytes(bytes: [u8; 16]) -> Self { Self(bytes) }

    pub const fn as_bytes(&self) -> &[u8; 16] { &self.0 }

    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        step::build_bytes(bytes).map(Self)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_BUILD_ID, "BuildId must be 16 bytes"))
    }
}

impl fmt::Display for BuildId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&ordered_hex::hex_bytes(&self.0))
    }
}

impl FromStr for BuildId {
    type Err = Anomaly;

    fn from_str(text: &str) -> Result<Self> {
        ordered_hex::parse_hex_bytes(text).map(Self)
            .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_BUILD_ID, format!("Invalid BuildId hex: {text}")))
    }
}
