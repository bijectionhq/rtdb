use std::{borrow::Cow, collections::BTreeMap, fmt, num::NonZeroU32, str::FromStr};

use rtdb_value::{error::{Anomaly, Result}, id::TableRef, value::Value};
use serde::{Deserialize, Serialize};

/// A kind's stable identity, which can occupy one component of an object key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KindId(Cow<'static, str>);

impl Serialize for KindId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for KindId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        name.parse().map_err(serde::de::Error::custom)
    }
}

impl KindId {
    pub const fn literal(name: &'static str) -> Self {
        assert!(valid_kind(name), "Expected a canonical derived kind name");
        Self(Cow::Borrowed(name))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

const fn valid_kind(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_lowercase() {
        return false;
    }
    let mut index = 1;
    while index < bytes.len() {
        let byte = bytes[index];
        if !(byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')) {
            return false;
        }
        index += 1;
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidKindId;

impl fmt::Display for InvalidKindId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Expected a canonical derived kind name")
    }
}

impl std::error::Error for InvalidKindId {}

impl FromStr for KindId {
    type Err = InvalidKindId;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        if valid_kind(name) { Ok(Self(Cow::Owned(name.to_owned()))) } else { Err(InvalidKindId) }
    }
}

impl fmt::Display for KindId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { out.write_str(self.as_str()) }
}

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

/// How a derived object is read from storage; declared on its record rather than sniffed from its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReadPattern {
    Whole,
    Ranged,
}

/// One side-index declaration held in a database's captured table catalog, unique per `(table, name)`.
///
/// The plug-in validates options into opaque `spec` bytes during resolution; the host stores and captures
/// them verbatim without interpreting `spec`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDeclaration {
    pub table: TableRef,
    pub name: String,
    pub kind: KindId,
    pub columns: Vec<String>,
    pub partition_columns: Vec<String>,
    pub generation: u64,
    pub spec: Vec<u8>,
}

impl IndexDeclaration {
    pub fn key(&self) -> (&TableRef, &str) { (&self.table, self.name.as_str()) }

    pub fn validate_name(name: &str) -> Result<()> {
        if name.is_empty() || name.len() > 256 || !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')) {
            return Err(Anomaly::incorrect("rtdb.index/invalid-name", format!("Invalid index name: {name}")));
        }
        Ok(())
    }
}

/// Passive spec codec implemented by each side-index plug-in.
///
/// Called by the resolver to validate DDL/native options into opaque spec bytes, and by `xt.indexes`
/// to render stored spec bytes into readable options.
pub trait IndexSpec: Send + Sync {
    fn kind(&self) -> KindId;

    fn validate(
        &self,
        table: &TableRef,
        name: &str,
        columns: &[String],
        partition_columns: &[String],
        options: &BTreeMap<String, Value>,
    ) -> Result<Vec<u8>>;

    fn render(&self, spec: &[u8]) -> Result<BTreeMap<String, String>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_identity_has_one_storage_component() {
        const ENTITY_HISTORY: KindId = KindId::literal("entity-history");
        assert_eq!("entity-history".parse::<KindId>().unwrap(), ENTITY_HISTORY);
        assert_eq!(ENTITY_HISTORY.to_string(), "entity-history");
        for name in ["", ".", "..", "search/vector", "search\\vector", "Search", "0search", "search\0", "récherche"] {
            assert_eq!(name.parse::<KindId>(), Err(InvalidKindId));
        }
    }

    #[test]
    fn zero_is_not_a_physical_format_generation() {
        assert_eq!(FormatGeneration::new(0), None);
        assert_eq!(FormatGeneration::new(2).unwrap().to_string(), "2");
    }

    #[test]
    fn index_declaration_roundtrips_through_serde_with_opaque_spec() {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "docs_body".into(),
            kind: KindId::literal("search"),
            columns: vec!["body".into()],
            partition_columns: vec![],
            generation: 42,
            spec: vec![1, 2, 3, 4],
        };
        let encoded = serde_json::to_vec(&declaration).unwrap();
        let decoded: IndexDeclaration = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded, declaration);
        assert!(IndexDeclaration::validate_name("docs_body").is_ok());
        assert!(IndexDeclaration::validate_name("").is_err());
        assert!(IndexDeclaration::validate_name("bad/name").is_err());
    }
}
