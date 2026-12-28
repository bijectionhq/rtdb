//! The declaration of a side index, and the kinds that name what builds one.

use std::{borrow::Cow, collections::BTreeMap, fmt, str::FromStr};

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{id::TableRef, value::Value}};
use serde::{Deserialize, Serialize};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod names;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_declaration_step;
use index_declaration_step as step;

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
        assert!(names::names_kind(name.as_bytes()), "Expected a canonical derived kind name");
        Self(Cow::Borrowed(name))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

/// The kind of a full-text side index.
pub const SEARCH_KIND: KindId = KindId::literal("search");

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

    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
        if names::names_kind(name.as_bytes()) { Ok(Self(Cow::Owned(name.to_owned()))) } else { Err(InvalidKindId) }
    }
}

impl fmt::Display for KindId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { out.write_str(self.as_str()) }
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

    /// Whether two declarations describe the same index definition, ignoring their declaring transaction generation.
    pub fn same_definition(&self, other: &Self) -> bool {
        step::same_definition(
            step::same_address(self.table == other.table, self.name == other.name),
            self.kind == other.kind,
            step::same_columns(self.columns == other.columns, self.partition_columns == other.partition_columns),
            self.spec == other.spec,
        )
    }

    pub fn validate_name(name: &str) -> Result<()> {
        if !names::names_index(name.as_bytes()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_NAME, format!("Invalid index name: {name}")));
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
