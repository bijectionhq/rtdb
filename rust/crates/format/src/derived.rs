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

    fn from_str(name: &str) -> std::result::Result<Self, Self::Err> {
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

/// The resolved view of an owner that a derived record was built over (cross-pass X8''', X8'''').
///
/// Coverage is a pure equality comparison between a record's `over` and the database's resolved view.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum OwnerView {
    /// The owner's stored objects without any erase page-patch overlay.
    #[default]
    Stored,
    /// The owner's view resolved through a metadata patch successor naming the patched metadata object.
    Patched { metadata_key: String },
}

impl OwnerView {
    pub fn from_metadata_overlay(patched_metadata_key: Option<&str>) -> Self {
        match patched_metadata_key.filter(|key| !key.is_empty()) {
            Some(key) => Self::Patched { metadata_key: key.to_owned() },
            None => Self::Stored,
        }
    }

    pub fn as_wire(&self) -> Option<&str> {
        match self {
            Self::Stored => None,
            Self::Patched { metadata_key } => Some(metadata_key.as_str()),
        }
    }
}

impl fmt::Display for OwnerView {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stored => out.write_str("stored"),
            Self::Patched { metadata_key } => write!(out, "patched:{metadata_key}"),
        }
    }
}

/// Unique per-build identity minted by the producing `DerivedLane` and never reused (cross-pass X8'''').
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BuildId([u8; 16]);

impl BuildId {
    /// Mints a fresh unique build identity for one derived-object build attempt.
    pub fn fresh() -> Self { Self(*uuid::Uuid::new_v4().as_bytes()) }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self { Self(bytes) }

    pub const fn as_bytes(&self) -> &[u8; 16] { &self.0 }

    pub fn from_slice(bytes: &[u8]) -> Result<Self> {
        let raw: [u8; 16] = bytes.try_into()
            .map_err(|_| Anomaly::from_code(crate::errors::INVALID_BUILD_ID, "BuildId must be 16 bytes"))?;
        Ok(Self(raw))
    }
}

impl fmt::Display for BuildId {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(out, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for BuildId {
    type Err = Anomaly;

    fn from_str(text: &str) -> Result<Self> {
        if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return Err(Anomaly::from_code(crate::errors::INVALID_BUILD_ID, format!("Invalid BuildId hex: {text}")));
        }
        let mut bytes = [0u8; 16];
        for (index, slot) in bytes.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&text[2 * index..2 * index + 2], 16)
                .map_err(|_| Anomaly::from_code(crate::errors::INVALID_BUILD_ID, format!("Invalid BuildId hex: {text}")))?;
        }
        Ok(Self(bytes))
    }
}

/// One per-owner derived artefact record held on a database's trie-catalog entries (K-06, X8''', X8'''').
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedRecord {
    pub kind: KindId,
    pub origin: DerivedOrigin,
    pub format: FormatGeneration,
    #[serde(with = "owner_key")]
    pub owner: rtdb_columnar::object_keys::ArtefactOwner,
    pub over: OwnerView,
    pub build: BuildId,
    pub read: ReadPattern,
    pub size: u64,
    pub receipt: Vec<u8>,
}

/// A derived record names its owner by the owner's object-key text, which its `FromStr` validates on read.
mod owner_key {
    use rtdb_columnar::object_keys::ArtefactOwner;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(owner: &ArtefactOwner, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(owner)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<ArtefactOwner, D::Error> {
        String::deserialize(deserializer)?.parse().map_err(serde::de::Error::custom)
    }
}

impl DerivedRecord {
    /// Whether this record covers a database reading `resolved_view` at `current_format`.
    pub fn covers(&self, current_format: FormatGeneration, resolved_view: &OwnerView) -> bool {
        self.format == current_format && &self.over == resolved_view
    }

    /// Host-owned object key derived purely from record fields (K-05, X8'''').
    pub fn object_key(&self, slug: &rtdb_columnar::object_keys::TableSlug) -> String {
        crate::artefact_keys::derived_object_key(slug, &self.owner, &self.kind, self.origin, self.build, self.format)
    }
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
        self.table == other.table
            && self.name == other.name
            && self.kind == other.kind
            && self.columns == other.columns
            && self.partition_columns == other.partition_columns
            && self.spec == other.spec
    }

    pub fn validate_name(name: &str) -> Result<()> {
        if name.is_empty() || name.len() > 256 || !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')) {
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

    #[test]
    fn derived_record_covers_only_matching_format_and_owner_view() {
        let owner = rtdb_columnar::object_keys::ArtefactOwner::Trie(
            rtdb_columnar::object_keys::TrieKey::l0(rtdb_value::coord::Version(1)).unwrap(),
        );
        let format = FormatGeneration::new(2).unwrap();
        let build_a = BuildId::from_bytes([1; 16]);
        let build_b = BuildId::from_bytes([2; 16]);
        assert_eq!(build_a.to_string().parse::<BuildId>().unwrap(), build_a);

        let record = DerivedRecord {
            kind: KindId::literal("search"),
            origin: DerivedOrigin::Declared { generation: 9 },
            format,
            owner: owner.clone(),
            over: OwnerView::Stored,
            build: build_a,
            read: ReadPattern::Ranged,
            size: 1024,
            receipt: vec![9, 8, 7],
        };
        assert!(record.covers(format, &OwnerView::Stored));
        assert!(!record.covers(FormatGeneration::new(3).unwrap(), &OwnerView::Stored));
        let patched = OwnerView::Patched { metadata_key: "tables/16384/meta/patched".into() };
        assert!(!record.covers(format, &patched));

        let replacement = DerivedRecord { build: build_b, ..record.clone() };
        let slug = rtdb_columnar::object_keys::TableSlug::for_oid(16_384);
        assert_ne!(record.object_key(&slug), replacement.object_key(&slug));
        assert!(record.object_key(&slug).starts_with("tables/16384/artefacts/"));
        assert!(record.object_key(&slug).ends_with(".2"));
    }
}
