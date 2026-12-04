use arrow_schema::Schema;
use rtdb_types::{Anomaly, Result, TableRef};

use crate::generated::xtdb::block::proto as pb;
use rtdb_types::object_keys::{TableSlug, TrieKey};

pub const FIRST_TABLE_OID: u32 = 16_384;

pub fn sort_relation_names<T>(names: &mut [(String, T)]) {
    names.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableEntry {
    pub oid: u32,
    pub table: TableRef,
    pub slug: TableSlug,
}

impl TableEntry {
    /// A table registered under `oid`, whose objects live under that oid for good: a renewed oid keeps the slug, so no
    /// later oid, nor any name, reaches an object key.
    pub fn new(oid: u32, table: TableRef) -> Result<Self> {
        Ok(Self { oid, slug: TableSlug::for_oid(oid), table })
    }

    pub fn from_proto(entry: &pb::TableEntry) -> Result<Self> {
        let oid = entry.oid.filter(|oid| *oid > 0).ok_or_else(|| invalid("Table entry has no valid OID"))?;
        let name = |value: &Option<String>| value.clone().filter(|name| !name.is_empty())
            .ok_or_else(|| invalid("Table entry has no qualified name"));
        Ok(Self {
            oid,
            table: TableRef::new(name(&entry.schema_name)?, name(&entry.table_name)?),
            slug: TableSlug::recorded(entry.slug.clone().unwrap_or_default())?,
        })
    }

    pub fn to_proto(&self) -> pb::TableEntry {
        pb::TableEntry { oid: Some(self.oid), schema_name: Some(self.table.schema.clone()), table_name: Some(self.table.table.clone()), slug: Some(self.slug.as_str().to_owned()) }
    }
}

pub use crate::publication_identity::same_publication_digest;

/// Digest of the encoded checkpoint root, before encryption or packing.
pub fn publication_digest(bytes: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes).into()
}

pub fn legacy_table_ref(name: &str) -> Result<TableRef> {
    let (schema, table) = name.split_once('/').unwrap_or(("public", name));
    if schema.is_empty() || table.is_empty() || table.contains('/') {
        return Err(invalid(format!("Invalid recorded table name: {name}")));
    }
    Ok(TableRef::new(schema, table))
}

/// Resolves an installed artefact record to the file opened by its replayed catalog.
pub fn replay_artefact_file(
    slug: &TableSlug, trie: &TrieKey, record: &crate::log::proto::ArtefactRecord,
) -> Result<Option<String>> {
    if crate::term_directory::sealed_change(record).is_some() { return Ok(None); }
    if record.kind() == crate::search_manifest::RECORD_KIND {
        let change = crate::log::proto::SearchRunChange::from_artefact(record)?;
        if change.retire_only() { return Ok(None); }
        let run = change.run.ok_or_else(|| invalid("Search publication has no replay run"))?;
        return Ok(Some(run.object_key()?));
    }
    Ok(Some(crate::artefact_keys::recorded_artefact_key(slug, trie, record)?))
}

pub const DECLARED_COLUMNS: &str = "io.rtdb.sql.declared-columns.v1";

pub fn schema_with_declarations(
    schema: Schema, declarations: &rtdb_types::StructFields<rtdb_types::LogicalType>,
) -> Result<Schema> {
    if schema.metadata().contains_key(DECLARED_COLUMNS) {
        return Err(invalid("The SQL declaration metadata is reserved"));
    }
    if declarations.is_empty() { return Ok(schema); }
    let mut metadata = schema.metadata().clone();
    metadata.insert(DECLARED_COLUMNS.into(), serde_json::to_string(declarations).map_err(invalid)?);
    Ok(schema.with_metadata(metadata))
}

pub fn schema_declarations(
    schema: &Schema,
) -> Result<rtdb_types::StructFields<rtdb_types::LogicalType>> {
    schema.metadata().get(DECLARED_COLUMNS)
        .map(|declarations| serde_json::from_str(declarations).map_err(invalid))
        .transpose().map(Option::unwrap_or_default)
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("rtdb.format/invalid-catalog", error.to_string())
}
