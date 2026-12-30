//! Compact per-table cold-manifest index carried in [`super::IndexHead`] and [`super::DbHead`].
//!
//! Each table maps to a [`ColdArchiveRoot`] holding only compact [`ColdManifestSummary`] records.
//! Because this snapshot carries table names, it is stored on the sealed schema page alongside
//! `Definitions` and `Lineage` (keeping the top page name-free) and omitted completely when empty.

#[path = "cold_archive_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cold_archive_step;
use cold_archive_step as step;

use std::collections::{BTreeMap, BTreeSet};

use prost::Message;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_catalog::{ColdArchiveRoot, ColdManifestSummary};
use rtdb_storage_encoding::{coord::Version, schema::{Schema, SchemaId}, key_id::KeyId};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::cold_summary_fields::{summary as summary_fields, summary_message, SummaryFields, SummaryRow};
use super::snapshot_refusal::{invalid, malformed, SNAPSHOT};
use crate::{
    proto::{self, cold_archive_index as wire},
    schemas::{COLD_ARCHIVE_INDEX_ID, COLD_ARCHIVE_INDEX_NAME},
};

/// Compact per-table map of [`ColdArchiveRoot`] summaries stored in [`super::IndexHead`].
///
/// Invariant: every root held here satisfies [`ColdArchiveRoot::validate`]. The map is private and only these
/// constructors build one: [`Schema::try_decode`] admits each summary through [`ColdArchiveRoot::push_summary`], which
/// performs exactly `validate`'s checks; [`Self::with_table_archive`] validates the whole root; and [`Self::replace_manifest`]
/// goes through [`ColdArchiveRoot::replace_summary`]. A restored
/// or imported head is decoded through `try_decode`, and an in-place restore keeps its predecessor's index, so an invalid
/// archive in a checkpoint is refused there as a typed anomaly. `attach_cold_archives` therefore treats a refusal from
/// `TrieCatalog::with_cold_archives`, whose only failure is `validate`, as an invariant breach.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColdArchiveIndex(BTreeMap<TableRef, ColdArchiveRoot>);

impl ColdArchiveIndex {
    pub fn is_empty(&self) -> bool {
        !step::has_tables(self.0.len())
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn get(&self, table: &TableRef) -> Option<&ColdArchiveRoot> {
        self.0.get(table).and_then(|archive| step::retained(archive.len(), archive))
    }

    pub fn tables(&self) -> &BTreeMap<TableRef, ColdArchiveRoot> {
        &self.0
    }

    pub fn iter(&self) -> impl Iterator<Item = (&TableRef, &ColdArchiveRoot)> {
        self.0.iter()
    }

    /// Whether every run of every manifest ends at or below `marker`. A cap born at `marker` then holds each manifest whole.
    /// A read skips a manifest by the caps of its newest run, so a cap that held only its older runs would be missed there,
    /// and their rows with it. [`super::IndexHead::restore_in_place`] and the birth of a fork refuse such a cap (Verus area
    /// `cold_skip`).
    pub(super) fn lies_under(&self, marker: Version) -> bool {
        self.0.values().flat_map(|archive| &archive.manifests).all(|manifest| step::covered(manifest.max_through.0.0, marker.0))
    }

    /// The refusal of a cap at `marker` that would hold only a part of the archive. The archive holds committed rows only and
    /// `marker` is at or past the whole head, so the head is damaged and no other target helps. An older root can still be forked.
    pub(super) fn past_marker(&self, marker: Version) -> Anomaly {
        let newest = self.0.values().flat_map(|archive| &archive.manifests).map(|manifest| manifest.max_through.0.0).fold(0, step::newest);
        super::invalid(format!(
            "The cold archive holds rows up to version {}, past the head's own version {}. The head is damaged: another \
             target time meets the same refusal. Fork this database from an older root",
            newest, marker.0,
        ))
    }

    /// All live immutable cold-manifest object keys referenced across every table in this head.
    pub fn manifest_keys(&self) -> BTreeSet<ObjectKey> {
        self.0
            .values()
            .flat_map(|archive| archive.manifest_keys().cloned())
            .collect()
    }

    /// Replaces `table`'s cold archive root, dropping the table entry when empty.
    pub fn with_table_archive(&self, table: TableRef, archive: ColdArchiveRoot) -> Result<Self> {
        archive.validate()?;
        let mut next = self.0.clone();
        match step::retained(archive.len(), archive) {
            None => { next.remove(&table); }
            Some(root) => { next.insert(table, root); }
        }
        Ok(Self(next))
    }

    /// Atomically replaces one manifest summary in `table`'s cold archive root.
    pub fn replace_manifest(
        &self,
        table: &TableRef,
        old_manifest_key: &ObjectKey,
        new_summary: ColdManifestSummary,
    ) -> Result<Self> {
        let mut next = self.0.clone();
        let archive = step::replacement_target(next.get_mut(table))
            .map_err(|()| invalid(format!("Table {table} has no cold archive")))?;
        archive.replace_summary(old_manifest_key, new_summary)?;
        Ok(Self(next))
    }
}

impl Schema for ColdArchiveIndex {
    const NAME: &'static str = COLD_ARCHIVE_INDEX_NAME;
    const ID: SchemaId = COLD_ARCHIVE_INDEX_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.is_empty() {
            return Err(invalid("An empty cold archive index is omitted from checkpoints"));
        }
        let mut tables = Vec::with_capacity(self.0.len());
        for (table, archive) in &self.0 {
            archive.validate()?;
            if !step::has_manifests(archive.len()) {
                return Err(invalid(format!("Cold archive entry for {table} is empty")));
            }
            let manifests = archive
                .manifests
                .iter()
                .map(|summary| summary_message(SummaryRow {
                    manifest_sha256: summary.manifest_sha256.to_vec(),
                    manifest_key: summary.manifest_key.as_str().to_owned(),
                    min_system_from: summary.min_system_from,
                    max_system_from: summary.max_system_from,
                    min_recency: summary.min_recency,
                    max_recency: summary.max_recency,
                    run_count: summary.run_count,
                    byte_len: summary.byte_len,
                    erase_settled_through: summary.erase_settled_through,
                    compartment: summary.compartment.map(|unit| unit.0.to_vec()),
                    max_through: summary.max_through,
                    sections: summary.sections.iter().map(|(identity, generation)| wire::SectionKey {
                        identity: identity.to_vec(), generation: Some(*generation),
                    }).collect(),
                }))
                .collect();
            tables.push(wire::TableArchive {
                schema: table.schema.clone(),
                table: table.table.clone(),
                manifests,
            });
        }
        Ok(proto::ColdArchiveIndex { tables }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::ColdArchiveIndex::decode(bytes).map_err(malformed)?;
        if !step::has_tables(message.tables.len()) {
            return Err(invalid("A cold archive index snapshot must not be empty"));
        }
        let mut index = BTreeMap::new();
        for entry in message.tables {
            if !step::named_table(entry.schema.len(), entry.table.len()) {
                return Err(invalid("A cold archive table entry requires non-empty schema and table names"));
            }
            if !step::has_manifests(entry.manifests.len()) {
                return Err(invalid("A cold archive table entry must hold at least one manifest summary"));
            }
            let table = TableRef::new(entry.schema, entry.table);
            let mut root = ColdArchiveRoot::default();
            for summary in entry.manifests {
                root.push_summary(decode_summary(summary)?)?;
            }
            if !step::first_entry(index.insert(table, root)) {
                return Err(invalid("A cold archive index snapshot repeats a table"));
            }
        }
        Ok(Self(index))
    }
}

fn decode_summary(summary: wire::Summary) -> Result<ColdManifestSummary> {
    let SummaryFields {
        manifest_sha256, manifest_key, min_system_from, max_system_from, min_recency, max_recency, run_count, byte_len,
        erase_settled_through, compartment, max_through, sections,
    } = summary_fields(summary);
    let manifest_key = ObjectKey::new(manifest_key)
        .map_err(|error| invalid(format!("Invalid cold manifest key: {error}")))?;
    let compartment = compartment
        .map(|bytes| {
            <[u8; 32]>::try_from(bytes.as_slice())
                .map(KeyId)
                .map_err(|_| invalid("A cold manifest compartment digest must be 32 bytes"))
        })
        .transpose()?;
    Ok(ColdManifestSummary {
        manifest_sha256: manifest_sha256.try_into()
            .map_err(|_| invalid("A cold manifest digest must be 32 bytes"))?,
        manifest_key,
        min_system_from: SNAPSHOT.required(min_system_from, "the first system time of a cold manifest")?,
        max_system_from: SNAPSHOT.required(max_system_from, "the last system time of a cold manifest")?,
        min_recency: SNAPSHOT.required(min_recency, "the first recency of a cold manifest")?,
        max_recency: SNAPSHOT.required(max_recency, "the last recency of a cold manifest")?,
        run_count: SNAPSHOT.required(run_count, "the run count of a cold manifest")?,
        byte_len: SNAPSHOT.required(byte_len, "the length of a cold manifest")?,
        erase_settled_through: SNAPSHOT.required(erase_settled_through, "the settled erase of a cold manifest")?,
        compartment,
        max_through: SNAPSHOT.required(max_through, "the newest run of a cold manifest")?,
        sections: sections.into_iter().map(|key| Ok((
            <[u8; 32]>::try_from(key.identity.as_slice())
                .map_err(|_| invalid("A cold manifest section identity must be 32 bytes"))?,
            SNAPSHOT.required(key.generation, "the generation of a cold manifest's section")?,
        ))).collect::<Result<_>>()?,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_catalog::RunsThrough;
    use rtdb_storage_encoding::schema::Framed;

    use super::*;

    #[test]
    fn cold_archive_index_round_trips_through_framed_snapshot() -> Result<()> {
        let table = TableRef::new("public", "ledger");
        let tenant = KeyId::of(b"tenant-01");
        let summary = ColdManifestSummary {
            manifest_sha256: [7; 32],
            manifest_key: ObjectKey::new("tables/1/cold/m0001.rcm").unwrap(),
            min_system_from: Timestamp(100),
            max_system_from: Timestamp(500),
            min_recency: Timestamp(200),
            max_recency: Timestamp(900),
            run_count: 64,
            byte_len: 1_048_576,
            erase_settled_through: Version(42),
            compartment: Some(tenant),
            max_through: RunsThrough(Version(100)),
            sections: vec![([3; 32], 7), ([3; 32], 9), ([4; 32], 1)],
        };
        let mut root = ColdArchiveRoot::default();
        root.push_summary(summary)?;
        let index = ColdArchiveIndex::default().with_table_archive(table, root)?;
        let encoded = Framed::encode(&index)?;
        let decoded: ColdArchiveIndex = encoded.decode()?;
        assert_eq!(decoded, index);
        assert!(Framed::encode(&ColdArchiveIndex::default()).is_err());
        Ok(())
    }

    #[test]
    fn an_archive_lies_under_a_marker_only_whole() -> Result<()> {
        let mut newer = wire_summary("tables/1/cold/b.rcm", 4, 300, 950);
        newer.max_through = Some(12);
        let index = decode(vec![wire_summary("tables/1/cold/a.rcm", 3, 200, 900), newer])?;
        assert!(index.lies_under(Version(12)) && !index.lies_under(Version(11)));
        assert!(ColdArchiveIndex::default().lies_under(Version(0)));
        let refused = index.past_marker(Version(11)).to_string();
        assert!(refused.contains("version 12") && refused.contains("version 11"), "{refused}");
        Ok(())
    }

    fn wire_summary(key: &str, run_count: u32, min_recency: i64, max_recency: i64) -> wire::Summary {
        wire::Summary {
            manifest_sha256: vec![7; 32], manifest_key: key.to_owned(), min_system_from: Some(100),
            max_system_from: Some(500), min_recency: Some(min_recency), max_recency: Some(max_recency), run_count: Some(run_count),
            byte_len: Some(1024), erase_settled_through: Some(0), compartment: None, max_through: Some(9),
            sections: Vec::new(),
        }
    }

    fn decode(manifests: Vec<wire::Summary>) -> Result<ColdArchiveIndex> {
        let bytes = proto::ColdArchiveIndex {
            tables: vec![wire::TableArchive { schema: "public".into(), table: "ledger".into(), manifests }],
        }.encode_to_vec();
        ColdArchiveIndex::try_decode(&bytes)
    }

    #[test]
    fn a_checkpointed_archive_that_would_fail_validation_is_refused_at_decode() {
        assert!(decode(vec![wire_summary("tables/1/cold/a.rcm", 0, 200, 900)]).is_err(), "no runs");
        assert!(decode(vec![wire_summary("tables/1/cold/a.rcm", 3, 900, 200)]).is_err(), "inverted recency");
        assert!(decode(vec![
            wire_summary("tables/1/cold/a.rcm", 3, 200, 900),
            wire_summary("tables/1/cold/a.rcm", 4, 300, 950),
        ]).is_err(), "repeated manifest key");
    }

    #[test]
    fn a_summary_that_lost_a_bound_is_refused_and_not_read_as_zero() {
        let whole = wire_summary("tables/1/cold/a.rcm", 3, 200, 900);
        assert!(decode(vec![whole.clone()]).is_ok());
        assert!(decode(vec![wire::Summary { max_through: None, ..whole.clone() }]).is_err(), "a read would pass over all its runs");
        assert!(decode(vec![wire::Summary { min_system_from: None, ..whole.clone() }]).is_err());
        assert!(decode(vec![wire::Summary { erase_settled_through: None, ..whole }]).is_err());
    }

    #[test]
    fn every_decoded_archive_attaches_to_a_trie_catalog() -> Result<()> {
        let index = decode(vec![
            wire_summary("tables/1/cold/a.rcm", 3, 200, 900),
            wire_summary("tables/1/cold/b.rcm", 4, 300, 950),
        ])?;
        for archive in index.tables().values() {
            archive.validate()?;
        }
        let tries = rtdb_catalog::TrieCatalog::default().with_cold_archives(index.tables())?;
        assert_eq!(tries.cold_archive(&TableRef::new("public", "ledger")).map(ColdArchiveRoot::len), Some(2));
        Ok(())
    }
}
