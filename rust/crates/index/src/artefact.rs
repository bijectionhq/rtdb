use std::collections::BTreeSet;
use std::sync::Arc;

use rtdb_format::log::proto::{ArtefactRecord, ArtefactScope};
use rtdb_types::object_keys::{ArtefactId, ArtefactOwner, ArtefactPack, TableSlug, TrieKey};
use rtdb_types::store::ObjectKey;
use rtdb_types::TableRef;

use rtdb_index_artefact::{ArtefactDefinition, ArtefactJob, ArtefactView, SnapshotSource};

use crate::{PartitionState, PartitionValue};
use rtdb_index_inventory::{TrieCatalog, TrieState};

impl ArtefactView for PartitionValue {
    type Read = crate::read::Read;
    type Database = ArtefactDatabase;
    type Write = rtdb_index_live::StagedWrite;
}

impl SnapshotSource<PartitionValue> for PartitionState {
    fn snapshot(&self) -> Arc<PartitionValue> { self.value() }
}

/// What a kind of artefact is handed to build one database's artefacts.
pub struct ArtefactDatabase {
    pub name: String,
    pub store: Arc<dyn rtdb_keys::storage::ObjectStore>,
    pub storage: Arc<rtdb_keys::storage::cache::BufferPool>,
    pub memory: Arc<rtdb_columnar::MemoryBudget>,
    pub history: Option<Arc<dyn crate::table_history::TableHistorySource>>,
    pub clock: Arc<dyn Fn() -> rtdb_types::Timestamp + Send + Sync>,
}

/// Whether a definition wants an artefact on a trie: above level 0, other than a level-1 current trie below the file size target, which is rewritten within a block or two, and historical only for a historical definition.
pub fn wants(definition: &ArtefactDefinition, trie: &TrieKey, size: i64, file_size_target: i64) -> bool {
    (definition.historical || trie.recency().is_none()) && (definition.packed
        || (trie.level() > 0 && !(trie.level() == 1 && trie.recency().is_none() && size < file_size_target)))
}

/// Live tries above level 0 that lack an artefact for a definition, current side first, then higher levels first; historical tries only for a historical definition.
/// A level-1 current trie below the file size target is rewritten within a block or two, so it is left to the scan.
/// For a definition with `group_bytes`, a partition group every member of which is live and lacks the artefact, within that many bytes, is one job; a group that is not becomes a job per member that lacks it.
pub fn available_artefact_jobs(catalog: &TrieCatalog, definitions: &[ArtefactDefinition]) -> Vec<ArtefactJob> {
    let mut jobs = Vec::new();
    for definition in definitions {
        if definition.packed {
            jobs.extend(packed_jobs(catalog, definition));
            continue;
        }
        let lacking = |trie: &rtdb_index_inventory::CatalogTrie| trie.state == TrieState::Live && trie.artefact(&definition.kind, &definition.id, definition.version).is_none();
        let mut grouped = BTreeSet::new();
        for trie in catalog.current_tries(&definition.table).into_iter()
            .filter(|trie| wants(definition, &trie.key, trie.data_file_size, catalog.file_size_target()))
            .filter(|trie| lacking(trie)) {
            if let (Some(limit), Some(group)) = (definition.group_bytes, trie.key.part_group()) {
                if grouped.contains(&group) { continue; }
                let members = catalog.group_members(&definition.table, &group);
                let size = members.iter().fold(0i64, |total, member| total.saturating_add(member.data_file_size));
                if members.len() == group.members().len() && members.iter().all(|member| lacking(member)) && size <= limit {
                    grouped.insert(group.clone());
                    jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Group(group) });
                    continue;
                }
            }
            jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Trie(trie.key.clone()) });
        }
    }
    jobs.sort_by_cached_key(|job| { let trie = job.first_trie(); (trie.recency().is_some(), std::cmp::Reverse(trie.level()), trie, job.definition.clone()) });
    jobs
}

fn packed_jobs(catalog: &TrieCatalog, definition: &ArtefactDefinition) -> Vec<ArtefactJob> {
    let mut groups = Vec::<(Vec<&rtdb_index_inventory::CatalogTrie>, i64)>::new();
    let mut jobs = Vec::new();
    let record = |trie: &rtdb_index_inventory::CatalogTrie| trie.artefact(&definition.kind, &definition.id, definition.version).map(ArtefactRecord::scope);
    let limit = definition.group_bytes.unwrap_or(0);
    for trie in catalog.current_tries(&definition.table).into_iter()
        .filter(|trie| wants(definition, &trie.key, trie.data_file_size, catalog.file_size_target())) {
        let scope = record(trie);
        if scope.is_some_and(|scope| scope != ArtefactScope::Trie) { continue; }
        if trie.key.level() == 0 || trie.key.part().is_empty() || trie.data_file_size > limit {
            if scope.is_none() { jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Trie(trie.key.clone()) }); }
            continue;
        }
        if let Some((members, bytes)) = groups.iter_mut().find(|(members, bytes)| {
            members.len() < ArtefactPack::MAX_MEMBERS && bytes.saturating_add(trie.data_file_size) <= limit
                && members.iter().all(|member| member.key.recency() == trie.key.recency()
                    && !trie.key.part().starts_with(member.key.part()) && !member.key.part().starts_with(trie.key.part()))
        }) {
            members.push(trie);
            *bytes += trie.data_file_size;
        } else {
            groups.push((vec![trie], trie.data_file_size));
        }
    }
    for (members, _) in groups {
        let keys = members.iter().map(|member| member.key.clone()).collect();
        if let Ok(pack) = ArtefactPack::new(keys) {
            jobs.push(ArtefactJob { definition: definition.clone(), owner: ArtefactOwner::Pack(pack) });
        } else {
            jobs.extend(members.into_iter().filter(|member| record(member).is_none()).map(|member| ArtefactJob {
                definition: definition.clone(), owner: ArtefactOwner::Trie(member.key.clone()),
            }));
        }
    }
    jobs
}

/// A definition version no job will build again: neither in force, nor newer than the snapshot's basis and so perhaps in force beyond it.
fn retired(definitions: &[ArtefactDefinition], table: &TableRef, kind: &str, id: &ArtefactId, version: i64, basis: i64) -> bool {
    version <= basis && !definitions.iter().any(|definition| &definition.table == table && definition.kind == kind && definition.id == *id && definition.version == version)
}

/// A trie that is not live is left to the collector.
pub fn retired_artefacts(catalog: &TrieCatalog, table: &TableRef, kind: &str, definitions: &[ArtefactDefinition], basis: i64) -> Vec<(TrieKey, ArtefactRecord)> {
    catalog.iter_tries(table).filter(|trie| trie.state == TrieState::Live).flat_map(|trie| trie.artefacts.iter()
        .filter(|record| record.kind() == kind && retired(definitions, table, kind, &record.artefact_id(), record.definition_version(), basis))
        .map(|record| (trie.key.clone(), record.clone()))).collect()
}

/// Objects of `kind`, for a retired definition, under a live trie or a partition group with a live member, that no live trie they cover records: a builder uploaded each and failed before publishing it.
pub fn stray_artefacts<'a>(catalog: &TrieCatalog, table: &TableRef, slug: &TableSlug, kind: &str, definitions: &[ArtefactDefinition], basis: i64, listed: impl IntoIterator<Item = &'a ObjectKey>) -> Vec<ObjectKey> {
    listed.into_iter().filter(|object| {
        let Some((owner, found, id, version)) = slug.parse_artefact_key(object.as_str()) else { return false };
        let live: Vec<_> = owner.tries().iter().filter_map(|key| catalog.trie(table, key)).filter(|trie| trie.state == TrieState::Live).collect();
        found == kind && retired(definitions, table, kind, &id, version, basis) && !live.is_empty() && live.iter().all(|trie| trie.artefact(kind, &id, version).is_none())
    }).cloned().collect()
}
