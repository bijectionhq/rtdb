//! Derived files built over tries that are already published: stored under fresh object names, and recorded on their
//! tries by a derived publication through the log.

use rtdb_format::{Retirement, derived_retirement, log::proto::{ArtefactRecord, publication}};
use rtdb_types::object_keys::{TrieKey, published_object_key};
use rtdb_types::store::ObjectKey;
use rtdb_keys::storage::{ObjectStore, allocation::ObjectAllocator};
use rtdb_keys::UnitName;
use rtdb_types::catalog::TableEntry;
use rtdb_columnar::page_layout::ObjectForm;
use rtdb_types::{Anomaly, Result, TableRef, kernel::{ObjectName, Pos}};
use crate::artefact_contracts::{DerivedCatalog, DerivedInput, StagedDerived};

use crate::table_catalog::Decision;
use crate::artefact_contracts::DerivedPublisher;
use crate::inventory::{TrieCatalog, TrieObjects};

pub struct TriePublication<'a>(pub &'a TrieCatalog);

impl DerivedCatalog for TriePublication<'_> {
    fn derived_input(&self, table: &TableRef, trie: &TrieKey) -> Option<DerivedInput> {
        self.0.trie(table, trie).map(|trie| match &trie.objects {
            TrieObjects::Keyed => DerivedInput::Keyed,
            TrieObjects::Published { data, .. } => DerivedInput::Published(data.name),
        })
    }

    fn rebuilt_files(&self, table: &TableRef, trie: &TrieKey, definition: &ArtefactRecord) -> Vec<ObjectName> {
        match self.0.trie(table, trie).map(|trie| &trie.objects) {
            Some(TrieObjects::Published { derived, .. }) => derived.iter()
                .filter(|(record, _)| same_definition_version(record, definition))
                .map(|(_, object)| object.name).collect(),
            _ => Vec::new(),
        }
    }
}

fn same_definition_version(left: &ArtefactRecord, right: &ArtefactRecord) -> bool {
    left.kind() == right.kind() && left.artefact_id() == right.artefact_id() && left.definition_version() == right.definition_version()
}

/// Stores `staged` under a fresh object name and publishes it as a derived file of each of `tries`, published tries of
/// `table` in `catalog`, planned against the catalog at `base`, retiring each file those tries hold for the same definition
/// version: a rebuild replaces the file it rebuilds.
/// Returns the catalog's decision: on `InputNotLive` a trie was compacted away meanwhile, and the stored object is an orphan.
pub async fn publish_derived_file(store: &dyn ObjectStore, publisher: &dyn DerivedPublisher, catalog: &dyn DerivedCatalog,
    table: &TableEntry, base: Pos, tries: &[TrieKey], staged: StagedDerived<'_>) -> Result<Decision>
{
    let rebuilt = tries.iter().flat_map(|key| catalog.rebuilt_files(&table.table, key, &staged.record))
        .collect::<std::collections::BTreeSet<_>>();
    publish_derived_run(store, publisher, catalog, table, base, tries, staged, rebuilt.into_iter().collect(), None).await
}

/// Stores `staged` under a fresh object name and publishes it as a derived file of each of `tries` beside the files they
/// already hold, retiring exactly the derived files named in `retires` in the same publication: a merge names its inputs. A rebuild that masks an erase names it as its witness.
/// Returns the catalog's decision, as `publish_derived_file` does.
#[allow(clippy::too_many_arguments)]
pub async fn publish_derived_run(store: &dyn ObjectStore, publisher: &dyn DerivedPublisher, catalog: &dyn DerivedCatalog,
    entry: &TableEntry, base: Pos, tries: &[TrieKey], staged: StagedDerived<'_>, retires: Vec<ObjectName>, erase: Option<Pos>) -> Result<Decision>
{
    let table = &entry.table;
    let extends = tries.iter().map(|key| match catalog.derived_input(table, key) {
        Some(DerivedInput::Published(data)) => Ok(data),
        Some(DerivedInput::Keyed) => Err(Anomaly::incorrect("rtdb.index/derived-over-keyed-trie",
            format!("Trie {key} of {table} was not published with object names, so no derived file can extend it"))),
        None => Err(Anomaly::incorrect("rtdb.index/derived-over-unknown-trie", format!("Trie {key} is not in {table}'s catalog"))),
    }).collect::<Result<Vec<_>>>()?;
    let name = ObjectAllocator::fresh().allocate()?.history_name();
    let key = ObjectKey::new(published_object_key(name)?)?;
    let (version, stored) = if rtdb_keys::storage::search_staging::of(store).requires_search_publication() {
        let version: Option<rtdb_format::log::proto::PublishedObjectVersion> = store.put_file_with_publication(&key, staged.file).await?.map(Into::into);
        if version.is_none() && staged.record.kind() == rtdb_format::search_manifest::RECORD_KIND {
            return Err(Anomaly::fault("rtdb.index/search-publication", "Search upload returned no immutable provider publication"));
        }
        (version, rtdb_keys::storage::StoredUnit { sha256: staged.sha256, length: staged.length, sealed: None })
    } else {
        (None, store.put_unit_file(&UnitName::new(key)?, ObjectForm::Opaque, staged.file).await?)
    };
    let file = publication::DerivedFile {
        object: Some(publication::PhysicalObject {
            sealed: rtdb_format::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name.into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), version: version.clone(),
        }),
        metadata: Some(ArtefactRecord { published_version: version, ..staged.record }),
        // The writer that appends the publication marks it with the ledgers the job was planned under.
        planned: None,
    };
    let record = derived_retirement(entry.oid, base, retires.into_iter().map(Retirement::File).collect(),
        extends.into_iter().map(|trie| (trie, vec![file.clone()])).collect())?;
    let record = if let Some(erase) = erase {
        let mut wire = rtdb_format::log::proto::Publication::from(&record);
        wire.ordered_index_erase = Some(erase.0);
        rtdb_format::PublishRecord::try_from(wire)?
    } else { record };
    publisher.publish_derived(record).await
}

/// Publishes the retirement of every derived file each of `retirements` names from the live tries of `table`, planned
/// against the catalog at `base`: a definition version that has left force, or single files.
/// The dropped files' objects are reachable from the catalog no longer, so garbage collection reclaims them.
pub async fn retire_derived(publisher: &dyn DerivedPublisher, table: &TableEntry, base: Pos, retirements: Vec<Retirement>)
    -> Result<Decision>
{
    publisher.publish_derived(derived_retirement(table.oid, base, retirements, Vec::new())?).await
}

/// Whether any of `tries` was published with object names, so that a file derived from it has to enter the catalog
/// through `publish_derived_file` rather than under a key the table's slug derives.
pub fn any_published(catalog: &dyn DerivedCatalog, table: &TableRef, tries: &[TrieKey]) -> bool {
    tries.iter().any(|key| matches!(catalog.derived_input(table, key), Some(DerivedInput::Published(_))))
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use std::path::Path;

    use rtdb_keys::storage::artefact_io::staged_file_sha256;
    use rtdb_store::ObjectRead;
    use parking_lot::Mutex;
    use rtdb_format::PublishRecord;
    use rtdb_types::object_keys::PhysicalObjectName;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_types::{kernel::Pos, Timestamp, kernel::ObjectName};

    use super::*;
    use rtdb_keys::storage::ReservedReads;
    use crate::inventory::{CatalogTrie, TrieCatalog};

    #[derive(Default)]
    struct Recording(Mutex<Vec<PublishRecord>>);

    #[async_trait::async_trait]
    impl DerivedPublisher for Recording {
        async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
            self.0.lock().push(record);
            Ok(Decision::Applied)
        }
    }

    fn name(sequence: u64) -> ObjectName {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        PhysicalObjectName { sequence, ..producer }.history_name()
    }

    fn object(sequence: u64) -> Option<publication::PhysicalObject> {
        Some(publication::PhysicalObject { sealed: None, name: Some(name(sequence).into()), sha256: Some(vec![1; 32]), length: Some(8), version: None })
    }

    #[tokio::test]
    async fn a_derived_file_is_stored_under_a_fresh_name_and_published_onto_its_trie() {
        let table = TableRef::new("public", "docs");
        let entry = TableEntry::new(7, table.clone()).unwrap();
        let key = TrieKey::l0(Pos(4)).unwrap();
        let descriptor = publication::File { data: object(1), metadata: object(2), trie_key: Some(key.to_string()), ..Default::default() };
        let catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), [CatalogTrie::published(&descriptor).unwrap()], Timestamp(0)).unwrap();
        let file = std::env::temp_dir().join(format!("rtdb-index-derived-{}", std::process::id()));
        std::fs::write(&file, b"postings").unwrap();
        let store = MemoryStore::default();
        let publisher = Recording::default();
        let record = ArtefactRecord { kind: Some("spatial".into()), definition_ordinal: Some(16_390), encoding: Some("geo".into()), definition_version: Some(1), ..Default::default() };
        let staged = StagedDerived { file: &file, sha256: staged_file_sha256(&file).unwrap(),
            length: file.metadata().unwrap().len(), record: record.clone() };
        assert_eq!(staged.length, 8);

        assert_eq!(publish_derived_file(&store, &publisher, &TriePublication(&catalog), &entry, Pos(3), &[key.clone()], staged).await.unwrap(), Decision::Applied);
        let published = publisher.0.lock().pop().unwrap();
        assert!(published.publication().outputs.is_empty());
        let derivation = &published.derivations()[0];
        assert_eq!(derivation.trie(), name(1), "the derivation extends the trie's data object");
        let (fresh, artefact) = &derivation.artefacts()[0];
        assert!(![name(1), name(2)].contains(fresh));
        assert_eq!(artefact.metadata.as_ref(), Some(&record));
        assert_eq!(store.read_object(&ObjectKey::new(published_object_key(*fresh).unwrap()).unwrap(), ObjectRead::Whole).await.unwrap().as_ref(), b"postings");

        let mut extended = descriptor.clone();
        extended.artefacts.push(artefact.clone());
        let trie = CatalogTrie::published(&extended).unwrap();
        let slug = rtdb_types::object_keys::TableSlug::recorded("docs").unwrap();
        assert_eq!(trie.artefact_key(&slug, &record).unwrap(), ObjectKey::new(published_object_key(*fresh).unwrap()).unwrap());

        let rebuilt_over = TrieCatalog::default().with_live_tries(table.clone(), [trie], Timestamp(0)).unwrap();
        let staged = StagedDerived { file: &file, sha256: staged_file_sha256(&file).unwrap(), length: 8, record: record.clone() };
        publish_derived_file(&store, &publisher, &TriePublication(&rebuilt_over), &entry, Pos(4), &[key.clone()], staged).await.unwrap();
        assert_eq!(publisher.0.lock().pop().unwrap().retirements(), [Retirement::File(*fresh)], "a rebuild retires the file it rebuilds");
        let staged = StagedDerived { file: &file, sha256: staged_file_sha256(&file).unwrap(), length: 8, record: record.clone() };
        publish_derived_run(&store, &publisher, &TriePublication(&rebuilt_over), &entry, Pos(4), &[key.clone()], staged, Vec::new(), None).await.unwrap();
        assert!(publisher.0.lock().pop().unwrap().retirements().is_empty(), "a run is added beside the files of its definition version");

        let keyed = TrieCatalog::default();
        assert!(!any_published(&TriePublication(&keyed), &table, &[key.clone()]));
        assert!(any_published(&TriePublication(&catalog), &table, &[key]));
        std::fs::remove_file(&file).unwrap();
    }

    #[derive(Default)]
    struct PublicationRequired(MemoryStore);

    #[async_trait::async_trait]
    impl rtdb_store::ObjectStore for PublicationRequired {
        async fn head(&self, key: &ObjectKey) -> rtdb_types::store::Result<rtdb_store::StoredObject> { self.0.head(key).await }
        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> rtdb_types::store::Result<bytes::Bytes> {
            match read {
                ObjectRead::Fresh => self.read_object(key, ObjectRead::Whole).await,
                ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
                read => self.0.read_object(key, read).await,
            }
        }
        async fn get_tagged(&self, key: &ObjectKey) -> rtdb_types::store::Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
            self.0.get_tagged(key).await
        }
        async fn put_if(&self, key: &ObjectKey, bytes: bytes::Bytes, precondition: rtdb_store::Condition) -> rtdb_types::store::Result<rtdb_store::PutOutcome> { self.0.put_if(key, bytes, precondition).await }
        async fn put_file(&self, key: &ObjectKey, file: &Path) -> rtdb_types::store::Result<()> { self.0.put_file(key, file).await }
        async fn list(&self, prefix: Option<&ObjectKey>) -> rtdb_types::store::Result<Vec<rtdb_store::StoredObject>> { self.0.list(prefix).await }
        async fn delete(&self, key: &ObjectKey) -> rtdb_types::store::Result<()> { self.0.delete(key).await }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PublicationRequired {
        fn search_staging(&self) -> Option<&dyn rtdb_keys::storage::search_staging::SearchStaging> { Some(self) }
        fn reserved_reads(&self) -> &dyn ReservedReads { self }
        fn into_reserved_reads(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn ReservedReads> { self }
        async fn prefetch_sealed(&self, key: &ObjectKey, expected: &rtdb_store::ExpectedObject) -> rtdb_types::store::Result<()> { self.0.prefetch_sealed(key, expected).await }
        async fn put_unit(&self, name: &rtdb_keys::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: bytes::Bytes) -> rtdb_types::store::Result<rtdb_keys::storage::StoredUnit> { rtdb_keys::storage::raw_unit::put(self, name, bytes).await }
        async fn put_unit_file(&self, name: &rtdb_keys::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &Path) -> rtdb_types::store::Result<rtdb_keys::storage::StoredUnit> { rtdb_keys::storage::raw_unit::put_file(self, name, source).await }
    }

    impl rtdb_keys::storage::search_staging::SearchStaging for PublicationRequired {
        fn requires_search_publication(&self) -> bool { true }
    }

    impl ReservedReads for PublicationRequired {}

    #[tokio::test]
    async fn a_search_run_without_a_required_provider_publication_is_not_published() {
        let table = TableRef::new("public", "docs");
        let entry = TableEntry::new(7, table.clone()).unwrap();
        let key = TrieKey::l0(Pos(4)).unwrap();
        let descriptor = publication::File { data: object(1), metadata: object(2), trie_key: Some(key.to_string()), ..Default::default() };
        let catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), [CatalogTrie::published(&descriptor).unwrap()], Timestamp(0)).unwrap();
        let file = std::env::temp_dir().join(format!("rtdb-index-derived-unpublished-{}", std::process::id()));
        std::fs::write(&file, b"postings").unwrap();
        let store = PublicationRequired::default();
        let publisher = Recording::default();
        let staged = |kind: &str| StagedDerived { file: &file, sha256: staged_file_sha256(&file).unwrap(), length: 8,
            record: ArtefactRecord { kind: Some(kind.into()), definition_ordinal: Some(16_390), encoding: Some("body".into()), definition_version: Some(1), ..Default::default() } };

        let refused = publish_derived_run(&store, &publisher, &TriePublication(&catalog), &entry, Pos(3), &[key.clone()],
            staged(rtdb_format::search_manifest::RECORD_KIND), Vec::new(), None).await.unwrap_err();
        assert_eq!(refused.code, "rtdb.index/search-publication");
        assert!(publisher.0.lock().is_empty());
        assert_eq!(publish_derived_run(&store, &publisher, &TriePublication(&catalog), &entry, Pos(3), &[key], staged("spatial"), Vec::new(), None).await.unwrap(),
            Decision::Applied, "only search runs need a provider publication");
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn a_retirement_is_published_as_a_derived_publication_with_no_derivations() {
        let table = TableRef::new("public", "docs");
        let entry = TableEntry::new(7, table.clone()).unwrap();
        let publisher = Recording::default();
        let retirement = Retirement::Version { kind: "spatial".into(), definition: rtdb_types::object_keys::ArtefactId::new(16_390, "f3"), version: 1 };
        assert_eq!(retire_derived(&publisher, &entry, Pos(3), vec![retirement.clone()]).await.unwrap(), Decision::Applied);
        let published = publisher.0.lock().pop().unwrap();
        assert!(published.is_derived());
        assert!(published.derivations().is_empty());
        assert_eq!(published.retirements(), [retirement]);
        assert_eq!(published.publication().base, Pos(3));
        assert_eq!(published.publication().table_oid, 7, "the publication names its table by oid alone");
    }
}
