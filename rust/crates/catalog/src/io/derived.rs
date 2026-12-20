//! Derived files built over tries that are already published: stored under fresh object names, and recorded on their
//! tries by a derived publication through the log.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_format::trie::proto::ArtefactRecord;
use crate::{Retirement, derived_retirement, proto::publication};
use rtdb_format::table_keys::TrieKey;
use rtdb_value::object::published_object_key;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_format::catalog::entry::TableEntry;
use rtdb_layout::FIXED;
use rtdb_value::{error::{Anomaly, Result}, coord::Version};
use crate::derived::StagedDerived;

use crate::Decision;
use crate::derived::DerivedPublisher;
use crate::TrieCatalog;

/// Stores an intrinsic file for a published trie and retires the files it replaces in the same publication.
pub async fn publish_derived_file(
    store: &UnitStore, publisher: &dyn DerivedPublisher, catalog: &TrieCatalog,
    entry: &TableEntry, base: Version, key: &TrieKey, staged: StagedDerived<'_>,
) -> Result<Decision> {
    let owner = catalog.trie(&entry.table, key).ok_or_else(|| Anomaly::from_code(
        crate::errors::DERIVED_OVER_UNKNOWN_TRIE, format!("Trie {key} is not in {}'s catalog", entry.table),
    ))?;
    let retires = owner.derived_files().iter().filter(|(record, _)| {
        record.kind() == staged.record.kind() && record.artefact_id() == staged.record.artefact_id()
            && record.definition_version() == staged.record.definition_version()
    }).map(|(_, object)| Retirement::File(object.name)).collect();
    let name = store.object_allocator()?.allocate()?.history_name();
    let key = ObjectKey::new(published_object_key(name)?)?;
    if rtdb_effects::buggify!("catalog::delay_derived_upload") {
        rtdb_effects::yield_now().await;
    }
    let stored = store.put_unit_file(&UnitName::new(key)?, &FIXED, staged.file).await?;
    let file = publication::DerivedFile {
        object: Some(publication::PhysicalObject {
            sealed: crate::sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name.into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), version: None,
        }),
        metadata: Some(ArtefactRecord { published_version: None, ..staged.record }),
        // The writer that appends the publication marks it with the ledgers the job was planned under.
        planned: None,
    };
    let record = derived_retirement(entry.oid, base, retires, vec![(owner.data.name, vec![file])])?;
    if rtdb_effects::buggify!("catalog::race_derived_publication") {
        rtdb_effects::yield_now().await;
    }
    publisher.publish_derived(record).await
}

/// Publishes the retirement of every derived file each of `retirements` names from the live tries of `table`, planned
/// against the catalog at `base`: a definition version that has left force, or single files.
/// The dropped files' objects are reachable from the catalog no longer, so garbage collection reclaims them.
pub async fn retire_derived(publisher: &dyn DerivedPublisher, table: &TableEntry, base: Version, retirements: Vec<Retirement>)
    -> Result<Decision>
{
    if rtdb_effects::buggify!("catalog::race_derived_retirement") {
        rtdb_effects::yield_now().await;
    }
    publisher.publish_derived(derived_retirement(table.oid, base, retirements, Vec::new())?).await
}

#[cfg(test)]
mod tests {

    use rtdb_unit_store::artefact_io::staged_file_sha256;
    use rtdb_store::ObjectRead;
    use parking_lot::Mutex;
    use crate::PublishRecord;
    use rtdb_value::object::PhysicalObjectName;
    use rtdb_value::{id::TableRef, object::ObjectName};

    use super::*;
    use crate::{CatalogTrie, TrieCatalog};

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
        let key = TrieKey::l0(Version(4)).unwrap();
        let descriptor = publication::File { data: object(1), metadata: object(2), trie_key: Some(key.to_string()), ..Default::default() };
        let catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), [CatalogTrie::published(&descriptor).unwrap()]).unwrap();
        let file = std::env::temp_dir().join(format!("rtdb-index-derived-{}", std::process::id()));
        std::fs::write(&file, b"postings").unwrap();
        let store = rtdb_unit_store::memory::writer();
        let publisher = Recording::default();
        let record = ArtefactRecord { kind: Some("entity-history".into()), definition_ordinal: Some(16_390), encoding: Some("geo".into()), definition_version: Some(1), ..Default::default() };
        let staged = StagedDerived { file: &file, sha256: staged_file_sha256(&file).unwrap(),
            length: file.metadata().unwrap().len(), record: record.clone() };
        assert_eq!(staged.length, 8);

        assert_eq!(publish_derived_file(store.as_ref(), &publisher, &catalog, &entry, Version(3), &key, staged).await.unwrap(), Decision::Applied);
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
        let [(recorded, object)] = trie.derived_files() else { panic!("one derived file") };
        assert_eq!(recorded, &record);
        assert_eq!(object.key, ObjectKey::new(published_object_key(*fresh).unwrap()).unwrap());

        let rebuilt_over = TrieCatalog::default().with_live_tries(table.clone(), [trie]).unwrap();
        let staged = StagedDerived { file: &file, sha256: staged_file_sha256(&file).unwrap(), length: 8, record: record.clone() };
        publish_derived_file(store.as_ref(), &publisher, &rebuilt_over, &entry, Version(4), &key, staged).await.unwrap();
        assert_eq!(publisher.0.lock().pop().unwrap().retirements(), [Retirement::File(*fresh)], "a rebuild retires the file it rebuilds");
        std::fs::remove_file(&file).unwrap();
    }

    #[tokio::test]
    async fn a_retirement_is_published_as_a_derived_publication_with_no_derivations() {
        let table = TableRef::new("public", "docs");
        let entry = TableEntry::new(7, table.clone()).unwrap();
        let publisher = Recording::default();
        let retirement = Retirement::Version { kind: "entity-history".into(), definition: rtdb_format::table_keys::ArtefactId::new(16_390, "f3"), version: 1 };
        assert_eq!(retire_derived(&publisher, &entry, Version(3), vec![retirement.clone()]).await.unwrap(), Decision::Applied);
        let published = publisher.0.lock().pop().unwrap();
        assert!(published.is_derived());
        assert!(published.derivations().is_empty());
        assert_eq!(published.retirements(), [retirement]);
        assert_eq!(published.publication().base, rtdb_value::coord::Lsn(3));
        assert_eq!(published.publication().table_oid, 7, "the publication names its table by oid alone");
    }
}
