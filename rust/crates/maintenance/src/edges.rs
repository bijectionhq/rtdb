use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_format::{
    catalog::{BlockCatalog, TableBlock, publication_digest},
    cow_tree::{PageAddress, RootRef, page_children},
    entity_directory,
    keys::{PhysicalObjectName, TableSlug},
    log::proto::{EntityDirectoryRoot, TermDirectoryRoot, publication},
    term_directory,
};
use rtdb_index::TrieCollection;
use rtdb_storage::{
    ObjectKey,
    reclaim::{
        kernel::{Digest, Edge},
        names::ObjectCoordinate,
    },
};
use rtdb_types::{
    Anomaly, Result, TableRef,
    kernel::{Incarnation, ObjectName},
};

/// The metadata root and its data and artefact children in a confirmed trie descriptor.
#[derive(Debug, Eq, PartialEq)]
pub struct TriePublicationEdges {
    pub metadata: Edge,
    pub children: Vec<Edge>,
}

/// Decodes a trie descriptor against the hash retained by its applied catalog.
/// The caller supplies the hash from the captured catalog of the same residence.
pub fn trie_publication_edges(
    file: &publication::File,
    recorded: Digest,
) -> Result<TriePublicationEdges> {
    if file.descriptor_digest() != recorded {
        return Err(unknown_trie(
            "The trie descriptor differs from the applied catalog",
        ));
    }
    let metadata = physical_edge(file.metadata.as_ref())?;
    let data = physical_edge(file.data.as_ref())?;
    let mut children = BTreeMap::new();
    for child in std::iter::once(Ok(data)).chain(
        file.artefacts
            .iter()
            .map(|artefact| physical_edge(artefact.object.as_ref())),
    ) {
        let child = child?;
        if child.name == metadata.name {
            return Err(unknown_trie(
                "The trie metadata uses one of its child addresses",
            ));
        }
        if children
            .insert(child.name, child.digest)
            .is_some_and(|digest| digest != child.digest)
        {
            return Err(unknown_trie(
                "One trie child address has different recorded digests",
            ));
        }
    }
    Ok(TriePublicationEdges {
        metadata,
        children: children
            .into_iter()
            .map(|(name, digest)| Edge { name, digest })
            .collect(),
    })
}

fn physical_edge(record: Option<&publication::PhysicalObject>) -> Result<Edge> {
    let edge = (|| {
        let record = record?;
        let name = record.name.as_ref()?;
        let name = PhysicalObjectName::from_history_name(ObjectName {
            incarnation: Incarnation(name.incarnation.as_deref()?.try_into().ok()?),
            seq: name.sequence?,
        })?;
        let _length = record.length?;
        Some(Edge {
            name: ObjectCoordinate::Default(name).name(),
            digest: record.sha256.as_deref()?.try_into().ok()?,
        })
    })();
    edge.ok_or_else(|| unknown_trie("The trie descriptor has an invalid physical allocation"))
}

fn unknown_trie(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.maintenance/trie-publication-edges", message)
}

/// The recorded address and digest of a page in a table's directory.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DirectoryPage {
    prefix: Arc<str>,
    reference: RootRef,
}

impl DirectoryPage {
    pub fn key(&self) -> Result<ObjectKey> {
        Ok(ObjectKey::new(self.reference.object_key(&self.prefix))?)
    }

    pub fn reference(&self) -> &RootRef {
        &self.reference
    }

    /// Returns the kernel edge for a page allocated in the reclamation namespace.
    pub fn reclamation_edge(&self) -> Result<Edge> {
        let PageAddress::Allocated(name) = self.reference.address else {
            return Err(unknown(
                "The directory page has no recorded ledger allocation",
            ));
        };
        Ok(Edge {
            name: ObjectCoordinate::Default(name).name(),
            digest: self.reference.digest.0,
        })
    }

    pub fn children(&self, bytes: Bytes) -> Result<Vec<Self>> {
        Ok(page_children(bytes, &self.reference)?
            .into_iter()
            .map(|reference| Self {
                prefix: Arc::clone(&self.prefix),
                reference,
            })
            .collect())
    }
}

fn directory_roots<'a>(
    slug: &TableSlug,
    entity: impl IntoIterator<Item = &'a EntityDirectoryRoot>,
    term: impl IntoIterator<Item = &'a TermDirectoryRoot>,
) -> Result<Vec<DirectoryPage>> {
    let entity_prefix: Arc<str> = entity_directory::prefix(slug).into();
    let term_prefix: Arc<str> = term_directory::page_prefix(slug).into();
    entity
        .into_iter()
        .map(|root| {
            root.reference().map(|reference| DirectoryPage {
                prefix: Arc::clone(&entity_prefix),
                reference,
            })
        })
        .chain(term.into_iter().filter_map(|root| {
            root.page_root().transpose().map(|reference| {
                reference.map(|reference| DirectoryPage {
                    prefix: Arc::clone(&term_prefix),
                    reference,
                })
            })
        }))
        .collect()
}

/// Resolves a table block's directory roots against the authenticated checkpoint registry.
/// A missing digest or invalid record leaves this table block's directory edges unknown.
pub fn checkpoint_directory_edges(
    checkpoint: &BlockCatalog,
    table: &TableRef,
    bytes: &[u8],
) -> Result<Vec<DirectoryPage>> {
    let entry = checkpoint
        .table_entries()?
        .into_iter()
        .find(|entry| &entry.table == table)
        .ok_or_else(|| unknown("The checkpoint does not record this table"))?;
    let digest = publication_digest(bytes);
    if checkpoint.table_block_digest(entry.oid) != Some(digest.as_slice()) {
        return Err(unknown(
            "The table block does not match the checkpoint's recorded digest",
        ));
    }
    let block = TableBlock::decode(bytes)?;
    let block = block.as_proto();
    directory_roots(
        &entry.slug,
        block.entity_directory.as_ref(),
        &block.term_directories,
    )
}

/// Resolves the current and held checkpoint directories for the captured table.
pub fn held_directory_edges(
    collection: &TrieCollection,
    table: &TableRef,
) -> Result<Vec<DirectoryPage>> {
    let entry = collection
        .current()
        .table_catalog()
        .entry(table)
        .ok_or_else(|| unknown("The captured catalog does not record this table"))?;
    directory_roots(
        &entry.slug,
        collection.held_entity_directories(table),
        collection.held_term_directories(table),
    )
}

fn unknown(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.maintenance/directory-edges", message)
}

#[cfg(test)]
mod tests {
    use rtdb_format::{
        block::proto::{Block, TableBlockManifest},
        catalog::TableEntry,
        cow_tree::{PageDigest, page_key},
        keys::PhysicalObjectName,
    };

    use super::*;

    #[test]
    fn edges_authenticate_exact_addresses_from_a_trie_publication() {
        use rtdb_storage::reclaim::allocate::StoredAllocation;

        let base: PhysicalObjectName = "~objects/00000000000040008000000000000001/00"
            .parse()
            .unwrap();
        let allocation = |sequence, digest| StoredAllocation {
            name: PhysicalObjectName { sequence, ..base },
            length: 10,
            digest,
            revision: 1,
            publication: None,
        };
        let data = allocation(0, [1; 32]);
        let metadata = allocation(1, [1; 32]);
        let derived = allocation(2, [2; 32]);
        let file = publication::File {
            data: Some(data.publication_object()),
            metadata: Some(metadata.publication_object()),
            artefacts: vec![publication::DerivedFile {
                object: Some(derived.publication_object()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let exact = |allocation: &StoredAllocation| Edge {
            name: ObjectCoordinate::Default(allocation.name).name(),
            digest: allocation.digest,
        };
        let recorded = file.descriptor_digest();
        assert_eq!(
            trie_publication_edges(&file, recorded).unwrap(),
            TriePublicationEdges {
                metadata: exact(&metadata),
                children: vec![exact(&data), exact(&derived)],
            }
        );
        let mut corrupt = file.clone();
        corrupt.data.as_mut().unwrap().length = Some(11);
        assert!(trie_publication_edges(&corrupt, recorded).is_err());
        corrupt.artefacts[0].object = Some(allocation(0, [3; 32]).publication_object());
        assert!(trie_publication_edges(&corrupt, corrupt.descriptor_digest()).is_err());
    }

    #[test]
    fn edges_decode_both_directory_types_and_allow_empty_term_roots() {
        let root = RootRef::legacy(PageDigest([1; 32]), 64, 0, Vec::new());
        let entity = EntityDirectoryRoot {
            root: Some(root.encode()),
            through_block: Some(0),
            source_rows: Some(1),
            allocation: Some(vec![1; 16]),
            writer_fence: Some(0),
            erase_frontier_digest: Some(vec![2; 32]),
            ..Default::default()
        };
        let term_page = RootRef {
            digest: PageDigest([3; 32]),
            summary: 1.0f64.to_be_bytes().into(),
            ..root.clone()
        };
        let term = TermDirectoryRoot {
            definition_id: Some("search".into()),
            definition_version: Some(1),
            root: Some(term_page.encode()),
            runs: Some(1),
            ..Default::default()
        };
        let empty = TermDirectoryRoot {
            root: Some(Vec::new()),
            ..term.clone()
        };
        let slug = TableSlug::recorded("public$docs").unwrap();
        let edges = directory_roots(&slug, [&entity], [&term, &empty]).unwrap();
        assert_eq!(
            edges
                .iter()
                .map(|page| (page.key().unwrap().to_string(), &page.reference))
                .collect::<Vec<_>>(),
            [
                (
                    page_key(&entity_directory::prefix(&slug), root.digest),
                    &root
                ),
                (
                    page_key(&term_directory::page_prefix(&slug), term_page.digest),
                    &term_page
                ),
            ]
        );
    }

    #[test]
    fn edges_preserve_the_allocated_address_separately_from_the_page_digest() {
        let name: PhysicalObjectName = "~objects/00000000000040008000000000000001/00"
            .parse()
            .unwrap();
        let reference = RootRef {
            address: PageAddress::Allocated(name),
            ..RootRef::legacy(PageDigest([3; 32]), 64, 0, Vec::new())
        };
        let root = EntityDirectoryRoot {
            root: Some(reference.encode()),
            through_block: Some(0),
            source_rows: Some(1),
            allocation: Some(vec![1; 16]),
            writer_fence: Some(0),
            erase_frontier_digest: Some(vec![2; 32]),
            ..Default::default()
        };
        let slug = TableSlug::recorded("public$docs").unwrap();
        let pages = directory_roots(&slug, [&root], []).unwrap();
        assert_eq!(pages[0].key().unwrap().as_str(), name.to_string());
        assert_eq!(
            pages[0].reclamation_edge().unwrap(),
            Edge {
                name: ObjectCoordinate::Default(name).name(),
                digest: [3; 32],
            },
        );
        let legacy = DirectoryPage {
            prefix: pages[0].prefix.clone(),
            reference: RootRef::legacy(reference.digest, reference.length, 0, Vec::new()),
        };
        assert!(legacy.reclamation_edge().is_err());
    }

    #[test]
    fn edges_refuse_an_entire_directory_set_if_one_root_is_malformed() {
        let broken = TermDirectoryRoot {
            definition_id: Some("search".into()),
            definition_version: Some(1),
            root: Some(vec![1]),
            runs: Some(1),
            ..Default::default()
        };
        let slug = TableSlug::recorded("public$docs").unwrap();
        assert!(directory_roots(&slug, [], [&broken]).is_err());
    }

    #[test]
    fn edges_preserve_current_and_held_directory_allocations_with_equal_digests() {
        use rtdb_format::{keys::TrieKey, log::proto::EntityDirectoryChange};
        use rtdb_index::{CatalogTrie, PartitionState, PartitionValue, TableCatalog, TrieCatalog};
        use rtdb_types::{BlockIndex, Timestamp};

        let table = TableRef::new("public", "docs");
        let entry = TableEntry::new(1, table.clone()).unwrap();
        let first: PhysicalObjectName = "~objects/00000000000040008000000000000001/00"
            .parse()
            .unwrap();
        let second = PhysicalObjectName {
            sequence: 1,
            ..first
        };
        let digest = PageDigest([7; 32]);
        let directory = |name, block| EntityDirectoryRoot {
            root: Some(
                RootRef {
                    address: PageAddress::Allocated(name),
                    ..RootRef::legacy(digest, 64, 0, Vec::new())
                }
                .encode(),
            ),
            through_block: Some(block),
            source_rows: Some(1),
            has_erases: Some(false),
            allocation: Some(vec![block as u8; 16]),
            writer_fence: Some(1),
            erase_frontier_digest: Some(vec![0; 32]),
            ..Default::default()
        };
        let trie = |block| TrieKey::l0(BlockIndex(block)).unwrap();
        let tries = TrieCatalog::new(4)
            .unwrap()
            .with_tries(
                table.clone(),
                [CatalogTrie::notification(trie(0), 10, None).unwrap()],
                Timestamp(0),
            )
            .unwrap();
        let older = directory(first, 0);
        let block = TableBlock::from_parts(
            Default::default(),
            &Default::default(),
            1,
            tries.partitions(&table).unwrap(),
        )
        .unwrap()
        .with_entity_directory(Some(older.clone()), Vec::new());
        let bytes = block.encode();
        let checkpoint = BlockCatalog::from_proto(Block {
            block_index: Some(0),
            term_id: Some(0),
            boundary_replica_msg_id: Some(-1),
            latest_processed_msg_id: Some(-1),
            tables: vec![entry.to_proto()],
            table_block_manifest: Some(TableBlockManifest {
                sha256_by_oid: [(entry.oid, publication_digest(&bytes).to_vec())].into(),
            }),
            ..Default::default()
        })
        .unwrap();
        let table_blocks = BTreeMap::from([(table.clone(), block)]);
        let partition = PartitionState::new(
            PartitionValue::loaded(
                TrieCatalog::load(&table_blocks, 4, Timestamp(0)).unwrap(),
                TableCatalog::load(Some(checkpoint.clone()), &table_blocks).unwrap(),
                Default::default(),
            )
            .unwrap(),
        );
        partition
            .add_tries(
                &BTreeMap::from([(
                    table.clone(),
                    vec![CatalogTrie::notification(trie(1), 10, None).unwrap()],
                )]),
                Timestamp(1),
            )
            .unwrap();
        let changed = EntityDirectoryChange {
            root: Some(directory(second, 1)),
            replaces_root: older.root,
        }
        .to_artefact()
        .unwrap();
        partition.add_artefacts_at(&table, vec![(trie(1), changed)], Timestamp(1));

        let edge = |name| Edge {
            name: ObjectCoordinate::Default(name).name(),
            digest: digest.0,
        };
        let checkpoint_pages = checkpoint_directory_edges(&checkpoint, &table, &bytes).unwrap();
        assert_eq!(checkpoint_pages.len(), 1);
        assert_eq!(checkpoint_pages[0].reclamation_edge().unwrap(), edge(first));
        let held = held_directory_edges(&partition.trie_collection(), &table)
            .unwrap()
            .into_iter()
            .map(|page| page.reclamation_edge().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(held.len(), 2);
        assert!(held.contains(&edge(first)));
        assert!(held.contains(&edge(second)));
    }

    #[test]
    fn edges_refuse_table_bytes_from_a_different_checkpoint() {
        let table = TableRef::new("public", "docs");
        let entry = TableEntry::new(1, table.clone()).unwrap();
        let block = |rows| {
            TableBlock::from_parts(Default::default(), &Default::default(), rows, Vec::new())
                .unwrap()
                .encode()
        };
        let first = block(0);
        let second = block(1);
        let checkpoint = BlockCatalog::from_proto(Block {
            block_index: Some(0),
            term_id: Some(0),
            boundary_replica_msg_id: Some(-1),
            latest_processed_msg_id: Some(-1),
            tables: vec![entry.to_proto()],
            table_block_manifest: Some(TableBlockManifest {
                sha256_by_oid: [(entry.oid, publication_digest(&first).to_vec())].into(),
            }),
            ..Default::default()
        })
        .unwrap();
        assert!(
            checkpoint_directory_edges(&checkpoint, &table, &first)
                .unwrap()
                .is_empty()
        );
        assert!(checkpoint_directory_edges(&checkpoint, &table, &second).is_err());
    }
}
