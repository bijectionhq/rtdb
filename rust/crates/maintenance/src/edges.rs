use std::sync::Arc;

use bytes::Bytes;
use rtdb_format::{
    catalog::{BlockCatalog, TableBlock, publication_digest},
    cow_tree::{PageAddress, RootRef, page_children},
    entity_directory,
    keys::TableSlug,
    log::proto::{EntityDirectoryRoot, TermDirectoryRoot},
    term_directory,
};
use rtdb_index::TrieCollection;
use rtdb_storage::{
    ObjectKey,
    reclaim::{kernel::Edge, names::ObjectCoordinate},
};
use rtdb_types::{Anomaly, Result, TableRef};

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
