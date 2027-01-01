//! A query can share the physical index, never the reader's budget or the interpretation of a row.

use super::*;
use rtdb_unit_store::decoded_page::{ResidentScanMetadata, ScanPublication};

/// A scan needing every page can use the same authenticated topology as an ID lookup.
/// Check the publication's total even on a hit. Dated branches still need their leaf bounds.
pub async fn read_scan_directory(
    storage: &Arc<BufferPool>, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
) -> Result<Option<OpenedPointDirectory>> {
    let Some(rows) = trie.metadata.as_ref().and_then(|metadata| metadata.row_count) else { return Ok(None); };
    if trie.metadata_object().is_none() || trie.run_index.is_none() { return Ok(None); }
    let key = trie.metadata_key();
    let Some((directory, reservation)) = read_point_directory(storage, &key, Some(trie), memory).await? else { return Ok(None); };
    let mut total = Some(0i64);
    for node in directory.nodes() {
        match node {
            PointNode::Nil | PointNode::IidBranch(_) => {}
            PointNode::RecencyBranch(_) => return Ok(None),
            PointNode::Leaf { rows, .. } => total = total.and_then(|n| n.checked_add(i64::try_from(*rows).ok()?)),
        }
    }
    if total != Some(rows) || directory.root_index().is_none() {
        let error = rtdb_format::errors::CORRUPT_TRIE_METADATA.because("The run index does not lead to every published row");
        return Err(metadata_told(storage.object_store(), &key, error));
    }
    Ok(Some(OpenedPointDirectory { directory, reservation }))
}

/// Read a rooted query index. An inspection or an erase still opens the object itself.
pub async fn read_query_metadata(
    storage: &Arc<BufferPool>, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
) -> Result<OpenedTrieMetadata> {
    let key = trie.metadata_key();
    let Some((object, length)) = trie.metadata_object().zip(trie.metadata_file_size) else {
        return read_metadata(storage, key, Some(trie), memory).await;
    };
    let limit = storage.budget().decoded_cache().max_bytes();
    let size = usize::try_from(length).unwrap_or(usize::MAX);
    if !reader_step::keyed_metadata_cacheable(limit, size) {
        return read_metadata(storage, key, Some(trie), memory).await;
    }
    let publication = ScanPublication {
        object, length, index: trie.run_index, rows: trie.metadata.as_ref().and_then(|metadata| metadata.row_count),
    };
    // A different decoded form from the byte-keyed reader. The fingerprint is only a lookup hint.
    let fp = metadata_cache_fingerprint(&object.sha256, length) ^ 0x0d0d_0d0d_0d0d_0d0d;
    if let Some(hit) = storage.get_decoded::<ResidentScanMetadata>(&key, 0, fp, |entry| {
        entry.publication == publication && entry.lease.admits(storage, &key)
    }) {
        let opened = reopen(key, &hit, memory)?;
        storage.record_decoded_hit();
        return Ok(opened);
    }
    let bytes = storage.get_sealed_exact_or(&key, &object, size, memory).await
        .map_err(|error| metadata_told(storage.object_store(), &key, error.into()))?;
    let lease = bytes.decoded_lease().cloned();
    let mut opened = decode(&key, trie, bytes, memory)
        .map_err(|error| metadata_told(storage.object_store(), &key, error))?;
    if let Some(lease) = lease
        && opened.point.as_ref().is_none_or(|point| !Arc::ptr_eq(point.directory.reservation(), &point.reservation))
    {
        let file_bytes = opened._reservation.bytes();
        let point_bytes = opened.point.as_ref().map_or(0, |point| point.reservation.bytes());
        let stored = reader_step::metadata_charge_bytes(file_bytes, size, point_bytes);
        let mut charge = stored.saturating_add(std::mem::size_of::<ResidentScanMetadata>());
        if charge <= limit {
            // Only page readers need the embedded layout. Reserve its space with the index
            // when it fits, but leave decoding and its errors to the first such reader.
            let mut embedded = None;
            if opened.point.is_none() && let Ok(Some(bound)) = opened.file.page_directory_bound() {
                let extra = bound.saturating_add(std::mem::size_of::<EmbeddedDirectory>());
                if extra <= limit - charge {
                    charge += extra;
                    embedded = Some(Arc::new(EmbeddedDirectory::new()));
                }
            }
            lease.publish(storage, &key, || {
                let entry = Arc::new(ResidentScanMetadata {
                    publication, lease: lease.clone(), file: Arc::clone(&opened.file), file_bytes,
                    point: opened.point.as_ref().map(|point| Arc::clone(&point.directory)),
                    embedded: embedded.clone(),
                });
                if storage.insert_decoded(key.clone(), 0, fp, entry, charge) { opened.embedded = embedded; }
            });
        }
    }
    Ok(opened)
}

fn decode(
    key: &ObjectKey, trie: &CatalogTrie, bytes: CacheLease, memory: &Arc<MemoryBudget>,
) -> Result<OpenedTrieMetadata> {
    let length = bytes.as_slice().len() as u64;
    // The decoder always charges this reader for the directory. As with the point cache,
    // give the retained directory its own reservation so it cannot pin the first reader.
    let opened = MetadataFile::read_with_directory_cache(
        Cursor::new(bytes), trie.run_index.as_ref().map(|index| (index, length)), memory,
        |bound| MemoryBudget::new(bound).reserve(bound).ok(),
    )?;
    require_every_row(&opened.file, Some(trie))?;
    Ok(OpenedTrieMetadata {
        key: key.clone(), length, file: Arc::new(opened.file), point: opened.point, embedded: None, _reservation: opened.reservation,
    })
}

fn reopen(key: ObjectKey, entry: &ResidentScanMetadata, memory: &Arc<MemoryBudget>) -> Result<OpenedTrieMetadata> {
    let point = match &entry.point {
        Some(directory) => Some(OpenedPointDirectory {
            directory: Arc::clone(directory), reservation: memory.reserve(directory.reservation().bytes())?,
        }),
        None => None,
    };
    Ok(OpenedTrieMetadata {
        key, length: entry.publication.length, file: Arc::clone(&entry.file), point, embedded: entry.embedded.clone(),
        _reservation: memory.reserve(entry.file_bytes)?,
    })
}
