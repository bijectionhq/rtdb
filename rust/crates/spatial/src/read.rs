use std::{ops::Range, sync::Arc};

use bytes::Bytes;
use rtdb_plan::Catalog;
use rtdb_query::QueryContext;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::{definition, postings};

const MAX_INDEXED_BYTES: u64 = 256 << 20;

pub async fn committed_native_ready(
    context: Arc<QueryContext>, table: &rtdb_types::TableRef, name: &str,
    declaration: &rtdb_index::fold_meta::RankedIndexDeclaration,
) -> Result<bool> {
    use rtdb_index::fold_meta::RankedIndexKind;

    let RankedIndexKind::Spatial { geometry_encoding } = &declaration.definition.kind else { return Ok(false); };
    let Some((geometry, partition)) = declaration.definition.columns.split_first() else { return Ok(false); };
    context.reading(async {
        let database = context.catalog.database(context.catalog.default_database())?;
        let [snapshot] = database.partitions() else { return Ok(false); };
        if snapshot.catalog_cut().is_none() || snapshot.has_overlays()
            || snapshot.iter_segments(table).any(|segment| segment.row_count() != 0)
        {
            return Ok(false);
        }
        let Some(table_entry) = snapshot.table_entry(table) else { return Ok(false); };
        let Some(definition) = definition::committed_native_definition(Arc::clone(&context), table, name).await? else {
            return Ok(false);
        };
        if i64::try_from(declaration.position).ok() != Some(definition.generation) || geometry != &definition.geometry
            || partition != definition.partition.as_slice() || geometry_encoding.as_str() != definition.encoding.name()
        {
            return Ok(false);
        }
        let artefact = definition.artefact();
        let count = snapshot.trie_catalog().iter_tries(table).count();
        let _inventory = context.memory.reserve(4096usize.saturating_add(count.saturating_mul(128)))?;
        let mut found = false;
        let mut bytes_read = 0;
        for trie in snapshot.trie_entries(table) {
            let Some(record) = trie.artefact(&artefact.kind, &artefact.id, artefact.version) else { return Ok(false); };
            let Ok(root) = postings::Root::from_record(record) else { return Ok(false); };
            let size = root.range().end;
            if record.scope() != rtdb_format::log::proto::ArtefactScope::Trie || !record.pack_members.is_empty() {
                return Ok(false);
            }
            charge_bytes(&mut bytes_read, size, MAX_INDEXED_BYTES)?;
            let key = trie.artefact_key(&table_entry.slug, record)?;
            context.check_cancelled()?;
            let published = match record.published_version.as_ref().map(|version| version.physical_version()) {
                Some(None) => return Ok(false),
                published => published.flatten(),
            };
            let Some(bytes) = database.storage.get_published_exact_or(&key, usize::try_from(size).map_err(|_| postings::work_limit())?,
                published.as_ref(), &context.memory).await? else { return Ok(false); };
            let bytes = &bytes;
            postings::candidates(root, None, &[geometry::KeyRange { start: i64::MIN, end: i64::MAX }],
                &context.memory, || context.check_cancelled(), |range: Range<u64>| std::future::ready(
                    bytes.slice(range.start as usize..range.end as usize).map(Bytes::from_owner).map_err(posting_read_error),
                ), |_| Ok(())).await?;
            found = true;
        }
        Ok(found)
    }).await
}

fn charge_bytes(spent: &mut u64, size: u64, limit: u64) -> Result<()> {
    *spent = spent
        .checked_add(size)
        .filter(|bytes| *bytes <= limit)
        .ok_or_else(postings::work_limit)?;
    Ok(())
}

fn posting_read_error(error: rtdb_storage::Error) -> Anomaly {
    let expired = matches!(error, rtdb_storage::Error::ReadLeaseExpired { .. });
    let error = Anomaly::from(error);
    if expired || matches!(error.category, AnomalyCategory::Forbidden | AnomalyCategory::Busy | AnomalyCategory::Interrupted) {
        error
    } else {
        postings::corrupt(error)
    }
}
