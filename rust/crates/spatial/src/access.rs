use std::{collections::BTreeSet, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use geometry::{GeometryWork, predicates::prepared::{Preparation, PreparedGeometry}};
use rtdb_fold_persisted::inventory::TrieState;
use rtdb_query::{IndexAccess, IndexAsk, IndexSupport, Narrowing, ScanRequest};
use rtdb_value::{error::{AnomalyCategory, AnomalyKind, Result}, value::Value};

use crate::{definition, kernel, postings};

const MAX_CANDIDATES: usize = 65_536;

pub struct SpatialIndex;

#[async_trait]
impl IndexAccess for SpatialIndex {
    fn serves(&self, ask: &IndexAsk<'_>) -> IndexSupport {
        match ask {
            IndexAsk::Spatial { .. } => IndexSupport::Snapshot,
            _ => IndexSupport::Unsupported,
        }
    }

    async fn narrow<'a>(&'a self, request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
        match nominate(request, ask).await {
            Err(error) if error.category != AnomalyCategory::Interrupted => Ok(None),
            result => result,
        }
    }
}

async fn nominate<'a>(request: ScanRequest<'a>, ask: &IndexAsk<'_>) -> Result<Option<Narrowing<'a>>> {
    let IndexAsk::Spatial { column, encoding, predicate, region } = ask else { return Ok(None); };
    let table = &request.scan.table.name.table;
    if request.snapshot.iter_segments(table).any(|segment| segment.row_count() != 0) {
        return Ok(None);
    }
    let Some(entry) = request.snapshot.table_entry(table) else { return Ok(None); };
    let definitions = definition::definitions(request.database, request.read.clone(), Arc::clone(request.memory),
        request.current_time, request.cancellation).await?;
    let Some(definition) = definitions.iter().find(|definition| {
        &definition.table == table && definition.geometry == *column && definition.encoding == *encoding
    }) else { return Ok(None); };

    let _workspace = request.memory.reserve(kernel::WORK_BYTES)?;
    let Some(Value::Binary(region)) = request.constants.constant(region).await? else { return Ok(None); };
    let mut work = GeometryWork::with_limits(kernel::WORK_STEPS, kernel::WORK_BYTES);
    let region = kernel::Location::decode(&region, &mut work)?;
    if region.geometry.is_empty() { return Ok(None); }
    let region = PreparedGeometry::try_new(region.geometry, Preparation::Topology, &mut work)
        .map_err(|(_, error)| kernel::geometry_error(error))?;
    let Some(ranges) = predicate.cover(&region, &mut work)? else { return Ok(None); };
    let cancelled = || if request.cancellation.is_cancelled() { Err(postings::cancelled()) } else { Ok(()) };
    let scope = request.iid_scope();
    let mut iids = BTreeSet::new();
    let mut charge = request.memory.reserve(0)?;
    let id = definition.artefact_id();
    // Every live trie must supply postings. The primary scan resolves the nominated entities across all their versions.
    for trie in request.snapshot.trie_catalog().iter_tries(table).filter(|trie| trie.state == TrieState::Live) {
        cancelled()?;
        let Some(record) = trie.artefact(definition::KIND, &id, definition.generation) else { return Ok(None); };
        let Some((stats, size)) = record.stats.as_deref().zip(record.file_size.and_then(|size| u64::try_from(size).ok())) else {
            return Ok(None);
        };
        let key = trie.artefact_key(&entry.slug, record)?;
        let root = postings::Root::decode(stats, size)?;
        postings::candidates(root, None, &ranges, request.memory, cancelled, |range| {
            let key = &key;
            async move {
                let bytes = request.storage.scan_range_with_length(key, size, range, request.memory).await?;
                Ok(Bytes::from_owner(bytes))
            }
        }, |iid| {
            if scope.is_some_and(|scope| !scope.contains(&iid)) || iids.contains(&iid) { return Ok(()); }
            if iids.len() == MAX_CANDIDATES {
                return Err(postings::work_limit().with_kind(AnomalyKind::ResourceExhausted));
            }
            Arc::get_mut(&mut charge).expect("spatial nomination owns its reservation").grow_to((iids.len() + 1) * 64)?;
            iids.insert(iid);
            Ok(())
        }).await?;
    }
    Narrowing::from_iids(iids, request.memory).map(Some)
}
