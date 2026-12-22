//! Time-range and recency pruning over hierarchical cold manifests loaded through `BufferPool`.
//!
//! Present-time OLTP reads (`ColdReadWindow::Head`) skip every [`ColdManifestSummary`] whose
//! `max_recency < warm_floor` in memory with zero `BufferPool` or object-store I/O.
//! Historical reads (`FOR SYSTEM_TIME AS OF T` or `[T1, T2]`) prune summaries in memory by
//! `(min_system_from, max_system_from, min_recency, max_recency)`, load only overlapping
//! immutable `ColdManifest` objects through [`BufferPool`], apply any inherited [`ForkCap`],
//! and materialize matching [`ColdRunEntry`] runs into [`CatalogTrie`] entries for the existing
//! read and merge pipeline.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{
    CatalogTrie, ColdArchiveRoot, ColdManifestSummary, ColdRunEntry, ForkCap, load_cold_manifest,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::Version,
    error::Result,
    id::{Iid, TableRef},
    timestamp::Timestamp,
};

use crate::snapshot::Snapshot;

/// Counters tracking in-memory cold-manifest summary pruning and `BufferPool` manifest loads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColdReadStats {
    pub summaries_considered: u64,
    pub summaries_pruned: u64,
    pub manifests_loaded: u64,
    pub cold_runs_selected: u64,
}

/// System-time read window used to prune [`ColdManifestSummary`] and [`ColdRunEntry`] metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdReadWindow {
    /// Present-time OLTP read at head: skips every cold manifest whose `max_recency < warm_floor`
    /// unless an inherited [`ForkCap`] lowers the effective floor.
    Head { warm_floor: Timestamp },
    /// Historical point-in-time read (`FOR SYSTEM_TIME AS OF as_of`).
    AsOf { as_of: Timestamp },
    /// Historical inclusive range read (`FOR SYSTEM_TIME FROM from TO to`).
    Range { from: Timestamp, to: Timestamp },
}

/// Prunes `archive` in memory against `window` and per-summary inherited [`ForkCap`]s.
pub fn select_cold_manifests<'a>(
    archive: &'a ColdArchiveRoot,
    window: ColdReadWindow,
    cap_for_summary: impl Fn(&ColdManifestSummary) -> Option<ForkCap>,
    mut stats: Option<&mut ColdReadStats>,
) -> Vec<(&'a ColdManifestSummary, Option<ForkCap>)> {
    let mut selected = Vec::new();
    for summary in &archive.manifests {
        if let Some(stats) = stats.as_deref_mut() {
            stats.summaries_considered = stats.summaries_considered.saturating_add(1);
        }
        let cap = cap_for_summary(summary);
        let matches = match window {
            ColdReadWindow::Head { warm_floor } => !summary.skippable_at_head(warm_floor, cap),
            ColdReadWindow::AsOf { as_of } => summary.matches_system_time(as_of, cap),
            ColdReadWindow::Range { from, to } => summary.matches_time_range(from, to, cap),
        };
        if matches {
            selected.push((summary, cap));
        } else if let Some(stats) = stats.as_deref_mut() {
            stats.summaries_pruned = stats.summaries_pruned.saturating_add(1);
        }
    }
    selected
}

pub(super) fn entry_matches_window(entry: &ColdRunEntry, window: ColdReadWindow, cap: Option<ForkCap>) -> bool {
    match window {
        ColdReadWindow::Head { warm_floor } => {
            let effective_floor = cap.map_or(warm_floor, |cap| warm_floor.min(cap.system_time));
            entry.max_recency >= effective_floor
        }
        ColdReadWindow::AsOf { as_of } => entry.matches_time_range_with_cap(as_of, as_of, cap),
        ColdReadWindow::Range { from, to } => entry.matches_time_range_with_cap(from, to, cap),
    }
}

/// Prunes `table`'s [`ColdArchiveRoot`] in memory, loads only overlapping immutable `ColdManifest`
/// objects through `storage`, applies any inherited [`ForkCap`], and returns scan-ready [`CatalogTrie`]s.
pub async fn load_cold_tries(
    snapshot: &Snapshot,
    storage: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    table: &TableRef,
    window: ColdReadWindow,
    iid: Option<Iid>,
    stats: Option<&mut ColdReadStats>,
) -> Result<Vec<CatalogTrie>> {
    matching_cold_tries(snapshot, storage, memory, table, window, Version(0),
        |entry| Ok(iid.is_none_or(|iid| entry.matches_iid(iid))), stats).await
}

/// The cold runs of `window` that `matches` admits and that reach the version `written`: a run ending before it holds
/// nothing as new, and a manifest of such runs is not loaded.
pub(super) async fn matching_cold_tries(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, window: ColdReadWindow, written: Version, mut matches: impl FnMut(&ColdRunEntry) -> Result<bool>,
    mut stats: Option<&mut ColdReadStats>,
) -> Result<Vec<CatalogTrie>> {
    let Some(archive) = snapshot.cold_archive(table) else {
        return Ok(Vec::new());
    };
    if archive.is_empty() {
        return Ok(Vec::new());
    }
    let selected = select_cold_manifests(
        archive,
        window,
        |summary| snapshot.inherited_cold_cap(table, summary.max_through),
        stats.as_deref_mut(),
    );
    if selected.is_empty() {
        return Ok(Vec::new());
    }
    let mut tries = Vec::new();
    for (summary, _) in selected {
        if summary.max_through < written { continue; }
        let manifest = load_cold_manifest(storage, &summary.manifest_key, memory).await?;
        if manifest.summary(summary.manifest_key.clone())? != *summary {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST,
                "The loaded cold manifest disagrees with its checkpoint"));
        }
        if let Some(stats) = stats.as_deref_mut() {
            stats.manifests_loaded = stats.manifests_loaded.saturating_add(1);
        }
        for entry in &manifest.entries {
            let entry_cap = snapshot.inherited_cold_cap(table, entry.trie_key.through());
            if !entry_matches_window(entry, window, entry_cap) {
                continue;
            }
            if entry.trie_key.through() < written || !matches(entry)? {
                continue;
            }
            tries.push(cold_run_trie(snapshot, table, entry).await?);
            if let Some(stats) = stats.as_deref_mut() {
                stats.cold_runs_selected = stats.cold_runs_selected.saturating_add(1);
            }
        }
    }
    tries.sort_by(|left, right| left.key.scan_precedence().cmp(&right.key.scan_precedence()));
    Ok(tries)
}

/// The scan view of one cold run: its descriptor read through the successors the reading database follows, under the
/// run's own inherited cap, exactly as a hot file's descriptor is read. Its rows and its index sections are both read
/// through this one view.
pub async fn cold_run_trie(snapshot: &Snapshot, table: &TableRef, entry: &ColdRunEntry) -> Result<CatalogTrie> {
    let cap = snapshot.inherited_cold_cap(table, entry.trie_key.through());
    let Some(source) = &entry.source else { return entry.to_catalog_trie(cap) };
    let original = Arc::new(source.file()?);
    let file = source.read_through(snapshot.cold_successors.follow(&original).await?)?;
    file.require_held_unit_evidence(table)?;
    let mut trie = CatalogTrie::published(&file)?.with_fork_cap(cap);
    if trie.metadata_object().is_none() || trie.metadata_file_size.is_none() {
        return Err(rtdb_value::error::Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST,
            "A selected cold run requires sealed metadata identity and length"));
    }
    if file.metadata != original.metadata { trie = trie.with_followed_metadata(); }
    if let Some(first) = entry.first { trie = trie.with_first(first); }
    Ok(trie)
}

/// The cold runs a section read of `key` opens: every run of each manifest of the key's table that reaches the key's
/// generation and records the key's section ([`ColdManifestSummary::covers`]), as [`cold_run_trie`] views it. A manifest
/// that reaches the generation without the key is the caller's refusal (`index::cold_unsectioned`), never skipped here.
pub async fn cold_section_tries(
    snapshot: &Snapshot, storage: &BufferPool, memory: &Arc<MemoryBudget>, key: &rtdb_index::section::SectionKey,
) -> Result<Vec<CatalogTrie>> {
    let Some(archive) = snapshot.cold_archive(&key.table) else { return Ok(Vec::new()) };
    let mut tries = Vec::new();
    for summary in archive.manifests.iter().filter(|summary| summary.reaches(key.generation) && summary.covers(key)) {
        let manifest = load_cold_manifest(storage, &summary.manifest_key, memory).await?;
        if manifest.summary(summary.manifest_key.clone())? != *summary {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST,
                "The loaded cold manifest disagrees with its checkpoint"));
        }
        for entry in &manifest.entries {
            tries.push(cold_run_trie(snapshot, &key.table, entry).await?);
        }
    }
    Ok(tries)
}

#[cfg(test)]
mod tests {
    use rtdb_blob::key::ObjectKey;
    use rtdb_catalog::{ColdManifest, TableCatalog, TrieCatalog, publish::ForkEdge, put_cold_manifest};
    use rtdb_format::{table_keys::TrieKey, trie::TrieConfig};
    use rtdb_value::{
        calendar::CivilDate,
        coord::{Cut as Basis, Lsn, SpaceId, TimedCut, Version},
        position::TxId,
        time::{EventHeader, EventOp, EventPosition, Interval},
    };

    use super::*;
    use crate::{
        history::{BirthRoot, DbHead},
        live::LiveIndex,
        meta::HeadLimits,
    };

    fn hist_key(day: u32, through: u64) -> TrieKey {
        let date = CivilDate::from_epoch_day(19_500 + i64::from(day)).unwrap();
        TrieKey::new(2, Some(date), Vec::new(), Version(through)).unwrap()
    }

    fn cold_entry(day: u32, through: u64, min_sys: i64, max_sys: i64, min_rec: i64, max_rec: i64) -> ColdRunEntry {
        let trie_key = hist_key(day, through);
        ColdRunEntry {
            source: None,
            data_key: ObjectKey::new(format!("tables/1/data/{trie_key}.parquet")).unwrap(),
            meta_key: ObjectKey::new(format!("tables/1/meta/{trie_key}.arrow")).unwrap(),
            trie_key,
            min_system_from: Timestamp(min_sys),
            max_system_from: Timestamp(max_sys),
            min_recency: Timestamp(min_rec),
            max_recency: Timestamp(max_rec),
            byte_len: 131_072,
            meta_byte_len: Some(4_096),
            data_sha256: Some([day as u8; 32]),
            meta_sha256: Some([day.wrapping_add(1) as u8; 32]),
            first: Some(Version(through.saturating_sub(1))),
            compartment_unit: None,
            erase_settled_through: Version(0),
            iids: None,
        }
    }

    #[tokio::test]
    async fn present_time_oltp_skips_cold_manifests_with_zero_buffer_pool_loads() {
        let table = TableRef::new("public", "orders");
        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(store, 4 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(4 << 20);

        // Intentionally do NOT write the manifest objects into `store`: any BufferPool load would fail!
        let mut root = ColdArchiveRoot::default();
        for idx in 0..5u32 {
            let m = ColdManifest::new(vec![cold_entry(
                idx,
                u64::from(idx) + 1,
                i64::from(idx) * 1_000,
                i64::from(idx) * 1_000 + 500,
                i64::from(idx) * 1_000 + 100,
                i64::from(idx) * 1_000 + 900,
            )])
            .unwrap();
            let key = ObjectKey::new(format!("tables/1/cold/unwritten-{idx:04}.rcm")).unwrap();
            root.push_summary(m.summary(key).unwrap()).unwrap();
        }
        let tries = TrieCatalog::default().with_cold_archive(table.clone(), root).unwrap();
        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let snapshot = Snapshot::new(
            Arc::new(tries),
            Arc::new(tables),
            Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys(),
        );

        let mut stats = ColdReadStats::default();
        let loaded = load_cold_tries(
            &snapshot,
            &pool,
            &memory,
            &table,
            ColdReadWindow::Head { warm_floor: Timestamp(10_000) },
            None,
            Some(&mut stats),
        )
        .await
        .unwrap();
        assert!(loaded.is_empty());
        assert_eq!(stats.summaries_considered, 5);
        assert_eq!(stats.summaries_pruned, 5);
        assert_eq!(stats.manifests_loaded, 0);
        assert_eq!(stats.cold_runs_selected, 0);
    }

    #[tokio::test]
    async fn a_live_manifest_with_the_same_bounds_cannot_replace_the_selected_descriptor() {
        let table = TableRef::new("public", "orders");
        let store = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(4 << 20);
        let key = ObjectKey::new("~objects/cold/selected.rcm").unwrap();
        let entry = cold_entry(2, 20, 300, 400, 350, 450);
        let selected = ColdManifest::new(vec![entry.clone()]).unwrap().summary(key.clone()).unwrap();
        let changed = ColdRunEntry { meta_sha256: Some([9; 32]), ..entry };
        let other = ColdManifest::new(vec![changed]).unwrap();
        let live = put_cold_manifest(&store, key, &other).await.unwrap();
        assert_ne!(selected.manifest_sha256, live.manifest_sha256);
        assert_eq!(selected, rtdb_catalog::ColdManifestSummary { manifest_sha256: selected.manifest_sha256, ..live });

        let mut archive = ColdArchiveRoot::default();
        archive.push_summary(selected.clone()).unwrap();
        let snapshot = Snapshot::new(
            Arc::new(TrieCatalog::default().with_cold_archive(table.clone(), archive).unwrap()),
            Arc::new(TableCatalog::default().with_entries_for([table.clone()]).unwrap()),
            Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys(),
        );
        let pool = Arc::new(BufferPool::new(store, 4 << 20, rtdb_effects::system::monotonic()));
        let window = ColdReadWindow::AsOf { as_of: Timestamp(375) };
        let refused = load_cold_tries(&snapshot, &pool, &memory, &table, window, None, None).await.err().unwrap();
        assert_eq!(refused.code, rtdb_catalog::errors::COLD_MANIFEST);
        assert_eq!(snapshot.cold_archive(&table).unwrap().manifests.as_slice(), std::slice::from_ref(&selected));
    }

    #[tokio::test]
    async fn historical_as_of_and_range_reads_load_only_overlapping_cold_manifests() {
        let table = TableRef::new("public", "orders");
        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(4 << 20);

        let m0 = ColdManifest::new(vec![cold_entry(1, 10, 100, 200, 150, 250)]).unwrap();
        let m1 = ColdManifest::new(vec![
            cold_entry(2, 20, 300, 400, 350, 450),
            cold_entry(3, 30, 500, 600, 550, 650),
        ])
        .unwrap();
        let m2 = ColdManifest::new(vec![cold_entry(4, 40, 700, 800, 750, 850)]).unwrap();

        let k0 = ObjectKey::new("~objects/cold/m0.rcm").unwrap();
        let k1 = ObjectKey::new("~objects/cold/m1.rcm").unwrap();
        let k2 = ObjectKey::new("~objects/cold/m2.rcm").unwrap();

        // Only persist m1 and m2: m0 is absent so any spurious load of m0 fails immediately.
        let s0 = m0.summary(k0).unwrap();
        let s1 = put_cold_manifest(&store, k1, &m1).await.unwrap();
        let s2 = put_cold_manifest(&store, k2, &m2).await.unwrap();

        let mut root = ColdArchiveRoot::default();
        root.push_summary(s0).unwrap();
        root.push_summary(s1).unwrap();
        root.push_summary(s2).unwrap();

        let tries = TrieCatalog::default().with_cold_archive(table.clone(), root).unwrap();
        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let snapshot = Snapshot::new(
            Arc::new(tries),
            Arc::new(tables),
            Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys(),
        );

        // AS OF 375 overlaps only m1 and inside m1 only day 2 (through 20).
        let mut stats = ColdReadStats::default();
        let as_of = load_cold_tries(
            &snapshot,
            &pool,
            &memory,
            &table,
            ColdReadWindow::AsOf { as_of: Timestamp(375) },
            None,
            Some(&mut stats),
        )
        .await
        .unwrap();
        assert_eq!(stats.summaries_considered, 3);
        assert_eq!(stats.summaries_pruned, 2);
        assert_eq!(stats.manifests_loaded, 1);
        assert_eq!(as_of.len(), 1);
        assert_eq!(as_of[0].key.through(), Version(20));

        // Range [520, 760] overlaps m1 (day 3) and m2 (day 4), skipping m0 completely.
        let mut range_stats = ColdReadStats::default();
        let range = load_cold_tries(
            &snapshot,
            &pool,
            &memory,
            &table,
            ColdReadWindow::Range { from: Timestamp(520), to: Timestamp(760) },
            None,
            Some(&mut range_stats),
        )
        .await
        .unwrap();
        assert_eq!(range_stats.summaries_pruned, 1);
        assert_eq!(range_stats.manifests_loaded, 2);
        assert_eq!(range.len(), 2);
        assert_eq!(range[0].key.through(), Version(30));
        assert_eq!(range[1].key.through(), Version(40));

        assert!(load_cold_tries(&snapshot, &pool, &memory, &table,
            ColdReadWindow::AsOf { as_of: Timestamp(175) }, None, None).await.is_err());
        let mut wrong = snapshot.cold_archive(&table).unwrap().clone();
        for summary in &mut wrong.manifests { summary.manifest_sha256[0] ^= 1; }
        let tries = snapshot.trie_catalog().with_cold_archive(table.clone(), wrong).unwrap();
        let mismatched = snapshot.with_trie_catalog(Arc::new(tries));
        assert!(load_cold_tries(&mismatched, &pool, &memory, &table,
            ColdReadWindow::AsOf { as_of: Timestamp(375) }, None, None).await.is_err());
    }

    #[tokio::test]
    async fn zero_copy_fork_inherits_cold_archive_and_clips_cold_runs_with_fork_cap() {
        let table = TableRef::new("public", "accounts");
        let parent_id = [1u8; 16];
        let child_id = [2u8; 16];
        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(4 << 20);

        let manifest = ColdManifest::new(vec![cold_entry(1, 5, 100, 200, 150, 250)]).unwrap();
        let manifest_key = ObjectKey::new("~objects/cold/parent-m0.rcm").unwrap();
        let summary = put_cold_manifest(&store, manifest_key.clone(), &manifest).await.unwrap();
        let mut archive = ColdArchiveRoot::default();
        archive.push_summary(summary).unwrap();

        let parent_meta = DbHead::genesis(parent_id)
            .advance(TimedCut { basis: Basis::new(parent_id, 5), system_time: Timestamp(300) })
            .unwrap()
            .with_cold_archive(table.clone(), archive.clone())
            .unwrap();

        // Fork at cut (pos=3, system_time=180, valid_time=500) below parent root (pos=5, time=300).
        let edge = ForkEdge { predecessor: SpaceId([9; 32]), through: Lsn(5), frontier: Version(5), evidence: [7; 32] };
        let child_meta = DbHead::fork_child_at_root_with_valid_time(
            &parent_meta,
            parent_id,
            child_id,
            Lsn(5),
            BirthRoot { version: Version(5), time: Timestamp(300) },
            Some(TimedCut { basis: Basis::new(parent_id, 3), system_time: Timestamp(180) }),
            None,
            Some(Timestamp(500)),
            edge,
            HeadLimits::default(),
        )
        .unwrap();

        // Child zero-copy inherits the parent's ColdArchiveRoot pointing to the exact same manifest_key.
        assert_eq!(child_meta.cold_archive(&table), Some(&archive));
        assert!(child_meta.cold_manifest_keys().contains(&manifest_key));

        // Checkpoint/restore round-trip preserves the child's ColdArchiveIndex.
        let inventory = crate::catalog::roots::base_inventory();
        let restored = DbHead::restore(&child_meta.snapshots().unwrap(), &inventory).unwrap();
        assert_eq!(restored.cold_archive(&table), Some(&archive));

        let tries = TrieCatalog::default().with_cold_archive(table.clone(), archive).unwrap();
        let tables = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let snapshot = Snapshot::new(
            Arc::new(tries),
            Arc::new(tables),
            Arc::new(LiveIndex::new(None, TrieConfig::default())),
            rtdb_keys::memory::lineage_keys(),
        )
        .with_erase_history(&Arc::new(child_meta));

        // Even at child head (warm_floor=1_000 > max_recency=250), ForkCap lowers the recency bound
        // to cap.system_time=180 <= max_recency=250, so the inherited cold run is loaded and capped!
        let loaded = load_cold_tries(
            &snapshot,
            &pool,
            &memory,
            &table,
            ColdReadWindow::Head { warm_floor: Timestamp(1_000) },
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(loaded.len(), 1);
        let cold_trie = &loaded[0];
        let cap = cold_trie.fork_cap.expect("inherited cold run must carry ForkCap");
        assert_eq!(cap.system_time, Timestamp(180));
        assert_eq!(cap.position, 3);
        assert_eq!(cap.valid_time, Some(Timestamp(500)));

        // ForkCap clips inherited cold events identically to hot runs.
        let past = EventHeader {
            position: Some(EventPosition { transaction: TxId(2), ordinal: 0 }),
            iid: Iid([1; 16]),
            system_from: Timestamp(150),
            commit_position: 0,
            valid_time: Interval::from_micros(100, 900).unwrap(),
            op: EventOp::Put,
        };
        let clipped = cold_trie.clip_header(past).unwrap();
        assert_eq!(clipped.valid_time, Interval::from_micros(100, 501).unwrap());

        let after_fork = EventHeader {
            position: Some(EventPosition { transaction: TxId(4), ordinal: 0 }),
            iid: Iid([1; 16]),
            system_from: Timestamp(190),
            commit_position: 0,
            valid_time: Interval::from_micros(100, 300).unwrap(),
            op: EventOp::Put,
        };
        assert!(cold_trie.clip_header(after_fork).is_none());
    }
}
