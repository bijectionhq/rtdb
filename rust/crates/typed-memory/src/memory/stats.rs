//! Cut-consistent incremental table statistics for in-memory snapshot planning.
//!
//! Maintained exclusively for public, atemporal, non-expiring tables with zero
//! row-level visibility. Tracks exact live row counts, byte totals, per-column
//! and composite ordered-index key distinctness (NDV), and exact max-key fanout
//! up to `MAX_EXACT_DISTINCT_KEYS`, spilling cleanly to a 4 KiB HyperLogLog sketch
//! above the exact cap. Erased tables drop all sketches immediately so zero erased
//! key material survives in memory and statistics fail closed with `StatisticsStale`.

use std::collections::BTreeSet;

use rtdb_format::hll::Hll;
use rtdb_typed::{
    model::{ID, IndexKind, PLACE, Row, TableDef, TableName, Value},
    planning::{RelationStats, RelationStatsProbe, SnapshotStatsSource},
};
use rtdb_value::{
    labels::{ReaderScope, RowAccess, Visibility},
    unit_digest::UnitDigest,
};
use sha2::{Digest as _, Sha256};

use super::{EventOperation, Result, State, Table};

const MAX_EXACT_DISTINCT_KEYS: usize = 4_096;

#[derive(Clone)]
enum KeyTracker {
    Exact {
        counts: imbl::OrdMap<u128, u64>,
        freq_hist: imbl::OrdMap<u64, u64>,
    },
    Hll {
        sketch: Box<Hll>,
        stale_after_delete: bool,
    },
}

impl Default for KeyTracker {
    fn default() -> Self {
        Self::Exact {
            counts: imbl::OrdMap::new(),
            freq_hist: imbl::OrdMap::new(),
        }
    }
}

impl KeyTracker {
    fn insert(&mut self, key: u128) {
        match self {
            Self::Exact { counts, freq_hist } => {
                let prev = counts.get(&key).copied().unwrap_or(0);
                if prev == 0 && counts.len() >= MAX_EXACT_DISTINCT_KEYS {
                    let mut sketch = Hll::default();
                    for &existing in counts.keys() {
                        sketch.insert_hash(hll_hash(existing));
                    }
                    sketch.insert_hash(hll_hash(key));
                    *self = Self::Hll {
                        sketch: Box::new(sketch),
                        stale_after_delete: false,
                    };
                    return;
                }
                if prev > 0 {
                    decrement_hist(freq_hist, prev);
                }
                let next = prev.saturating_add(1);
                counts.insert(key, next);
                increment_hist(freq_hist, next);
            }
            Self::Hll { sketch, .. } => {
                sketch.insert_hash(hll_hash(key));
            }
        }
    }

    fn remove(&mut self, key: u128) {
        match self {
            Self::Exact { counts, freq_hist } => {
                let Some(prev) = counts.get(&key).copied() else {
                    return;
                };
                decrement_hist(freq_hist, prev);
                if prev <= 1 {
                    counts.remove(&key);
                } else {
                    let next = prev - 1;
                    counts.insert(key, next);
                    increment_hist(freq_hist, next);
                }
            }
            Self::Hll { stale_after_delete, .. } => {
                *stale_after_delete = true;
            }
        }
    }

    /// About how many keys the tracker holds. An estimate stays between one and `live_rows`, as each live row has one key.
    fn distinct_keys(&self, live_rows: u64) -> Option<u64> {
        match self {
            Self::Exact { counts, .. } => Some(counts.len() as u64),
            Self::Hll { sketch, stale_after_delete } => {
                if *stale_after_delete {
                    None
                } else {
                    let est = sketch.estimate().round();
                    if !est.is_finite() || est < 0.0 {
                        None
                    } else {
                        Some((est as u64).max(1).min(live_rows))
                    }
                }
            }
        }
    }

    fn max_key_fanout(&self) -> Option<u64> {
        match self {
            Self::Exact { freq_hist, .. } => freq_hist.iter().next_back().map(|(&freq, _)| freq),
            Self::Hll { .. } => None,
        }
    }
}

fn hll_hash(key: u128) -> i32 {
    ((key >> 96) as u32) as i32
}

fn increment_hist(hist: &mut imbl::OrdMap<u64, u64>, freq: u64) {
    let next = hist.get(&freq).copied().unwrap_or(0).saturating_add(1);
    hist.insert(freq, next);
}

fn decrement_hist(hist: &mut imbl::OrdMap<u64, u64>, freq: u64) {
    let Some(cur) = hist.get(&freq).copied() else {
        return;
    };
    if cur <= 1 {
        hist.remove(&freq);
    } else {
        hist.insert(freq, cur - 1);
    }
}

#[derive(Clone, Default)]
pub(super) struct TableStats {
    pub(super) live_rows: u64,
    pub(super) live_row_bytes: u64,
    pub(super) sketches_dropped: bool,
    columns: imbl::OrdMap<String, KeyTracker>,
    composite_keys: imbl::OrdMap<Vec<String>, KeyTracker>,
}

impl TableStats {
    pub(super) fn is_eligible(def: &TableDef, visibility: &Option<Visibility>) -> bool {
        !def.valid_time() && !def.expires && visibility.is_none()
    }

    pub(super) fn mark_erased(&mut self) {
        self.live_rows = 0;
        self.live_row_bytes = 0;
        self.sketches_dropped = true;
        self.columns = imbl::OrdMap::new();
        self.composite_keys = imbl::OrdMap::new();
    }

    pub(super) fn clear_untracked(&mut self) {
        self.live_rows = 0;
        self.live_row_bytes = 0;
        self.sketches_dropped = false;
        self.columns = imbl::OrdMap::new();
        self.composite_keys = imbl::OrdMap::new();
    }

    pub(super) fn rebuild(table: &Table, erased: &BTreeSet<UnitDigest>) -> Self {
        if !Self::is_eligible(&table.def.def, &table.visibility) {
            return Self::default();
        }
        let mut stats = Self::default();
        if table.stats.sketches_dropped {
            stats.mark_erased();
            return stats;
        }
        for events in table.rows.values() {
            if events.iter().any(|event| matches!(event.operation, EventOperation::Erased) || event.erased(erased)) {
                stats.mark_erased();
                return stats;
            }
            for (row, _) in table.visible(events, |event| event.erased(erased)) {
                stats.insert_row(&table.def.def, &row);
            }
        }
        stats
    }

    pub(super) fn insert_row(&mut self, def: &TableDef, row: &Row) {
        if self.sketches_dropped {
            return;
        }
        self.live_rows = self.live_rows.saturating_add(1);
        self.live_row_bytes = self.live_row_bytes.saturating_add(row.held_bytes() as u64);
        let place_key = hash_tagged_bytes(0x11, &row.place);
        self.columns.entry(PLACE.to_owned()).or_default().insert(place_key);
        for (name, value) in &row.columns {
            if let Some(key) = hash_scalar_value(value) {
                self.columns.entry(name.clone()).or_default().insert(key);
            }
        }
        for prefix in unique_composite_prefixes(def) {
            if let Some(key) = hash_composite_key(row, prefix) {
                self.composite_keys.entry(prefix.to_vec()).or_default().insert(key);
            }
        }
    }

    pub(super) fn remove_row(&mut self, def: &TableDef, row: &Row) {
        if self.sketches_dropped {
            return;
        }
        self.live_rows = self.live_rows.saturating_sub(1);
        self.live_row_bytes = self.live_row_bytes.saturating_sub(row.held_bytes() as u64);
        let place_key = hash_tagged_bytes(0x11, &row.place);
        if let Some(tracker) = self.columns.get_mut(PLACE) {
            tracker.remove(place_key);
        }
        for (name, value) in &row.columns {
            if let Some(key) = hash_scalar_value(value)
                && let Some(tracker) = self.columns.get_mut(name)
            {
                tracker.remove(key);
            }
        }
        for prefix in unique_composite_prefixes(def) {
            if let Some(key) = hash_composite_key(row, prefix)
                && let Some(tracker) = self.composite_keys.get_mut(prefix)
            {
                tracker.remove(key);
            }
        }
    }

    pub(super) fn encode_full_snapshot(&self, out: &mut Vec<u8>) -> Result<()> {
        if self.sketches_dropped {
            snapshot_write!(out, 0u8);
            return Ok(());
        }
        let empty_columns: Vec<&String> = self.columns.iter()
            .filter(|(_, tracker)| matches!(tracker, KeyTracker::Exact { counts, .. } if counts.is_empty()))
            .map(|(name, _)| name)
            .collect();
        let hll_columns: Vec<(&String, &[u8], bool)> = self.columns.iter()
            .filter_map(|(name, tracker)| match tracker {
                KeyTracker::Hll { sketch, stale_after_delete } => Some((name, sketch.as_bytes(), *stale_after_delete)),
                KeyTracker::Exact { .. } => None,
            })
            .collect();
        let empty_composites: Vec<&Vec<String>> = self.composite_keys.iter()
            .filter(|(_, tracker)| matches!(tracker, KeyTracker::Exact { counts, .. } if counts.is_empty()))
            .map(|(cols, _)| cols)
            .collect();
        let hll_composites: Vec<(&Vec<String>, &[u8], bool)> = self.composite_keys.iter()
            .filter_map(|(cols, tracker)| match tracker {
                KeyTracker::Hll { sketch, stale_after_delete } => Some((cols, sketch.as_bytes(), *stale_after_delete)),
                KeyTracker::Exact { .. } => None,
            })
            .collect();
        snapshot_write!(out, (1u8, empty_columns, hll_columns, empty_composites, hll_composites));
        Ok(())
    }

    pub(super) fn decode_full_snapshot(input: &mut &[u8], table: &Table) -> Result<Self> {
        let tag: u8 = snapshot_read!(input);
        match tag {
            0 => {
                let mut stats = Self::default();
                stats.mark_erased();
                Ok(stats)
            }
            1 => {
                let (empty_columns, hll_columns, empty_composites, hll_composites): (
                    Vec<String>,
                    Vec<(String, Vec<u8>, bool)>,
                    Vec<Vec<String>>,
                    Vec<(Vec<String>, Vec<u8>, bool)>,
                ) = snapshot_read!(input);
                let mut stats = Self::rebuild(table, &BTreeSet::new());
                if Self::is_eligible(&table.def.def, &table.visibility) && !stats.sketches_dropped {
                    for name in empty_columns {
                        stats.columns.entry(name).or_default();
                    }
                    for (name, bytes, stale_after_delete) in hll_columns {
                        let sketch = Hll::from_bytes(bytes).map_err(|_| super::snapshot::invalid())?;
                        stats.columns.insert(name, KeyTracker::Hll { sketch: Box::new(sketch), stale_after_delete });
                    }
                    for cols in empty_composites {
                        stats.composite_keys.entry(cols).or_default();
                    }
                    for (cols, bytes, stale_after_delete) in hll_composites {
                        let sketch = Hll::from_bytes(bytes).map_err(|_| super::snapshot::invalid())?;
                        stats.composite_keys.insert(cols, KeyTracker::Hll { sketch: Box::new(sketch), stale_after_delete });
                    }
                }
                Ok(stats)
            }
            _ => Err(super::snapshot::invalid()),
        }
    }
}

fn unique_composite_prefixes(def: &TableDef) -> Vec<&[String]> {
    let mut prefixes: Vec<&[String]> = Vec::new();
    for index in &def.indexes {
        if let IndexKind::Ordered { columns } = &index.kind
            && columns.len() >= 2
        {
            for len in 2..=columns.len() {
                prefixes.push(&columns[..len]);
            }
        }
    }
    prefixes.sort_unstable();
    prefixes.dedup();
    prefixes
}

fn finish_u128(hasher: Sha256) -> u128 {
    let digest = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    u128::from_be_bytes(bytes)
}

fn hash_tagged_bytes(tag: u8, bytes: &[u8]) -> u128 {
    let mut hasher = Sha256::new();
    hasher.update(b"rtdb.memstats/v1\0");
    hasher.update([tag]);
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    finish_u128(hasher)
}

fn feed_scalar_value(hasher: &mut Sha256, value: &Value) -> bool {
    match value {
        Value::Null
        | Value::Vector(_)
        | Value::Point { .. }
        | Value::List(_)
        | Value::Struct(_)
        | Value::Geometry(_) => false,
        Value::Bool(b) => {
            hasher.update([0x01, u8::from(*b)]);
            true
        }
        Value::Int64(n) => {
            hasher.update([0x02]);
            hasher.update(n.to_be_bytes());
            true
        }
        Value::Float64(f) => {
            let canonical = if f.0.is_nan() {
                f64::NAN.to_bits()
            } else if f.0 == 0.0 {
                0.0f64.to_bits()
            } else {
                f.0.to_bits()
            };
            hasher.update([0x03]);
            hasher.update(canonical.to_be_bytes());
            true
        }
        Value::Utf8(text) => {
            hasher.update([0x04]);
            hasher.update((text.len() as u64).to_be_bytes());
            hasher.update(text.as_bytes());
            true
        }
        Value::Binary(bytes) => {
            hasher.update([0x05]);
            hasher.update((bytes.len() as u64).to_be_bytes());
            hasher.update(bytes);
            true
        }
        Value::Timestamp(micros) => {
            hasher.update([0x06]);
            hasher.update(micros.to_be_bytes());
            true
        }
        Value::Id(bytes) => {
            hasher.update([0x07]);
            hasher.update((bytes.len() as u64).to_be_bytes());
            hasher.update(bytes);
            true
        }
        Value::Decimal { scale, unscaled } => {
            let mut s = *scale;
            let mut u = *unscaled;
            if u == 0 {
                s = 0;
            } else {
                while s > 0 && u % 10 == 0 {
                    u /= 10;
                    s -= 1;
                }
            }
            hasher.update([0x08, s]);
            hasher.update(u.to_be_bytes());
            true
        }
    }
}

fn hash_scalar_value(value: &Value) -> Option<u128> {
    let mut hasher = Sha256::new();
    hasher.update(b"rtdb.memstats/v1\0");
    if feed_scalar_value(&mut hasher, value) {
        Some(finish_u128(hasher))
    } else {
        None
    }
}

fn hash_composite_key(row: &Row, columns: &[String]) -> Option<u128> {
    let mut hasher = Sha256::new();
    hasher.update(b"rtdb.memstats/composite/v1\0");
    for column in columns {
        if column == ID {
            hasher.update([0x10]);
            hasher.update((row.id.len() as u64).to_be_bytes());
            hasher.update(&row.id);
        } else if column == PLACE {
            hasher.update([0x11]);
            hasher.update((row.place.len() as u64).to_be_bytes());
            hasher.update(&row.place);
        } else {
            let value = row.columns.get(column)?;
            if !feed_scalar_value(&mut hasher, value) {
                return None;
            }
        }
    }
    Some(finish_u128(hasher))
}

pub(super) struct MemorySnapshotStats<'a> {
    pub(super) cut: u64,
    pub(super) state: &'a State,
    pub(super) scope: &'a ReaderScope,
    pub(super) erased: &'a BTreeSet<UnitDigest>,
}

impl SnapshotStatsSource for MemorySnapshotStats<'_> {
    fn snapshot_cut(&self) -> u64 {
        self.cut
    }

    fn relation_stats(&self, probe: &RelationStatsProbe<'_>, access: RowAccess<'_>) -> RelationStats {
        if access != RowAccess::All {
            return RelationStats::withheld_by_disclosure();
        }
        let Some(table) = self.state.tables.get(probe.table) else {
            return RelationStats::UNAVAILABLE;
        };
        if table.visibility.is_some()
            || self.scope.for_table(table.visibility.is_some()) != RowAccess::All
        {
            return RelationStats::withheld_by_disclosure();
        }
        if table.def.def.valid_time() || table.def.def.expires {
            return RelationStats::withheld_for_temporal_versions();
        }
        let has_active_erasure = table.stats.sketches_dropped
            || (!self.erased.is_empty() && table.erased_unit_events(self.erased).next().is_some());
        if has_active_erasure {
            return RelationStats::from_exact_snapshot(
                self.cut,
                0,
                None,
                None,
                probe.index_shape,
                None,
                None,
                true,
            );
        }

        let rows = table.stats.live_rows;
        let mean_row_bytes = (rows > 0).then(|| table.stats.live_row_bytes / rows);
        let (distinct_keys, max_key_fanout) = match probe.key_columns {
            [] => (None, None),
            [col] if col == ID => (Some(rows), (rows > 0).then_some(1)),
            [col] => {
                if rows == 0 {
                    (Some(0), None)
                } else {
                    table
                        .stats
                        .columns
                        .get(col)
                        .map_or((None, None), |tracker| (tracker.distinct_keys(rows), tracker.max_key_fanout()))
                }
            }
            cols => {
                if rows == 0 {
                    (Some(0), None)
                } else {
                    table
                        .stats
                        .composite_keys
                        .get(cols)
                        .map_or((None, None), |tracker| (tracker.distinct_keys(rows), tracker.max_key_fanout()))
                }
            }
        };
        let selectivity_bps = probe.filter_column.and_then(|filter_col| {
            let ndv = self.table_column_distinct(probe.table, filter_col, access)?;
            if ndv == 0 {
                return None;
            }
            Some((10_000u64 / ndv).clamp(1, 10_000) as u16)
        });
        RelationStats::from_exact_snapshot(
            self.cut,
            rows,
            distinct_keys,
            max_key_fanout,
            probe.index_shape,
            selectivity_bps,
            mean_row_bytes,
            false,
        )
    }

    fn table_column_distinct(
        &self,
        table_name: &TableName,
        column: &str,
        access: RowAccess<'_>,
    ) -> Option<u64> {
        if access != RowAccess::All {
            return None;
        }
        let table = self.state.tables.get(table_name)?;
        if table.visibility.is_some()
            || self.scope.for_table(table.visibility.is_some()) != RowAccess::All
            || table.def.def.valid_time()
            || table.def.def.expires
            || table.stats.sketches_dropped
        {
            return None;
        }
        if !self.erased.is_empty() && table.erased_unit_events(self.erased).next().is_some() {
            return None;
        }
        if column == ID {
            return Some(table.stats.live_rows);
        }
        if table.stats.live_rows == 0 {
            return Some(0);
        }
        table.stats.columns.get(column)?.distinct_keys(table.stats.live_rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_estimate_of_distinct_keys_is_at_most_the_live_rows() {
        let mut tracker = KeyTracker::default();
        for key in 0..5_000 {
            tracker.insert(hash_scalar_value(&Value::Int64(key)).unwrap());
        }
        assert!(matches!(tracker, KeyTracker::Hll { .. }));
        assert!((4_500..5_500).contains(&tracker.distinct_keys(u64::MAX).unwrap()));
        assert_eq!(tracker.distinct_keys(4_100), Some(4_100));
    }
}
