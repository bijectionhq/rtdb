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
use {rtdb_domain::scope::{ScopeFilter, RowAccess, ScopeTagColumn}, rtdb_value::key_id::KeyId};
use sha2::{Digest as _, Sha256};

use super::{EventList, EventOperation, Result, State, Table};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stats_step;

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
                let prev = count_of(counts, &key);
                if stats_step::spills(prev, counts.len(), MAX_EXACT_DISTINCT_KEYS) {
                    *self = Self::sketched(counts.keys().copied().chain([key]));
                    return;
                }
                // A new key has no count, and no frequency of zero is kept.
                decrement_hist(freq_hist, prev);
                let next = stats_step::added(prev, 1);
                counts.insert(key, next);
                increment_hist(freq_hist, next);
            }
            Self::Hll { sketch, .. } => {
                sketch.insert_hash(hll_hash(key));
            }
        }
    }

    /// The sketch that takes the place of keys counted one by one.
    fn sketched(keys: impl Iterator<Item = u128>) -> Self {
        let mut sketch = Hll::default();
        keys.for_each(|key| sketch.insert_hash(hll_hash(key)));
        Self::Hll { sketch: Box::new(sketch), stale_after_delete: false }
    }

    fn remove(&mut self, key: u128) {
        match self {
            Self::Exact { counts, freq_hist } => {
                let Some(prev) = counts.get(&key).copied() else {
                    return;
                };
                decrement_hist(freq_hist, prev);
                match stats_step::left_after(prev) {
                    None => { counts.remove(&key); }
                    Some(next) => {
                        counts.insert(key, next);
                        increment_hist(freq_hist, next);
                    }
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
                let estimate = sketch.estimate().round();
                let sound = estimate.is_finite() && estimate >= 0.0;
                stats_step::estimated(*stale_after_delete, sound, estimate as u64, live_rows)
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
    stats_step::sketch_word(key) as i32
}

/// How often `counts` holds `key`: not at all where it has no entry.
fn count_of<K: Ord>(counts: &imbl::OrdMap<K, u64>, key: &K) -> u64 {
    counts.get(key).map_or(0, |count| *count)
}

fn increment_hist(hist: &mut imbl::OrdMap<u64, u64>, freq: u64) {
    let next = stats_step::added(count_of(hist, &freq), 1);
    hist.insert(freq, next);
}

fn decrement_hist(hist: &mut imbl::OrdMap<u64, u64>, freq: u64) {
    let Some(cur) = hist.get(&freq).copied() else {
        return;
    };
    match stats_step::left_after(cur) {
        None => hist.remove(&freq),
        Some(left) => hist.insert(freq, left),
    };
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
    pub(super) fn is_eligible(def: &TableDef, visibility: &Option<ScopeTagColumn>) -> bool {
        stats_step::tracked(def.valid_time(), def.expires, visibility.is_some())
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

    pub(super) fn rebuild(table: &Table, erased: &BTreeSet<KeyId>) -> Self {
        if !Self::is_eligible(&table.def.def, &table.visibility) {
            return Self::default();
        }
        let mut stats = Self::default();
        if table.stats.sketches_dropped {
            stats.mark_erased();
            return stats;
        }
        for events in table.rows.values() {
            if events.iter().any(|event| erases(event, erased)) {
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
        self.live_rows = stats_step::added(self.live_rows, 1);
        self.live_row_bytes = stats_step::added(self.live_row_bytes, row.held_bytes() as u64);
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
        self.live_rows = stats_step::taken(self.live_rows, 1);
        self.live_row_bytes = stats_step::taken(self.live_row_bytes, row.held_bytes() as u64);
        forget(self.columns.get_mut(PLACE), Some(hash_tagged_bytes(0x11, &row.place)));
        for (name, value) in &row.columns {
            forget(self.columns.get_mut(name), hash_scalar_value(value));
        }
        for prefix in unique_composite_prefixes(def) {
            forget(self.composite_keys.get_mut(prefix), hash_composite_key(row, prefix));
        }
    }

    /// The distinct keys over `columns`, and the most rows of one key.
    fn key_counts(&self, columns: &[String]) -> (Option<u64>, Option<u64>) {
        match columns {
            [] => (None, None),
            [column] if column == ID => (Some(self.live_rows), stats_step::id_fanout(self.live_rows)),
            [column] => known_keys(self.columns.get(column), self.live_rows),
            columns => known_keys(self.composite_keys.get(columns), self.live_rows),
        }
    }

    /// Reads a [`StatsStep`]. `prior` are the statistics that it may start from, and `turned` the rows that changed since.
    pub(super) fn decode_step(input: &mut &[u8], prior: Option<&Self>, table: &Table, turned: &[TurnedRow]) -> Result<Self> {
        let tag: u8 = snapshot_read!(input);
        if tag == DROPPED {
            let mut stats = Self::default();
            stats.mark_erased();
            return Ok(stats);
        }
        let (columns, composite_keys): (StoredTrackers<String>, StoredTrackers<Vec<String>>) = snapshot_read!(input);
        let (mut stats, base) = match (tag, prior) {
            (COUNTED, _) => (Self::rebuild(table, &BTreeSet::new()), None),
            (TURNED, Some(prior)) => (prior.turned(table, turned), Some(prior)),
            _ => return Err(super::snapshot::invalid()),
        };
        if Self::is_eligible(&table.def.def, &table.visibility) && !stats.sketches_dropped {
            restore(&mut stats.columns, base.map(|base| &base.columns), columns)?;
            restore(&mut stats.composite_keys, base.map(|base| &base.composite_keys), composite_keys)?;
        }
        Ok(stats)
    }

    /// These statistics once each of `rows` went from what it held to what it holds. All that goes is taken first, so that no
    /// count passes through more keys than it ends with.
    fn turned(&self, table: &Table, rows: &[TurnedRow]) -> Self {
        let mut stats = self.clone();
        if stats.sketches_dropped || !Self::is_eligible(&table.def.def, &table.visibility) { return stats; }
        if rows.iter().filter_map(|(_, next)| next.as_ref()).flatten().any(|event| matches!(event.operation, EventOperation::Erased)) {
            stats.mark_erased();
            return stats;
        }
        for events in rows.iter().filter_map(|(prior, _)| prior.as_ref()) {
            for (row, _) in table.visible(events, |_| false) { stats.remove_row(&table.def.def, &row); }
        }
        for events in rows.iter().filter_map(|(_, next)| next.as_ref()) {
            for (row, _) in table.visible(events, |_| false) { stats.insert_row(&table.def.def, &row); }
        }
        stats
    }
}

/// What a row held before a commit and holds after it.
pub(super) type TurnedRow = (Option<EventList>, Option<EventList>);

/// An erase took the statistics.
const DROPPED: u8 = 0;
/// They are counted from all rows of the table.
const COUNTED: u8 = 1;
/// They follow from those of the cut before, by the rows that changed.
const TURNED: u8 = 2;

/// How a reader gets the statistics of a table: by counting rows, and by what no count of rows tells it. That is each tracker
/// without a key, and each sketch.
pub(super) struct StatsStep<'a> {
    tag: u8,
    columns: TrackerStep<'a, String>,
    composite_keys: TrackerStep<'a, Vec<String>>,
    keeps: bool,
}

/// The trackers that count no key, and each sketch by name: all its bytes, or none and the bytes that changed since the cut
/// before, and whether a deletion made it stale.
type TrackerStep<'a, K> = (Vec<&'a K>, Vec<(&'a K, &'a [u8], Vec<(u32, u8)>, bool)>);
type StoredTrackers<K> = (Vec<K>, Vec<(K, Vec<u8>, Vec<(u32, u8)>, bool)>);

impl<'a> StatsStep<'a> {
    /// `prior` are the statistics of the cut before, unless the table has been defined anew since.
    pub(super) fn between(prior: Option<&'a TableStats>, next: &'a TableStats) -> Self {
        if next.sketches_dropped {
            let keeps = prior.is_some_and(|prior| prior.sketches_dropped);
            return Self { tag: DROPPED, columns: Default::default(), composite_keys: Default::default(), keeps };
        }
        let prior = prior.filter(|prior| !prior.sketches_dropped
            && leads_to(&prior.columns, &next.columns) && leads_to(&prior.composite_keys, &next.composite_keys));
        let columns = tracker_step(prior.map(|prior| &prior.columns), &next.columns);
        let composite_keys = tracker_step(prior.map(|prior| &prior.composite_keys), &next.composite_keys);
        let told = [columns.0.len(), columns.1.len(), composite_keys.0.len(), composite_keys.1.len()];
        let keeps = prior.is_some() && told == [0; 4];
        Self { tag: if prior.is_some() { TURNED } else { COUNTED }, columns, composite_keys, keeps }
    }

    /// Whether the statistics stay as they are while no row changes.
    pub(super) fn keeps(&self) -> bool { self.keeps }

    pub(super) fn encode(&self, out: &mut impl std::io::Write) -> Result<()> {
        snapshot_write!(out, self.tag);
        if self.tag != DROPPED { snapshot_write!(out, (&self.columns, &self.composite_keys)); }
        Ok(())
    }
}

/// Whether changed rows alone can lead from `prior` to `next`. They take no tracker away, and turn no sketch back into counts.
fn leads_to<K: Ord>(prior: &imbl::OrdMap<K, KeyTracker>, next: &imbl::OrdMap<K, KeyTracker>) -> bool {
    prior.iter().all(|(name, tracker)| match (tracker, next.get(name)) {
        (_, None) | (KeyTracker::Hll { .. }, Some(KeyTracker::Exact { .. })) => false,
        (_, Some(_)) => true,
    })
}

fn tracker_step<'a, K: Ord>(
    prior: Option<&'a imbl::OrdMap<K, KeyTracker>>, next: &'a imbl::OrdMap<K, KeyTracker>,
) -> TrackerStep<'a, K> {
    let (mut uncounted, mut sketches) = (Vec::new(), Vec::new());
    for (name, tracker) in next {
        match (tracker, prior.and_then(|prior| prior.get(name))) {
            (KeyTracker::Exact { counts, .. }, None) if counts.is_empty() => uncounted.push(name),
            (KeyTracker::Exact { .. }, _) => {}
            (KeyTracker::Hll { sketch, stale_after_delete }, Some(KeyTracker::Hll { sketch: held, stale_after_delete: stale }))
                if held.as_bytes().len() == sketch.as_bytes().len() =>
            {
                let edits: Vec<_> = (0u32..).zip(held.as_bytes().iter().zip(sketch.as_bytes()))
                    .filter(|(_, (old, new))| old != new).map(|(index, (_, new))| (index, *new)).collect();
                if !edits.is_empty() || stale != stale_after_delete { sketches.push((name, Default::default(), edits, *stale_after_delete)); }
            }
            (KeyTracker::Hll { sketch, stale_after_delete }, _) => {
                sketches.push((name, sketch.as_bytes(), Vec::new(), *stale_after_delete));
            }
        }
    }
    (uncounted, sketches)
}

/// Whether an event is erased, by itself or by a unit that it depends on.
fn erases(event: &super::Event, erased: &BTreeSet<KeyId>) -> bool {
    matches!(event.operation, EventOperation::Erased) || event.erased(erased)
}

/// Takes a key from a tracker, where there are both.
fn forget(tracker: Option<&mut KeyTracker>, key: Option<u128>) {
    if let (Some(tracker), Some(key)) = (tracker, key) {
        tracker.remove(key);
    }
}

/// Gives back what no count of rows tells: the trackers without a key, and the sketches. One that `base` holds stands as it
/// was there, but for the bytes that changed.
fn restore<K: Clone + Ord>(
    trackers: &mut imbl::OrdMap<K, KeyTracker>, base: Option<&imbl::OrdMap<K, KeyTracker>>, (uncounted, sketches): StoredTrackers<K>,
) -> Result<()> {
    for (name, tracker) in base.into_iter().flatten() {
        if matches!(tracker, KeyTracker::Hll { .. }) { trackers.insert(name.clone(), tracker.clone()); }
    }
    for name in uncounted {
        trackers.entry(name).or_default();
    }
    for (name, mut bytes, edits, stale_after_delete) in sketches {
        if bytes.is_empty() {
            let Some(KeyTracker::Hll { sketch, .. }) = base.and_then(|base| base.get(&name)) else { return Err(super::snapshot::invalid()) };
            bytes = sketch.as_bytes().to_vec();
        }
        for (index, byte) in edits { *bytes.get_mut(index as usize).ok_or_else(super::snapshot::invalid)? = byte; }
        let sketch = Hll::from_bytes(bytes).map_err(|_| super::snapshot::invalid())?;
        trackers.insert(name, KeyTracker::Hll { sketch: Box::new(sketch), stale_after_delete });
    }
    Ok(())
}

fn unique_composite_prefixes(def: &TableDef) -> Vec<&[String]> {
    let mut prefixes: Vec<&[String]> = Vec::new();
    for index in &def.indexes {
        if let IndexKind::Ordered { columns } = &index.kind
            && stats_step::composite(columns.len())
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
    feed_sized(&mut hasher, tag, bytes);
    finish_u128(hasher)
}

/// Feeds the tag of a value's kind and its canonical bytes. A value that no key is made of feeds nothing.
fn feed_scalar_value(hasher: &mut Sha256, value: &Value) -> bool {
    match value {
        Value::Utf8(text) => feed_sized(hasher, 0x04, text.as_bytes()),
        Value::Binary(bytes) => feed_sized(hasher, 0x05, bytes),
        Value::Id(bytes) => feed_sized(hasher, 0x07, bytes),
        fixed => return feed_fixed_value(hasher, fixed),
    }
    true
}

fn feed_sized(hasher: &mut Sha256, tag: u8, bytes: &[u8]) {
    hasher.update([tag]);
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

/// Equal numbers of one kind feed the same bytes, however they were written.
fn feed_fixed_value(hasher: &mut Sha256, value: &Value) -> bool {
    match value {
        Value::Bool(b) => hasher.update([0x01, u8::from(*b)]),
        Value::Int64(n) => feed_tagged(hasher, &[0x02], &n.to_be_bytes()),
        Value::Float64(f) => {
            let bits = stats_step::canonical_float(f.0.is_nan(), f.0 == 0.0, f.0.to_bits(), f64::NAN.to_bits());
            feed_tagged(hasher, &[0x03], &bits.to_be_bytes());
        }
        Value::Timestamp(micros) => feed_tagged(hasher, &[0x06], &micros.to_be_bytes()),
        Value::Decimal { scale, unscaled } => {
            let (unscaled, scale) = rtdb_value::decimal_order::reduced(*unscaled, *scale);
            feed_tagged(hasher, &[0x08, scale], &unscaled.to_be_bytes());
        }
        Value::Null | Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_)
        | Value::Utf8(_) | Value::Binary(_) | Value::Id(_) => return false,
    }
    true
}

fn feed_tagged(hasher: &mut Sha256, tag: &[u8], bytes: &[u8]) {
    hasher.update(tag);
    hasher.update(bytes);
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
            feed_sized(&mut hasher, 0x10, &row.id);
        } else if column == PLACE {
            feed_sized(&mut hasher, 0x11, &row.place);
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
    pub(super) scope: &'a ScopeFilter,
    pub(super) erased: &'a BTreeSet<KeyId>,
}

impl SnapshotStatsSource for MemorySnapshotStats<'_> {
    fn snapshot_cut(&self) -> u64 {
        self.cut
    }

    fn relation_stats(&self, probe: &RelationStatsProbe<'_>, access: RowAccess<'_>) -> RelationStats {
        // A reader without access to every row does not learn whether the table is there.
        if access != RowAccess::All {
            return RelationStats::withheld_by_scope();
        }
        let Some(table) = self.state.tables.get(probe.table) else {
            return RelationStats::UNAVAILABLE;
        };
        if !self.discloses(table, access) {
            return RelationStats::withheld_by_scope();
        }
        if !stats_step::tracked(table.def.def.valid_time(), table.def.def.expires, false) {
            return RelationStats::withheld_for_temporal_versions();
        }
        self.snapshot_of(table, probe, access)
    }

    fn table_column_distinct(
        &self,
        table_name: &TableName,
        column: &str,
        access: RowAccess<'_>,
    ) -> Option<u64> {
        let table = self.state.tables.get(table_name)?;
        let tracked = TableStats::is_eligible(&table.def.def, &table.visibility);
        if !tracked || !self.discloses(table, access) || self.erasure_hides(table) {
            return None;
        }
        if column == ID {
            return Some(table.stats.live_rows);
        }
        known_keys(table.stats.columns.get(column), table.stats.live_rows).0
    }
}

impl MemorySnapshotStats<'_> {
    /// Whether this scope may learn of the table as a whole.
    fn discloses(&self, table: &Table, access: RowAccess<'_>) -> bool {
        let governed = table.visibility.is_some();
        stats_step::disclosed(access == RowAccess::All, governed, self.scope.for_table(governed) == RowAccess::All)
    }

    /// Whether an erasure left the kept statistics behind the rows, now or at an earlier cut.
    fn erasure_hides(&self, table: &Table) -> bool {
        table.stats.sketches_dropped
            || (!self.erased.is_empty() && table.erased_unit_events(self.erased).next().is_some())
    }

    /// The statistics of a table that this scope reads whole. An erasure leaves none of them.
    fn snapshot_of(&self, table: &Table, probe: &RelationStatsProbe<'_>, access: RowAccess<'_>) -> RelationStats {
        if self.erasure_hides(table) {
            return RelationStats::from_exact_snapshot(self.cut, 0, None, None, probe.index_shape, None, None, true);
        }
        let rows = table.stats.live_rows;
        let (distinct_keys, max_key_fanout) = table.stats.key_counts(probe.key_columns);
        let selectivity_bps = probe.filter_column
            .and_then(|column| self.table_column_distinct(probe.table, column, access))
            .and_then(stats_step::selected);
        RelationStats::from_exact_snapshot(
            self.cut,
            rows,
            distinct_keys,
            max_key_fanout,
            probe.index_shape,
            selectivity_bps,
            stats_step::mean_bytes(table.stats.live_row_bytes, rows),
            false,
        )
    }
}

/// The distinct keys that a tracker knows of, and the most rows of one. A table without rows has no key, tracked or not.
fn known_keys(tracker: Option<&KeyTracker>, live_rows: u64) -> (Option<u64>, Option<u64>) {
    if live_rows == 0 {
        return (Some(0), None);
    }
    tracker.map_or((None, None), |tracker| (tracker.distinct_keys(live_rows), tracker.max_key_fanout()))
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
