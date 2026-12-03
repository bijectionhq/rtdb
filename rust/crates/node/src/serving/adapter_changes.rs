//! The touches the adapter's change feed selects from: each applied batch's writes and erases of a byte table's
//! ranges, by position (`dev/doc/ordered-bytes-store.adoc`).
//!
//! A put names its position by its written basis; a delete or an erase by the batch its system time belongs to. An
//! erase in the lineage's erase ledgers names its subjects by iid alone, so it touches the whole table, and the puts it
//! hides are not delivered. A cursor at or
//! inside a restore's undone interval reads the restore's marker, and a page stops at the next restore's position, as
//! `FoldMeta::feed_bound` decides.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::StoredOperation;
use rtdb_index::{fold_meta::FeedRestore, head::HeadState, store::StoreReads};
use rtdb_query::ReadKey;
use rtdb_storage::cache::BufferPool;
use rtdb_tx::transact::{ADAPTER_COUNTER_CELL, ADAPTER_VALUE_CELL};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp, Value, rtdb_v1::Basis};

use super::adapter_read::ADAPTER_READ_BYTES;

/// The most positions one page inspects: a cursor further behind pages forward from it.
pub const ADAPTER_CHANGE_WINDOW: u64 = 1 << 16;

/// The code a cursor below the retained history refuses with; `floor` names the oldest retained position.
pub const ADAPTER_CURSOR_EXPIRED: &str = "rtdb.adapter/cursor-expired";

/// What a key's touch did at its position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterChange {
    Put(Vec<u8>),
    Counter(i64),
    Delete,
    /// An erase of `[key, end)`: of the key alone, or with no key and no end of the whole table.
    Erase { end: Option<Vec<u8>> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterTouch {
    pub at: u64,
    pub key: Vec<u8>,
    pub change: AdapterChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterChanges {
    /// The cursor is at or inside the undone interval `[cap, at)` of a restore; `cap_time` is the batch time at `cap`.
    Restored { cap: u64, at: u64, cap_time: Option<Timestamp> },
    /// The touches in `(after, through]`, ascending by position, with the batch time of every position a page can
    /// end at. `seen` is the applied head.
    Touches { seen: u64, through: u64, touches: Vec<AdapterTouch>, times: BTreeMap<u64, Timestamp> },
}

/// The touches of `ranges` of `table` after `after`, through `through` or the head, at the head.
pub(crate) async fn changes(
    head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef, ranges: &[(Vec<u8>, Option<Vec<u8>>)],
    after: u64, through: Option<u64>,
) -> Result<AdapterChanges> {
    let current = head.cut();
    let seen = current.basis.position();
    let upper = through.unwrap_or(seen).min(seen).min(after.saturating_add(ADAPTER_CHANGE_WINDOW));
    let time = |position: u64| async move {
        match position {
            0 => Ok(Timestamp::MIN),
            position if position == seen => Ok(current.system_time),
            position => super::reads::batch_time(head, storage, position).await,
        }
    };
    let meta = &head.meta;
    if let FeedRestore::Marker(mark) = meta.feed_restore(after, upper.max(after)) {
        let cap_time = if mark.position == 0 { None } else { Some(time(mark.position).await?) };
        return Ok(AdapterChanges::Restored { cap: mark.position, at: mark.at, cap_time });
    }
    let floor_time = head.catalog.fold().read_floor();
    let after_time = time(after).await.map_err(|_| cursor_expired(0))?;
    if after > 0 && after_time < floor_time {
        return Err(cursor_expired(super::reads::batch_at(head, storage, floor_time).await?.saturating_add(1)));
    }
    if after > seen {
        return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-unretained", "The cursor is past the applied head"));
    }
    let bound = meta.feed_bound(after, upper.max(after))?;
    let through = bound.through;
    let through_time = time(through).await?;

    let whole = [(Vec::new(), None)];
    let ranges = if ranges.is_empty() { &whole[..] } else { ranges };
    let keys = ranges.iter()
        .map(|(lo, hi)| ReadKey::Range { table: table.clone(), lo: lo.clone(), hi: hi.clone().unwrap_or_default() })
        .collect::<BTreeSet<_>>();
    let set = super::reads::read(head, storage, &keys, current, ADAPTER_READ_BYTES).await?;
    let mut positions = BTreeMap::<Timestamp, u64>::new();
    let mut touches = Vec::new();
    let mut seen_keys = BTreeSet::new();
    let erasures = head.snapshot.lineage_erasures();
    for (lo, hi) in ranges {
        for (key, events) in set.range(table, lo, hi.as_deref().unwrap_or_default())? {
            if !seen_keys.insert(key.clone()) { continue; }
            for event in events.iter().filter(|event| event.system_from > after_time && event.system_from <= through_time) {
                let (stamped, change) = match &event.operation {
                    StoredOperation::Put(_) if erasures.hides(table, event.iid, event.system_from) => continue,
                    StoredOperation::Put(cells) => (written(cells), match (cells.get(ADAPTER_VALUE_CELL), cells.get(ADAPTER_COUNTER_CELL)) {
                        (_, Some(Value::I64(counter))) => AdapterChange::Counter(*counter),
                        (Some(Value::Binary(bytes)), _) => AdapterChange::Put(bytes.clone()),
                        _ => continue,
                    }),
                    StoredOperation::Delete | StoredOperation::Redacted => (None, AdapterChange::Delete),
                    StoredOperation::Erase => (None, AdapterChange::Erase { end: Some([key.as_slice(), &[0u8][..]].concat()) }),
                };
                let at = match stamped {
                    Some(at) => at,
                    None => position_at(head, storage, &mut positions, event.system_from).await?,
                };
                touches.push(AdapterTouch { at, key: key.clone(), change });
            }
        }
    }
    if let Some(erased) = erasures.table(table) {
        for (_, t_e) in erased.iter().filter(|(_, t_e)| *t_e > after_time && *t_e <= through_time) {
            let at = position_at(head, storage, &mut positions, t_e).await?.max(after + 1);
            touches.push(AdapterTouch { at, key: Vec::new(), change: AdapterChange::Erase { end: None } });
        }
    }
    touches.sort_by_key(|touch| touch.at);
    let mut times = BTreeMap::from([(through, through_time)]);
    for at in touches.iter().map(|touch| touch.at).collect::<BTreeSet<_>>() {
        if let std::collections::btree_map::Entry::Vacant(entry) = times.entry(at) {
            entry.insert(time(at).await?);
        }
    }
    Ok(AdapterChanges::Touches { seen, through, touches, times })
}

fn written(cells: &rtdb_types::StructFields<Value>) -> Option<u64> {
    match cells.get(rtdb_types::rtdb_v1::WRITTEN_BASIS_COLUMN)? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok().map(|basis| basis.position()),
        _ => None,
    }
}

/// The position of the batch whose system time is `time`, bisected once per distinct time.
async fn position_at(
    head: &HeadState, storage: &Arc<BufferPool>, positions: &mut BTreeMap<Timestamp, u64>, time: Timestamp,
) -> Result<u64> {
    if let Some(position) = positions.get(&time) { return Ok(*position); }
    let position = super::reads::batch_at(head, storage, time).await?;
    positions.insert(time, position);
    Ok(position)
}

fn cursor_expired(floor: u64) -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, ADAPTER_CURSOR_EXPIRED, "The cursor precedes the retained history")
        .with_context("floor", floor.into())
}
