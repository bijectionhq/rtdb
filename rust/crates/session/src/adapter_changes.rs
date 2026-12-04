//! The touches the adapter's change feed selects from: each applied batch's writes and erases of a byte table's
//! ranges, by position (`dev/doc/ordered-bytes-store.adoc`).
//!
//! A put names its position by its written basis; a delete or an erase by the batch its system time belongs to. An
//! erase in the lineage's erase ledgers touches each key whose iid it names at the batch its admission time belongs to,
//! and the puts any erase hides are never delivered. An erase that hides every put of its key is delivered without the
//! key's bytes, which no erased version is read for: as the erase of a requested range of that one key, or as the erase
//! of a wider requested range with the keys it still holds put again beside it. A label-scoped reader admits only the
//! touches the rtdb.v1 feed would show it, and custody withholds every touch from it while the database holds custody
//! groups. A cursor at or inside a restore's undone interval reads the restore's marker, and a page stops at the next
//! restore's position, as `Lineage::feed_bound` decides. A cursor below the retained history reads the floor and the
//! newest restore whose record lies at or below it, as `Lineage::restore_coverage` decides.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_index::head::HeadState;
use rtdb_fold::meta::store_rows::StoreReads;
use rtdb_fold::meta::{FeedRestore, RestoreCoverage};
use rtdb_fold::erase_mask::EraseMark;
use rtdb_fold::persisted::ReadKey;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_tx::transact::{ADAPTER_COUNTER_CELL, ADAPTER_VALUE_CELL};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp, Value, rtdb_v1::{Basis, LabelScope}};

use super::adapter_read::ADAPTER_READ_BYTES;

/// The most positions one page inspects: a cursor further behind pages forward from it.
pub const ADAPTER_CHANGE_WINDOW: u64 = 1 << 16;

/// What a key's touch did at its position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterChange {
    Put(Vec<u8>),
    Counter(i64),
    Delete,
    /// An erase of `[key, end)`: of the key alone, or with no key and no end of the whole table.
    Erase { end: Option<Vec<u8>> },
}

/// One key's touch at its position, with the feed kernel's admission of it: whether the reading scope may see this
/// touch, and two facts of the key rather than of the touch, whether custody withholds it from that scope and the
/// position of the key's latest erase within the page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterTouch {
    pub at: u64,
    pub key: Vec<u8>,
    pub change: AdapterChange,
    pub visible: bool,
    pub withheld: bool,
    pub latest_erasure: Option<u64>,
}

/// One change-feed read: the touches of `ranges` of `table` after `after`, through `through` or the head, as `scope`
/// reads them, or as an unscoped principal does with none.
#[derive(Clone, Debug)]
pub struct AdapterChangesRequest {
    pub table: TableRef,
    pub ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub after: u64,
    pub through: Option<u64>,
    pub scope: Option<LabelScope>,
}

/// A restore a cursor below the floor missed: back to the batch at `cap`, recorded at `at`. `cap_time` is the batch
/// time at `cap`, absent for the empty prefix or once that batch is no longer readable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExpiredRestore {
    pub cap: u64,
    pub at: u64,
    pub cap_time: Option<Timestamp>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdapterChanges {
    /// The cursor is at or inside the undone interval `[cap, at)` of a restore; `cap_time` is the batch time at `cap`.
    Restored { cap: u64, at: u64, cap_time: Option<Timestamp> },
    /// The cursor precedes the retained history, whose oldest position is `floor`, at batch time `floor_time` while
    /// that batch still reads. `last_restore` is the newest restore whose record lies at or below the floor, or none
    /// where the database never folded one.
    Expired { floor: u64, floor_time: Option<Timestamp>, last_restore: Option<ExpiredRestore> },
    /// The touches in `(after, through]`, ascending by position, with the batch time of every position a page can
    /// end at. `seen` is the applied head.
    Touches { seen: u64, through: u64, touches: Vec<AdapterTouch>, times: BTreeMap<u64, Timestamp> },
}

/// The touches the request selects, read at the head.
pub async fn read_adapter_changes(head: &HeadState, storage: &Arc<BufferPool>, request: &AdapterChangesRequest) -> Result<AdapterChanges> {
    let AdapterChangesRequest { table, ranges, after, through, scope } = request;
    let (after, through, scope) = (*after, *through, scope.as_ref());
    let current = head.cut();
    let seen = current.basis.position();
    let upper = through.unwrap_or(seen).min(seen).min(after.saturating_add(ADAPTER_CHANGE_WINDOW));
    let time = |position: u64| async move {
        match position {
            0 => Ok(Timestamp::MIN),
            position if position == seen => Ok(current.system_time),
            position => rtdb_fold::persisted::batch_time(head, storage, position).await,
        }
    };
    let meta = &head.meta;
    if let FeedRestore::Marker(mark) = meta.lineage().feed_restore(after, upper.max(after)) {
        let cap_time = if mark.position == 0 { None } else { Some(time(mark.position).await?) };
        return Ok(AdapterChanges::Restored { cap: mark.position, at: mark.at, cap_time });
    }
    let floor_time = head.catalog.fold().read_floor();
    let after_time = match time(after).await {
        Ok(after_time) if after == 0 || after_time >= floor_time => after_time,
        _ => {
            let floor = rtdb_fold::persisted::batch_at(head, storage, floor_time).await?.saturating_add(1);
            let last_restore = match meta.lineage().restore_coverage(floor) {
                RestoreCoverage::None => None,
                RestoreCoverage::Last(mark) => Some(ExpiredRestore {
                    cap: mark.position,
                    at: mark.at,
                    cap_time: if mark.position == 0 { None } else { time(mark.position).await.ok() },
                }),
            };
            let floor_time = time(floor).await.ok();
            return Ok(AdapterChanges::Expired { floor, floor_time, last_restore });
        }
    };
    if after > seen {
        return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/basis-unretained", "The cursor is past the applied head"));
    }
    let bound = meta.lineage().feed_bound(after, upper.max(after))?;
    let through = bound.through;
    let through_time = time(through).await?;

    let whole = [(Vec::new(), None)];
    let ranges = if ranges.is_empty() { &whole[..] } else { ranges };
    let keys = ranges.iter()
        .map(|(lo, hi)| ReadKey::Range { table: table.clone(), lo: lo.clone(), hi: hi.clone().unwrap_or_default() })
        .collect::<BTreeSet<_>>();
    let set = rtdb_fold::persisted::read_with_limit(head, storage, &keys, current, ADAPTER_READ_BYTES).await?;
    let mut positions = BTreeMap::<Timestamp, u64>::new();
    let mut touches = Vec::new();
    let mut seen_keys = BTreeSet::new();
    let erasures = rtdb_index::read::masks(head);
    let withheld = scope.is_some() && head.meta.custody().has_groups();
    let iids = head.snapshot.iids(table);
    for (lo, hi) in ranges {
        let held = set.range(table, lo, hi.as_deref().unwrap_or_default())?;
        let mut latest_erasures = BTreeMap::<&[u8], Option<u64>>::new();
        for (key, events) in held {
            if !seen_keys.insert(key.clone()) { continue; }
            let Some(newest) = events.first() else { continue };
            let erase_end = || Some([key.as_slice(), &[0u8][..]].concat());
            // The latest erase of the key at or below the head: its own erase events and the lineage's erase ledgers.
            let ledger = erasures.table(table).and_then(|erased| erased.t_e(newest.iid));
            let own = events.iter().filter(|event| matches!(event.operation, StoredOperation::Erase)).map(|event| event.system_from).max();
            let latest = match ledger.max(own) {
                Some(time) => Some(position_at(head, storage, &mut positions, time).await?),
                None => None,
            };
            let latest_erasure = latest.filter(|position| *position <= through);
            latest_erasures.insert(key.as_slice(), latest_erasure);
            // Newest first: an erase hides every put at or below it, and a scoped delete is delivered only after a put
            // the scope could read.
            let mut erased_from = None::<EraseMark>;
            let mut changes = Vec::new();
            for event in events {
                if let StoredOperation::Erase = event.operation {
                    erased_from = erased_from.max(Some(EraseMark { time: event.system_from, ordinal: event.header().ordinal() }));
                }
                if event.system_from <= after_time || event.system_from > through_time { continue; }
                let hidden = |event: &StoredEvent| {
                    rtdb_fold::snapshot::hides_stored_event(&erasures, table, event)
                        || erased_from.is_some_and(|mark| mark.covers(event.system_from, event.header().ordinal()))
                };
                let (stamped, change) = match &event.operation {
                    StoredOperation::Put(_) if hidden(event) => continue,
                    StoredOperation::Put(cells) => (written(cells), match (cells.get(ADAPTER_VALUE_CELL), cells.get(ADAPTER_COUNTER_CELL)) {
                        (_, Some(Value::I64(counter))) => AdapterChange::Counter(*counter),
                        (Some(Value::Binary(bytes)), _) => AdapterChange::Put(bytes.clone()),
                        _ => continue,
                    }),
                    StoredOperation::Delete | StoredOperation::Redacted => (None, AdapterChange::Delete),
                    StoredOperation::Erase => (None, AdapterChange::Erase { end: erase_end() }),
                };
                changes.push((event, stamped, change));
            }
            if let Some(t_e) = ledger.filter(|t_e| *t_e > after_time && *t_e <= through_time) {
                if !events.iter().any(|event| matches!(event.operation, StoredOperation::Erase) && event.system_from == t_e) {
                    let at = position_at(head, storage, &mut positions, t_e).await?.max(after + 1);
                    touches.push(AdapterTouch {
                        at, key: key.clone(), change: AdapterChange::Erase { end: erase_end() },
                        visible: scope.is_none_or(|labels| readable_before(head, table, events, t_e, labels)),
                        withheld, latest_erasure,
                    });
                }
            }
            for (event, stamped, change) in changes {
                let visible = match scope {
                    None => true,
                    Some(labels) => match &change {
                        AdapterChange::Put(_) | AdapterChange::Counter(_) => readable(head, table, event, labels),
                        AdapterChange::Delete | AdapterChange::Erase { .. } => readable_before(head, table, events, event.system_from, labels),
                    },
                };
                let at = match stamped {
                    Some(at) => at,
                    None => position_at(head, storage, &mut positions, event.system_from).await?,
                };
                touches.push(AdapterTouch { at, key: key.clone(), change, visible, withheld, latest_erasure });
            }
        }
        // An erase that hides every put of its key leaves the range nothing to name it by, and the key's bytes are read
        // from no erased version: a range of one key delivers it as that key's erase, and a wider range as an erase of
        // the whole range, with every key the range still held at the erase put again in the same batch.
        let point = hi.as_ref().filter(|hi| **hi == [lo.as_slice(), &[0u8][..]].concat())
            .map(|_| iids.of(&rtdb_types::EntityId::Binary(lo.clone())));
        let named = held.iter().filter_map(|(_, events)| events.first().map(|event| event.iid)).collect::<BTreeSet<_>>();
        let unnamed = erasures.table(table).into_iter().flat_map(|erased| erased.iter())
            .filter(|(iid, t_e)| *t_e > after_time && *t_e <= through_time && !named.contains(iid))
            .filter(|(iid, _)| point.is_none_or(|point| point == *iid))
            .map(|(_, t_e)| t_e).collect::<BTreeSet<_>>();
        for t_e in unnamed {
            let at = position_at(head, storage, &mut positions, t_e).await?.max(after + 1);
            let latest_erasure = Some(at).filter(|position| *position <= through);
            touches.push(AdapterTouch {
                at, key: lo.clone(), change: AdapterChange::Erase { end: hi.clone() }, visible: true, withheld, latest_erasure,
            });
            if point.is_some() { continue; }
            for (key, events) in held {
                let Some(event) = events.iter().find(|event| event.system_from <= t_e) else { continue };
                let StoredOperation::Put(cells) = &event.operation else { continue };
                let change = match (cells.get(ADAPTER_VALUE_CELL), cells.get(ADAPTER_COUNTER_CELL)) {
                    (_, Some(Value::I64(counter))) => AdapterChange::Counter(*counter),
                    (Some(Value::Binary(bytes)), _) => AdapterChange::Put(bytes.clone()),
                    _ => continue,
                };
                touches.push(AdapterTouch {
                    at, key: key.clone(), change, visible: scope.is_none_or(|labels| readable(head, table, event, labels)),
                    withheld, latest_erasure: latest_erasures.get(key.as_slice()).copied().flatten(),
                });
            }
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

/// Whether `labels` reads the version: the table declares a label column at its time and the label is in scope.
fn readable(head: &HeadState, table: &TableRef, event: &StoredEvent, labels: &LabelScope) -> bool {
    let visibility = head.meta.definitions().definition_at(table, event.system_from)
        .filter(|definition| !definition.dropped).and_then(|definition| definition.visibility.as_ref());
    rtdb_fold::persisted::visible_to_labels(visibility, event, labels)
}

/// Whether `labels` read any put of the newest-first history before `time`, so that its end is theirs to see.
fn readable_before(head: &HeadState, table: &TableRef, events: &[StoredEvent], time: Timestamp, labels: &LabelScope) -> bool {
    events.iter().filter(|event| event.system_from < time).any(|event| readable(head, table, event, labels))
}

fn written(cells: &rtdb_types::StructFields<Value>) -> Option<u64> {
    super::adapter_read::written(cells).map(Basis::position)
}

/// The position of the batch whose system time is `time`, bisected once per distinct time.
async fn position_at(
    head: &HeadState, storage: &Arc<BufferPool>, positions: &mut BTreeMap<Timestamp, u64>, time: Timestamp,
) -> Result<u64> {
    if let Some(position) = positions.get(&time) { return Ok(*position); }
    let position = rtdb_fold::persisted::batch_written_at(head, storage, time).await?;
    positions.insert(time, position);
    Ok(position)
}
