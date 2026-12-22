//! The first instant at which time alone removes a stored row from a selection.
//!
//! The `expires` index orders each place's entries by instant, so the answer is one bounded seek per place. A row
//! rewritten with another expiry leaves its earlier entry until a sweep ends it, so an entry only nominates a row: the
//! row stored at the cut decides. Every bound answers [`FirstExpiry::Unknown`] rather than an instant it did not prove.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_value::{
    error::{Anomaly, Result},
    index_key::split_ordered_place_cow,
    place::{family_of, row_key},
    timestamp::Timestamp,
};

use crate::{
    filter::Predicate,
    model::Defined,
    query::{ExpiryUnknown, FirstExpiry},
    seek as index,
};

use super::{Admission, KeyIndex, QueryWork, SectionSource};

/// The most places one read seeks.
const MAX_PLACES: usize = 256;
/// The index entries one seek resolves.
const PAGE_ENTRIES: usize = 32;
/// The most index entries one read resolves over all its places, retired and superseded ones included.
const MAX_ENTRIES: usize = 1024;

/// One bounded window of a table's `expires` index, in key order.
pub struct ExpiryWindow {
    /// The entries present at the cut.
    pub entries: Vec<Vec<u8>>,
    /// The last key the window resolved, a retired one included.
    pub last: Option<Vec<u8>>,
    /// How many keys the window resolved, the retired ones included.
    pub examined: usize,
    /// The range holds no key after the window.
    pub exhausted: bool,
}

/// The first expiry in `(after, through]` among the rows stored at the source's cut, expired unswept ones included.
/// The caller has established that the reader sees every row of the table.
pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, predicate: &Predicate, after: i64, through: Option<i64>, budget: &mut S::Budget,
    mut work: Option<&mut QueryWork>,
) -> Result<FirstExpiry> {
    let Some(from) = after.checked_add(1) else { return Ok(FirstExpiry::Absent); };
    let Some(places) = selected_places(source, predicate, budget).await? else {
        return Ok(FirstExpiry::Unknown { reason: ExpiryUnknown::Places, not_before: None });
    };
    let end = through.and_then(|through| through.checked_add(1));
    let mut first: Option<i64> = None;
    // The earliest instant from which some place still holds unresolved entries.
    let mut open: Option<i64> = None;
    let mut remaining = MAX_ENTRIES;
    for place in &places {
        // Only an earlier expiry than the one already found can change the answer.
        let (mut lower, upper) = index::expiring_at(place, Some(from), first.or(end));
        let mut reached = from;
        let resolved = loop {
            if !upper.is_empty() && lower >= upper { break true; }
            let Some(wanted) = NonZeroUsize::new(remaining.min(PAGE_ENTRIES)) else { break false; };
            let window = match source.expiries(&predicate.table, &(lower.clone(), upper.clone()), wanted, budget).await {
                Ok(window) => window,
                Err(error) if unbounded(&error) => break false,
                Err(error) => return Err(error),
            };
            remaining = remaining.saturating_sub(window.examined);
            if let Some(at) = earliest(source, defined, predicate, &window.entries, after, budget, work.as_deref_mut()).await? {
                first = Some(at);
                break true;
            }
            if window.exhausted { break true; }
            let Some(last) = window.last else { break false; };
            reached = index::split_expires_key(&last).ok_or_else(corrupt)?.1;
            lower = last;
            lower.push(0);
        };
        if !resolved { open = Some(open.map_or(reached, |open| open.min(reached))); }
    }
    Ok(match (first, open) {
        (first, Some(open)) if first.is_none_or(|first| open < first) =>
            FirstExpiry::Unknown { reason: ExpiryUnknown::Examined, not_before: Some(open) },
        (Some(at), _) => FirstExpiry::At(at),
        (None, _) => FirstExpiry::Absent,
    })
}

/// The explicit places and the members of the selected families, or `None` past [`MAX_PLACES`].
async fn selected_places<S: SectionSource>(
    source: &S, predicate: &Predicate, budget: &mut S::Budget,
) -> Result<Option<BTreeSet<Vec<u8>>>> {
    if predicate.places.len() > MAX_PLACES { return Ok(None); }
    let mut places = predicate.places.clone();
    let every = predicate.every_place();
    let ranges: Vec<_> = if every { vec![index::whole_range()] }
        else { predicate.families.iter().map(|family| index::family_entries(family)).collect() };
    if ranges.is_empty() { return Ok(Some(places)); }
    let keys = match source.keys(KeyIndex::Places, &predicate.table, ranges, Some(MAX_PLACES + 1), budget).await {
        Ok(keys) => keys,
        Err(error) if unbounded(&error) => return Ok(None),
        Err(error) => return Err(error),
    };
    for key in keys {
        let Some((place, _)) = split_ordered_place_cow(&key) else { continue; };
        if every || predicate.families.contains(family_of(&place)) { places.insert(place.into_owned()); }
    }
    Ok((places.len() <= MAX_PLACES).then_some(places))
}

/// The earliest of `entries` whose instant is still the expiry of the row it names.
async fn earliest<S: SectionSource>(
    source: &S, defined: &Defined, predicate: &Predicate, entries: &[Vec<u8>], after: i64, budget: &mut S::Budget,
    work: Option<&mut QueryWork>,
) -> Result<Option<i64>> {
    let mut nominated = BTreeMap::<Vec<u8>, BTreeSet<i64>>::new();
    for entry in entries {
        let (place, expires, id) = index::split_expires_key(entry).ok_or_else(corrupt)?;
        nominated.entry(row_key(&place, id)).or_default().insert(expires);
    }
    if nominated.is_empty() { return Ok(None); }
    let held = budget.charged();
    let ranges = nominated.keys().map(|key| index::row_point(key)).collect();
    // The cut's own clock would hide exactly the expired, unswept rows this read answers for.
    let rows = source.rows(defined, ranges, Some(Timestamp(after)), budget).await?;
    let mut examined = 0;
    let first = rows.iter().flatten().filter_map(|(_, (row, _))| {
        examined += 1;
        row.expires.filter(|expires| {
            predicate.valid.admits(&row.valid) && nominated.get(&row.key()).is_some_and(|instants| instants.contains(expires))
        })
    }).min();
    if let Some(work) = work { work.examined(examined, true); }
    drop(rows);
    budget.release(budget.charged().saturating_sub(held));
    Ok(first)
}

fn unbounded(error: &Anomaly) -> bool { error.code == rtdb_value::errors::ROW_PAGE_UNBOUNDED }

fn corrupt() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "An expiry index entry names no instant and row")
}
