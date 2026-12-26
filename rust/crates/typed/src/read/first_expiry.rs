//! The first instant at which time alone removes a stored row from a selection.
//!
//! The `expires` index orders each place's entries by instant, so the answer is one bounded seek per place. A row
//! rewritten with another expiry leaves its earlier entry until a sweep ends it, so an entry only nominates a row: the
//! row stored at the cut decides. Every bound answers [`FirstExpiry::Unknown`] rather than an instant it did not prove.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{KeyRange, split_ordered_place_cow},
    place::row_key,
    timestamp::Timestamp,
};

use crate::{
    filter::{NamedPlaces, Predicate},
    model::{Defined, Row},
    query::{ExpiryUnknown, FirstExpiry},
    seek as index,
};

use super::{Admission, KeyIndex, QueryWork, SectionSource};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod proved;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod first_expiry_step;

use proved::{Place, Proved, Told, Window, settle, tell};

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
    let Some(from) = proved::successor(after) else { return Ok(FirstExpiry::Absent); };
    let Some(places) = selected_places(source, predicate, budget).await? else {
        return Ok(FirstExpiry::Unknown { reason: ExpiryUnknown::Places, not_before: None });
    };
    let end = through.and_then(proved::successor);
    let search = Search { source, defined, predicate, after, from };
    let mut proved = Proved { first: None, open: None };
    let mut remaining = MAX_ENTRIES;
    for place in &places {
        let before = first_expiry_step::search_end(proved.first, end);
        proved = settle(proved, search.place(place, before, &mut remaining, budget, work.as_deref_mut()).await?);
    }
    Ok(told_expiry(tell(proved)))
}

fn told_expiry(told: Told) -> FirstExpiry {
    match told {
        Told::At(at) => FirstExpiry::At(at),
        Told::Absent => FirstExpiry::Absent,
        Told::Unknown(from) => FirstExpiry::Unknown { reason: ExpiryUnknown::Examined, not_before: Some(from) },
    }
}

/// One read for the first expiry after `after`, which `from` is the next instant of.
struct Search<'a, S> {
    source: &'a S,
    defined: &'a Defined,
    predicate: &'a Predicate,
    after: i64,
    from: i64,
}

impl<S: SectionSource> Search<'_, S> {
    /// What the entries of `place` below `before` prove, resolving at most `remaining` of them.
    async fn place(
        &self, place: &[u8], before: Option<i64>, remaining: &mut usize, budget: &mut S::Budget, mut work: Option<&mut QueryWork>,
    ) -> Result<Place> {
        let (mut lower, upper) = index::expiring_at(place, Some(self.from), before);
        let mut reached = self.from;
        loop {
            if first_expiry_step::range_passed(upper.len(), lower >= upper) { return Ok(Place::Nothing); }
            let Some(wanted) = NonZeroUsize::new(proved::wanted(*remaining, PAGE_ENTRIES)) else { return Ok(Place::Open(reached)); };
            let range = (lower, upper.clone());
            let Some(window) = bounded(self.source.expiries(&self.predicate.table, &range, wanted, budget).await)? else {
                return Ok(Place::Open(reached));
            };
            *remaining = proved::entries_left(*remaining, window.examined);
            let found = self.earliest(&window.entries, budget, work.as_deref_mut()).await?;
            let last = match proved::after_window(found, window.exhausted, window.last, reached) {
                Window::Stop(place) => return Ok(place),
                Window::After(last) => last,
            };
            reached = index::split_expires_key(&last).ok_or_else(corrupt)?.1;
            lower = first_expiry_step::key_after(last);
        }
    }

    /// The earliest of `entries` whose instant is still the expiry of the row it names.
    async fn earliest(
        &self, entries: &[Vec<u8>], budget: &mut S::Budget, work: Option<&mut QueryWork>,
    ) -> Result<Option<i64>> {
        let nominated = nominations(entries)?;
        if nominated.is_empty() { return Ok(None); }
        let held = budget.charged();
        let ranges = nominated.keys().map(|key| index::row_point(key)).collect();
        // The cut's own clock would hide exactly the expired, unswept rows this read answers for.
        let rows = self.source.rows(self.defined, ranges, Some(Timestamp(self.after)), budget).await?;
        let first = rows.iter().flatten().fold(None, |first, (_, (row, _))| {
            first_expiry_step::sooner(first, still_expires(self.predicate, &nominated, row))
        });
        if let Some(work) = work { work.examined(rows.iter().flatten().count() as u64, true); }
        drop(rows);
        budget.release(first_expiry_step::read_charge(budget.charged(), held));
        Ok(first)
    }
}

/// The instants at which index entries name each row, by its key.
type Nominations = BTreeMap<Vec<u8>, BTreeSet<i64>>;

fn nominations(entries: &[Vec<u8>]) -> Result<Nominations> {
    let mut nominated = Nominations::new();
    for entry in entries {
        let (place, expires, id) = index::split_expires_key(entry).ok_or_else(corrupt)?;
        nominated.entry(row_key(&place, id)).or_default().insert(expires);
    }
    Ok(nominated)
}

/// The expiry of `row`, if the selection takes the row and an entry nominated it at that instant.
fn still_expires(predicate: &Predicate, nominated: &Nominations, row: &Row) -> Option<i64> {
    let named = row.expires.is_some_and(|expires| nominated.get(&row.key()).is_some_and(|instants| instants.contains(&expires)));
    first_expiry_step::confirmed(row.expires, predicate.valid.admits(&row.valid), named)
}

/// The explicit places and the members of the selected families, or `None` past [`MAX_PLACES`].
async fn selected_places<S: SectionSource>(
    source: &S, predicate: &Predicate, budget: &mut S::Budget,
) -> Result<Option<BTreeSet<Vec<u8>>>> {
    if !first_expiry_step::within_places(predicate.places.len(), MAX_PLACES) { return Ok(None); }
    match predicate.named_places() {
        NamedPlaces::Listed(places) => Ok(Some(places.all().clone())),
        NamedPlaces::Every => indexed_places(source, predicate, BTreeSet::new(), vec![index::whole_range()], budget).await,
        NamedPlaces::Families { listed, families } => {
            let ranges = families.all().iter().map(|family| index::family_entries(family)).collect();
            indexed_places(source, predicate, listed.clone(), ranges, budget).await
        }
        // A first expiry takes no filter, and only a filter names members.
        NamedPlaces::Members => Ok(None),
    }
}

/// `places` and those in `ranges` of the index of places that the selection takes, or `None` past [`MAX_PLACES`].
async fn indexed_places<S: SectionSource>(
    source: &S, predicate: &Predicate, mut places: BTreeSet<Vec<u8>>, ranges: Vec<KeyRange>, budget: &mut S::Budget,
) -> Result<Option<BTreeSet<Vec<u8>>>> {
    let sought = first_expiry_step::places_sought(MAX_PLACES);
    let Some(keys) = bounded(source.keys(KeyIndex::Places, &predicate.table, ranges, Some(sought), budget).await)? else {
        return Ok(None);
    };
    for key in keys {
        let Some((place, _)) = split_ordered_place_cow(&key) else { continue; };
        if predicate.admits_place(&place) { places.insert(place.into_owned()); }
    }
    Ok(first_expiry_step::within_places(places.len(), MAX_PLACES).then_some(places))
}

/// What a read found, or `None` where it refused to go past its bound.
fn bounded<T>(read: Result<T>) -> Result<Option<T>> {
    match read {
        Ok(found) => Ok(Some(found)),
        Err(error) if unbounded(&error) => Ok(None),
        Err(error) => Err(error),
    }
}

fn unbounded(error: &Anomaly) -> bool { error.code.is(&rtdb_value::errors::ROW_PAGE_UNBOUNDED) }

fn corrupt() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "An expiry index entry names no instant and row")
}
