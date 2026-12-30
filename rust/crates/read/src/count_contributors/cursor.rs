#![allow(unexpected_cfgs)]

//! Release a Count page only in strict storage-key and valid-start order.
//! A terminal page must reach the held cardinality exactly.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::primary_order::{Coordinate, before};

use rtdb_storage_encoding::primary_order::primary_cmp;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const PAGE_OCCURRENCES: usize = 128;

/// The last contributor a page delivered, in primary order: its storage key and effective valid start,
/// with the number of contributors delivered through it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Position {
    pub key: Vec<u8>,
    pub valid_from: i64,
    pub delivered: u64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == before((previous@, prior_start), (key@, start)),
))]
pub(super) fn precedes(previous: &[u8], prior_start: i64, key: &[u8], start: i64) -> bool {
    matches!(primary_cmp(false, previous, prior_start, (key, Some(start))), std::cmp::Ordering::Less)
}

/// A Count fragment is half-open even though the primary page boundary
/// within it is exclusive. An absent endpoint contributes no restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (lower matches Some(lo) ==> !before((key@, 0), (lo@, 0)))
        && (upper matches Some(hi) ==> before((key@, 0), (hi@, 0)))
    ),
))]
pub fn in_fragment(key: &[u8], lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
    if let Some(lo) = lower {
        if precedes(key, 0, lo, 0) { return false; }
    }
    match upper {
        Some(hi) => precedes(key, 0, hi, 0),
        None => true,
    }
}

/// A committed row reaches the selection only after visibility, predicate
/// and fragment admission. Only then consult the held version custody.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        readable ==> select.requires((&row,)),
        readable && select.ensures((&row,), true) ==> fragment.requires((&row,)),
        readable && select.ensures((&row,), true) && fragment.ensures((&row,), Ok(true)) ==> identify.requires(()),
    ensures
        !readable ==> out == Ok::<(), E>(()) && final(rows)@ == old(rows)@,
        readable ==> {
            ||| select.ensures((&row,), false) && out == Ok::<(), E>(()) && final(rows)@ == old(rows)@
            ||| select.ensures((&row,), true) && fragment.ensures((&row,), Ok(false))
                && out == Ok::<(), E>(()) && final(rows)@ == old(rows)@
            ||| exists|error: E| select.ensures((&row,), true) && fragment.ensures((&row,), Err(error))
                && out == Err::<(), E>(error) && final(rows)@ == old(rows)@
            ||| exists|error: E| select.ensures((&row,), true) && fragment.ensures((&row,), Ok(true))
                && identify.ensures((), Err(error)) && out == Err::<(), E>(error) && final(rows)@ == old(rows)@
            ||| exists|id: O| select.ensures((&row,), true) && fragment.ensures((&row,), Ok(true))
                && identify.ensures((), Ok(id)) && out == Ok::<(), E>(()) && final(rows)@ == old(rows)@.push((row, Some(id)))
        },
))]
pub fn collect<T, O, E, S, F, V>(
    rows: &mut Vec<(T, Option<O>)>, row: T, readable: bool, select: S, fragment: F, identify: V,
) -> Result<(), E>
where
    S: Fn(&T) -> bool,
    F: Fn(&T) -> Result<bool, E>,
    V: Fn() -> Result<O, E>,
{
    if !readable || !select(&row) { return Ok(()); }
    match fragment(&row) {
        Err(error) => return Err(error),
        Ok(false) => return Ok(()),
        Ok(true) => {}
    }
    match identify() {
        Err(error) => Err(error),
        Ok(occurrence) => {
            rows.push((row, Some(occurrence)));
            Ok(())
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match prior {
        None => Some(0),
        Some(n) => if 0 < n && n < count { Some(n) } else { None },
    },
))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.initial
pub fn initial(count: u64, prior: Option<u64>) -> Option<u64> {
    match prior {
        None => Some(0),
        Some(n) if n != 0 && n < count => Some(n),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (more && taken > 0 && delivered + taken < count)
        || (!more && delivered + taken == count) {
        Some((delivered + taken) as u64)
    } else {
        None
    },
))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.through
pub(super) fn through(count: u64, delivered: u64, taken: u64, more: bool) -> Option<u64> {
    let Some(end) = delivered.checked_add(taken) else { return None };
    if more {
        if taken == 0 || end >= count { return None; }
    } else if end != count {
        return None;
    }
    Some(end)
}

/// Debit exactly the projected row cost or stop before this occurrence.
/// A full page can still take a zero-cost item.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if cost <= remaining { Some((remaining - cost) as u64) } else { None },
))]
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.spend
pub(super) fn spend(remaining: u64, cost: u64) -> Option<u64> {
    remaining.checked_sub(cost)
}

#[cfg(verus_keep_ghost)]
verus! {
pub type Measure<T, E> = spec_fn(T) -> Result<u64, E>;

pub open spec fn charge_of<T, E, M: Fn(&T) -> Result<u64, E>>(measure: M) -> Measure<T, E> {
    |item: T| choose|value: Result<u64, E>| #[trigger] measure.ensures((&item,), value)
}

/// Consume successive measured occurrences. The first failing measurement
/// is observable only if the occurrence limit has not already stopped us.
#[verifier::opaque]
pub open spec fn measured<T, E>(
    rows: Seq<T>, cost: Measure<T, E>, limit: u64, remaining: u64, i: usize,
) -> Result<Option<(usize, u64)>, E>
    decreases rows.len() - i,
{
    let done = Ok(Some((i, (limit - remaining) as u64)));
    if i >= rows.len() || i >= PAGE_OCCURRENCES {
        done
    } else {
        match cost(rows[i as int]) {
            Err(error) => Err(error),
            Ok(bytes) => if bytes <= remaining {
                measured(rows, cost, limit, (remaining - bytes) as u64, (i + 1) as usize)
            } else if i == 0 { Ok(None) } else { done },
        }
    }
}
}

/// Measure before allocating the projected page. Return the number of
/// occurrences and their single charge, or refuse an oversized first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] measure.requires((item,)),
        forall|item: &T, value: Result<u64, E>| #[trigger] measure.ensures((item,), value)
            ==> charge_of(measure)(*item) == value,
    ensures
        out == measured(rows@, charge_of(measure), limit, limit, 0),
        out matches Ok(Some((taken, bytes))) ==> (
            taken <= rows@.len() && taken <= PAGE_OCCURRENCES && bytes <= limit
            && (taken == 0 <==> rows@.len() == 0)
        ),
))]
pub fn fill<T, E, M>(rows: &[T], limit: u64, measure: M) -> Result<Option<(usize, u64)>, E>
where
    M: Fn(&T) -> Result<u64, E>,
{
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost cost = charge_of(measure); }
    let mut remaining = limit;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows@.len(), i <= PAGE_OCCURRENCES, remaining <= limit,
            cost == charge_of(measure),
            measured(rows@, cost, limit, limit, 0) == measured(rows@, cost, limit, remaining, i),
            forall|item: &T| #[trigger] measure.requires((item,)),
            forall|item: &T, value: Result<u64, E>| #[trigger] measure.ensures((item,), value)
                ==> cost(*item) == value,
        decreases rows@.len() - i,
    ))]
    while i < rows.len() && i < PAGE_OCCURRENCES {
        let row = &rows[i];
        let result = measure(row);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(measure.ensures((row,), result));
            assert(cost(rows@[i as int]) == result);
            assert(measured(rows@, cost, limit, remaining, i) == match result {
                Err(error) => Err(error),
                Ok(bytes) => if bytes <= remaining {
                    measured(rows@, cost, limit, (remaining - bytes) as u64, (i + 1) as usize)
                } else if i == 0 { Ok(None) } else { Ok(Some((i, (limit - remaining) as u64))) },
            }) by { reveal(measured); }
        }
        let bytes = match result {
            Err(error) => return Err(error),
            Ok(bytes) => bytes,
        };
        let Some(left) = spend(remaining, bytes) else {
            if i == 0 { return Ok(None); }
            return Ok(Some((i, limit - remaining)));
        };
        remaining = left;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(measured); }
    Ok(Some((i, limit - remaining)))
}

/// The exact bytes of a page every row of which fits both limits. The
/// sender checks its frames against their charge with it and the receiver
/// checks the frames it was sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] measure.requires((item,)),
        forall|item: &T, value: Result<u64, E>| #[trigger] measure.ensures((item,), value)
            ==> charge_of(measure)(*item) == value,
    ensures
        out == match measured(rows@, charge_of(measure), limit, limit, 0) {
            Ok(Some((taken, bytes))) => if taken == rows@.len() { Some(bytes) } else { None },
            _ => None,
        },
))]
pub(super) fn whole<T, E, M>(rows: &[T], limit: u64, measure: M) -> Option<u64>
where
    M: Fn(&T) -> Result<u64, E>,
{
    let filled = fill(rows, limit, measure);
    match filled {
        Ok(Some((taken, bytes))) => if taken == rows.len() { Some(bytes) } else { None },
        _ => None,
    }
}

pub enum End {
    Invalid,
    Complete,
    More(Vec<u8>, i64, u64),
}

#[cfg(verus_keep_ghost)]
verus! {
pub type Projection<T> = spec_fn(T) -> Coordinate;

/// Only the bytes and valid start identify a coordinate, regardless of vector capacity.
pub open spec fn coordinate_of<T, P: Fn(&T) -> (Vec<u8>, i64)>(position: P) -> Projection<T> {
    |item: T| {
        let value = choose|value: (Vec<u8>, i64)| #[trigger] position.ensures((&item,), value);
        (value.0@, value.1)
    }
}

pub open spec fn previous(prior: Option<(&[u8], i64)>) -> Option<Coordinate> {
    match prior {
        None => None,
        Some((key, start)) => Some((key@, start)),
    }
}

pub open spec fn advances<T>(
    prior: Option<Coordinate>, page: Seq<T>, project: Projection<T>, i: int,
) -> bool {
    if i == 0 {
        prior matches Some(bound) ==> before(bound, project(page[i]))
    } else {
        before(project(page[i - 1]), project(page[i]))
    }
}

pub open spec fn ordered<T>(
    prior: Option<Coordinate>, page: Seq<T>, project: Projection<T>, n: int,
) -> bool {
    forall|i: int| 0 <= i < n ==> #[trigger] advances(prior, page, project, i)
}
}

/// Check the payload that will leave the process, including the boundary
/// with the previous page. Only its last actual coordinate may be echoed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] position.requires((item,)),
        forall|item: &T, value: (Vec<u8>, i64)| #[trigger] position.ensures((item,), value)
            ==> coordinate_of(position)(*item) == (value.0@, value.1),
    ensures
        !(out is Invalid) <==> (
            ordered(previous(prior), page@, coordinate_of(position), page@.len() as int)
            && if more { 0 < page@.len() && delivered + page@.len() < count }
                else { delivered + page@.len() == count }
        ),
        out is Complete ==> !more,
        out matches End::More(key, start, n) ==> (
            more && page@.len() > 0 && (key@, start) == coordinate_of(position)(page@.last())
            && n as int == delivered + page@.len() && delivered < n < count
        ),
))]
pub fn finish<T, P>(
    count: u64, delivered: u64, prior: Option<(&[u8], i64)>, page: &[T], more: bool, position: P,
) -> End
where
    P: Fn(&T) -> (Vec<u8>, i64),
{
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost project = coordinate_of(position); }
    let Some(end) = through(count, delivered, page.len() as u64, more) else { return End::Invalid };
    let mut last: Option<(Vec<u8>, i64)> = None;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= page@.len(),
            project == coordinate_of(position),
            ordered(previous(prior), page@, project, i as int),
            match last {
                None => i == 0,
                Some((key, start)) => i > 0 && (key@, start) == project(page@[i - 1]),
            },
            forall|item: &T| #[trigger] position.requires((item,)),
            forall|item: &T, value: (Vec<u8>, i64)| #[trigger] position.ensures((item,), value)
                ==> project(*item) == (value.0@, value.1),
        decreases page@.len() - i,
    ))]
    while i < page.len() {
        let item = &page[i];
        let (key, start) = position(item);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(position.ensures((item,), (key, start)));
            assert(project(page@[i as int]) == (key@, start));
        }
        let forward = match &last {
            Some((bound, at)) => precedes(bound.as_slice(), *at, key.as_slice(), start),
            None => match prior {
                Some((bound, at)) => precedes(bound, at, key.as_slice(), start),
                None => true,
            },
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(forward == advances(previous(prior), page@, project, i as int));
            if !forward {
                assert(!ordered(previous(prior), page@, project, page@.len() as int));
            }
        }
        if !forward { return End::Invalid; }
        last = Some((key, start));
        i += 1;
    }
    if !more { return End::Complete; }
    match last {
        Some((key, start)) => End::More(key, start, end),
        None => End::Invalid,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
/// The arithmetic of a complete response, including the ordinal actually
/// returned to the next reader. Coordinates are checked independently.
// lean-link: contributor_page = RTDB.Read.Contributors.Cursor.progress
pub open spec fn progress(
    after: Option<u64>, returned: nat, count: u64, next: Option<u64>,
) -> bool {
    let start = match after { Some(n) => n, None => 0u64 };
    let end = start as int + returned as int;
    (after is None || (0 < start && start < count))
        && match next {
            None => end == count,
            Some(n) => returned > 0 && end == n && n < count,
        }
}

pub closed spec fn admitted<T>(
    count: u64, after: Option<&Position>, page: Seq<T>, next: Option<&Position>, project: Projection<T>,
) -> bool {
    let prior = match after { Some(at) => Some((at.key@, at.valid_from)), None => None };
    let start = match after { Some(at) => Some(at.delivered), None => None };
    let resume = match next { Some(at) => Some(at.delivered), None => None };
    &&& page.len() <= PAGE_OCCURRENCES
    &&& progress(start, page.len(), count, resume)
    &&& ordered(prior, page, project, page.len() as int)
    &&& match next {
        None => true,
        Some(at) => (at.key@, at.valid_from) == project(page.last()),
    }
}
}

/// Check a projected page against the sender's boundary rules. The reader
/// separately checks each row's eligibility and the original selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] position.requires((item,)),
        forall|item: &T, value: (Vec<u8>, i64)| #[trigger] position.ensures((item,), value)
            ==> coordinate_of(position)(*item) == (value.0@, value.1),
    ensures out == admitted(count, after, page@, next, coordinate_of(position)),
))]
pub fn admits_page<T, P>(
    count: u64, after: Option<&Position>, page: &[T], next: Option<&Position>, position: P,
) -> bool
where
    P: Fn(&T) -> (Vec<u8>, i64),
{
    if page.len() > PAGE_OCCURRENCES { return false; }
    let (prior, reported) = match after {
        Some(at) => (Some((at.key.as_slice(), at.valid_from)), Some(at.delivered)),
        None => (None, None),
    };
    let Some(delivered) = initial(count, reported) else { return false };
    let end = finish(count, delivered, prior, page, next.is_some(), position);
    match (end, next) {
        (End::Complete, None) => true,
        (End::More(key, start, n), Some(at)) => {
            let same = key == at.key;
            #[cfg(verus_keep_ghost)]
            proof! {
                if same { assert(key@ =~= at.key@); }
                assert(same == (key@ == at.key@));
            }
            n == at.delivered && start == at.valid_from && same
        }
        _ => false,
    }
}
