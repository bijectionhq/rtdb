#![allow(unexpected_cfgs)]

//! Release a Count page only in strict storage-key and valid-start order.
//! A terminal page must reach the held cardinality exactly.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const PAGE_OCCURRENCES: usize = 128;

/// The last contributor a page delivered, in primary order: its storage key and effective valid start,
/// with the number of contributors delivered through it.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
pub struct Position {
    pub key: Vec<u8>,
    pub valid_from: i64,
    pub delivered: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Coordinate = (Seq<u8>, i64);

pub(super) open spec fn shared(a: Seq<u8>, b: Seq<u8>, stop: int) -> bool {
    0 <= stop <= a.len() && stop <= b.len()
        && forall|i: int| 0 <= i < stop ==> a[i] == b[i]
}

pub(super) open spec fn smaller(a: Coordinate, b: Coordinate, i: int) -> bool {
    if i == a.0.len() {
        i < b.0.len() || (i == b.0.len() && a.1 < b.1)
    } else {
        i < b.0.len() && a.0[i] < b.0[i]
    }
}

pub(super) open spec fn before(a: Coordinate, b: Coordinate) -> bool {
    exists|i: int| #[trigger] shared(a.0, b.0, i) && smaller(a, b, i)
}

proof fn first_difference(a: Coordinate, b: Coordinate, i: int)
    requires
        shared(a.0, b.0, i),
        i == a.0.len() || i == b.0.len() || a.0[i] != b.0[i],
    ensures before(a, b) == smaller(a, b, i),
{
    if before(a, b) {
        let j = choose|j: int| #[trigger] shared(a.0, b.0, j) && smaller(a, b, j);
        if j < i { assert(a.0[j] == b.0[j]); }
        if i < j { assert(a.0[i] == b.0[i]); }
        assert(i == j);
    }
}

}

/// Compare bytes through the first unequal byte. For equal keys the
/// signed valid start is the only tie breaker.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == before((previous@, prior_start), (key@, start)),
))]
pub(super) fn precedes(previous: &[u8], prior_start: i64, key: &[u8], start: i64) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant shared(previous@, key@, i as int),
        decreases previous@.len() - i,
    ))]
    while i < previous.len() && i < key.len() {
        if previous[i] != key[i] {
            #[cfg(verus_keep_ghost)]
            proof! { first_difference((previous@, prior_start), (key@, start), i as int); }
            return previous[i] < key[i];
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { first_difference((previous@, prior_start), (key@, start), i as int); }
    previous.len() < key.len() || (previous.len() == key.len() && prior_start < start)
}

/// A Count fragment is half-open even though the primary page boundary
/// within it is exclusive. An absent endpoint contributes no restriction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (lower matches Some(lo) ==> !before((key@, 0), (lo@, 0)))
        && (upper matches Some(hi) ==> before((key@, 0), (hi@, 0)))
    ),
))]
pub(super) fn in_fragment(key: &[u8], lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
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
    with Ghost(matches): Ghost<bool>, Ghost(inside): Ghost<Result<bool, E>>,
        Ghost(origin): Ghost<Result<O, E>>
    requires
        readable ==> select.requires((&row,)),
        readable ==> forall|value: bool| #[trigger] select.ensures((&row,), value) ==> value == matches,
        readable && matches ==> fragment.requires((&row,)),
        readable && matches ==> forall|value: Result<bool, E>| #[trigger] fragment.ensures((&row,), value)
            ==> value == inside,
        readable && matches && inside == Ok(true) ==> identify.requires(()),
        readable && matches && inside == Ok(true) ==> forall|value: Result<O, E>|
            #[trigger] identify.ensures((), value) ==> value == origin,
    ensures
        final(rows)@ == match origin {
            Ok(id) if readable && matches && inside == Ok(true) => old(rows)@.push((row, Some(id))),
            _ => old(rows)@,
        },
        out == if !readable || !matches { Ok(()) } else {
            match inside {
                Err(error) => Err(error),
                Ok(false) => Ok(()),
                Ok(true) => match origin { Ok(_) => Ok(()), Err(error) => Err(error) },
            }
        },
))]
pub(super) fn collect<T, O, E, S, F, V>(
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
pub(super) fn initial(count: u64, prior: Option<u64>) -> Option<u64> {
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
pub(super) fn spend(remaining: u64, cost: u64) -> Option<u64> {
    remaining.checked_sub(cost)
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Measure<T, E> = spec_fn(T) -> Result<u64, E>;

/// Consume successive measured occurrences. The first failing measurement
/// is observable only if the occurrence limit has not already stopped us.
pub(super) open spec fn measured<T, E>(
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
    with Ghost(cost): Ghost<Measure<T, E>>
    requires
        forall|item: &T| #[trigger] measure.requires((item,)),
        forall|item: &T, value: Result<u64, E>| #[trigger] measure.ensures((item,), value)
            ==> cost(*item) == value,
    ensures
        out == measured(rows@, cost, limit, limit, 0),
        out matches Ok(Some((taken, bytes))) ==> (
            taken <= rows@.len() && taken <= PAGE_OCCURRENCES && bytes <= limit
            && (taken == 0 <==> rows@.len() == 0)
        ),
))]
pub(super) fn fill<T, E, M>(rows: &[T], limit: u64, measure: M) -> Result<Option<(usize, u64)>, E>
where
    M: Fn(&T) -> Result<u64, E>,
{
    let mut remaining = limit;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows@.len(), i <= PAGE_OCCURRENCES, remaining <= limit,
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
        proof! { assert(measure.ensures((row,), result)); }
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
    Ok(Some((i, limit - remaining)))
}

pub(super) enum End {
    Invalid,
    Complete,
    More(Vec<u8>, i64, u64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Projection<T> = spec_fn(T) -> Coordinate;

pub(super) open spec fn previous(prior: Option<(&[u8], i64)>) -> Option<Coordinate> {
    match prior {
        None => None,
        Some((key, start)) => Some((key@, start)),
    }
}

pub(super) open spec fn advances<T>(
    prior: Option<Coordinate>, page: Seq<T>, project: Projection<T>, i: int,
) -> bool {
    if i == 0 {
        prior matches Some(bound) ==> before(bound, project(page[i]))
    } else {
        before(project(page[i - 1]), project(page[i]))
    }
}

pub(super) open spec fn ordered<T>(
    prior: Option<Coordinate>, page: Seq<T>, project: Projection<T>, n: int,
) -> bool {
    forall|i: int| 0 <= i < n ==> #[trigger] advances(prior, page, project, i)
}

}

/// Check the payload that will leave the process, including the boundary
/// with the previous page. Only its last actual coordinate may be echoed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(project): Ghost<Projection<T>>
    requires
        forall|item: &T| #[trigger] position.requires((item,)),
        forall|item: &T, value: (Vec<u8>, i64)| #[trigger] position.ensures((item,), value)
            ==> project(*item) == (value.0@, value.1),
    ensures
        !(out is Invalid) <==> (
            ordered(previous(prior), page@, project, page@.len() as int)
            && if more { 0 < page@.len() && delivered + page@.len() < count }
                else { delivered + page@.len() == count }
        ),
        out is Complete ==> !more,
        out matches End::More(key, start, n) ==> (
            more && page@.len() > 0 && (key@, start) == project(page@.last())
            && n as int == delivered + page@.len() && delivered < n < count
        ),
))]
pub(super) fn finish<T, P>(
    count: u64, delivered: u64, prior: Option<(&[u8], i64)>, page: &[T], more: bool, position: P,
) -> End
where
    P: Fn(&T) -> (Vec<u8>, i64),
{
    let Some(end) = through(count, delivered, page.len() as u64, more) else { return End::Invalid };
    let mut last: Option<(Vec<u8>, i64)> = None;
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= page@.len(),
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
    with Ghost(project): Ghost<Projection<T>>
    requires
        forall|item: &T| #[trigger] position.requires((item,)),
        forall|item: &T, value: (Vec<u8>, i64)| #[trigger] position.ensures((item,), value)
            ==> project(*item) == (value.0@, value.1),
    ensures out == admitted(count, after, page@, next, project),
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
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(project) }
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
