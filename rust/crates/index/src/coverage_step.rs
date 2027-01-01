//! Which plan the entries of an index allow, which of its columns answers a name, and how its counts add up.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a query asks of an index.
pub enum Asked {
    Count,
    Exists,
    /// Rows with named columns.
    Rows,
}

/// Where the answer comes from.
pub enum Route {
    Count,
    Exists,
    Project,
    /// The rows of the table are fetched.
    Fetch,
}

/// The part of an entry that holds a column, and the place of the column in it.
pub enum Held {
    Partition(usize),
    Key(usize),
    Filter(usize),
}

/// Why the count of a key range cannot join a total.
pub enum CountFault {
    /// It is negative, or no `u64` holds it.
    Range,
    /// No `u64` holds the total.
    Total,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn routed(asked: Asked, answers: bool) -> Route {
    if !answers {
        Route::Fetch
    } else {
        match asked {
            Asked::Count => Route::Count,
            Asked::Exists => Route::Exists,
            Asked::Rows => Route::Project,
        }
    }
}

/// A partition goes before a key column, and a key column before a filter.
pub open spec fn first(partition: Option<usize>, key: Option<usize>, filter: Option<usize>) -> Option<Held> {
    if partition is Some {
        Some(Held::Partition(partition->0))
    } else if key is Some {
        Some(Held::Key(key->0))
    } else if filter is Some {
        Some(Held::Filter(filter->0))
    } else {
        None
    }
}

/// The entries tell a time that the table declares. One that it does not declare is the same for every row.
pub open spec fn tells_time(declared: bool, sliced: bool) -> bool { declared ==> sliced }

pub open spec fn has_time(valid_time: bool, expires: bool) -> bool { valid_time || expires }

}

/// Whether a time column can be read from the entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tells_time(declared, sliced)))]
pub(super) fn holds_time(declared: bool, sliced: bool) -> bool {
    !declared || sliced
}

/// Whether an entry gives back the named column as it was written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_name && lossless))]
pub(super) fn gives_back(same_name: bool, lossless: bool) -> bool {
    lossless && same_name
}

/// The part of an entry that a column is read from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first(partition, key, filter)))]
pub(super) fn first_held(partition: Option<usize>, key: Option<usize>, filter: Option<usize>) -> Option<Held> {
    match (partition, key, filter) {
        (Some(at), _, _) => Some(Held::Partition(at)),
        (None, Some(at), _) => Some(Held::Key(at)),
        (None, None, Some(at)) => Some(Held::Filter(at)),
        (None, None, None) => None,
    }
}

/// Whether each row version has at most one entry that can be decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_a_row && laid_out))]
pub(super) fn is_exact(one_a_row: bool, laid_out: bool) -> bool {
    laid_out && one_a_row
}

/// Whether what a table shows depends on a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_time(valid_time, expires)))]
pub(super) fn is_timed(valid_time: bool, expires: bool) -> bool {
    expires || valid_time
}

/// Whether the answer names an origin that the entries do not hold. A count and an existence name none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked is Rows && foreign))]
pub(super) fn lacks_origin(asked: Asked, foreign: bool) -> bool {
    match asked {
        Asked::Rows => foreign,
        Asked::Count | Asked::Exists => false,
    }
}

/// Where the answer comes from, given whether the entries alone give it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == routed(asked, answers)))]
pub(super) fn route(asked: Asked, answers: bool) -> Route {
    if !answers {
        return Route::Fetch;
    }
    match asked {
        Asked::Count => Route::Count,
        Asked::Exists => Route::Exists,
        Asked::Rows => Route::Project,
    }
}

/// The total with the signed count of one more key range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(sum) => 0 <= rows && sum as int == total as int + rows as int,
        Err(CountFault::Range) => rows < 0 || rows as int > u64::MAX as int,
        Err(CountFault::Total) => 0 <= rows && total as int + rows as int > u64::MAX as int,
    },
))]
pub(super) fn with_range(total: u64, rows: i128) -> Result<u64, CountFault> {
    if rows < 0 || rows > u64::MAX as i128 {
        return Err(CountFault::Range);
    }
    match total.checked_add(rows as u64) {
        Some(sum) => Ok(sum),
        None => Err(CountFault::Total),
    }
}

/// The total with one more entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(sum) => sum == total + 1,
        None => total == u64::MAX,
    },
))]
pub(super) fn with_entry(total: u64) -> Option<u64> {
    if total == u64::MAX { None } else { Some(total + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !accepted { Some(total) } else if total == u64::MAX { None } else { Some((total + 1) as u64) },
))]
pub(super) fn count_match(total: u64, accepted: bool) -> Option<u64> {
    if accepted { with_entry(total) } else { Some(total) }
}
