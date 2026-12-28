//! What a join may ask for, which rows it holds, and where its answer ends.
//!
//! `verification/verus/w39_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn lesser(a: int, b: int) -> int { if a < b { a } else { b } }

pub open spec fn turned(descending: bool, order: Ordering) -> Ordering {
    match order {
        Ordering::Less => if descending { Ordering::Greater } else { Ordering::Less },
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => if descending { Ordering::Less } else { Ordering::Greater },
    }
}

/// The joined relation of a number, where 0 is the base.
pub open spec fn joined(relation: usize) -> Option<usize> {
    if relation == 0 { None } else { Some((relation - 1) as usize) }
}

pub open spec fn full(bytes: u64, most: u64, shown: usize, limit: usize) -> bool {
    (bytes > most && shown > 0) || shown >= limit
}
}

/// Whether a part of the query names at least one thing and no more than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= count <= most))]
pub(super) fn is_bounded(count: usize, most: usize) -> bool {
    count >= 1 && count <= most
}

pub(super) enum AnswerBound {
    Rows,
    Columns,
}

/// Check the row bound first, including when both dimensions are invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Err(AnswerBound::Rows)) <==> (rows == 0 || rows > max_rows),
    (out == Err(AnswerBound::Columns)) <==> (1 <= rows <= max_rows && (width == 0 || width > max_columns)),
    (out is Ok) <==> (1 <= rows <= max_rows && 1 <= width <= max_columns),
))]
pub(super) fn answer_bounds_step(rows: usize, max_rows: usize, width: usize, max_columns: usize) -> Result<(), AnswerBound> {
    if !is_bounded(rows, max_rows) { return Err(AnswerBound::Rows); }
    if !is_bounded(width, max_columns) { return Err(AnswerBound::Columns); }
    Ok(())
}

/// Rank adds a column to the answer but never to the partition or ordering inputs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ranked && columns < usize::MAX ==> out == columns + 1,
    !ranked || columns == usize::MAX ==> out == columns,
))]
pub(super) fn window_width_step(columns: usize, ranked: bool) -> usize {
    if ranked && columns < usize::MAX { columns + 1 } else { columns }
}

/// Charge one extra value per stored ranked entry before expanding its copies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ranked ==> out == Some((rank, value_bytes)),
    !ranked ==> out is None,
))]
pub fn rank_step(ranked: bool, rank: i64, value_bytes: u64) -> Option<(i64, u64)> {
    if ranked { Some((rank, value_bytes)) } else { None }
}

/// Whether `keys` order keys, of which `distinct` differ and `last` is the greatest, name columns of an answer of `width`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> distinct == keys && (last matches Some(at) ==> at < width),
))]
pub(super) fn orders_each_once(distinct: usize, keys: usize, last: Option<usize>, width: usize) -> bool {
    distinct == keys && match last {
        Some(at) => at < width,
        None => true,
    }
}

/// Where a relation stands among the joins, or none for the base.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == joined(relation)))]
pub fn joined_at(relation: usize) -> Option<usize> {
    if relation == 0 { None } else { Some(relation - 1) }
}

/// The number of the relation that the join at `at` adds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    at < usize::MAX ==> joined(out) == Some(at),
    at == usize::MAX ==> out == usize::MAX,
))]
pub fn relation_of(at: usize) -> usize {
    if at < usize::MAX { at + 1 } else { at }
}

/// Whether a page goes on from where it was asked to begin, and so never ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> resumes && same))]
pub fn is_stalled(resumes: bool, same: bool) -> bool {
    resumes && same
}

/// Whether a column is of the partner that the last join matched, and not of the tuple before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> last == Some(relation)))]
pub fn is_of_partner(relation: usize, last: Option<usize>) -> bool {
    match last {
        Some(at) => at == relation,
        None => false,
    }
}

/// The rows up to the end of the answer, and one more, which says whether any follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == lesser(skip + limit + 1, usize::MAX as int)))]
pub fn wanted(skip: usize, limit: usize) -> usize {
    if limit == usize::MAX || skip > usize::MAX - 1 - limit { usize::MAX } else { skip + limit + 1 }
}

/// Whether so many rows are held that those behind the wanted ones have to go.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> rows >= least && rows >= lesser(2 * wanted, usize::MAX as int),
))]
pub fn has_to_settle(rows: usize, wanted: usize, least: usize) -> bool {
    let twice = if wanted > usize::MAX / 2 { usize::MAX } else { wanted * 2 };
    rows >= twice && rows >= least
}

/// How many of the ordered rows stay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == lesser(wanted as int, rows as int)))]
pub fn kept_rows(wanted: usize, rows: usize) -> usize {
    if wanted < rows { wanted } else { rows }
}

/// Whether the answer ends ahead of a row with which it would hold `bytes`. A row larger than that stands alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> full(bytes, most, shown, limit)))]
pub fn ends_answer(bytes: u64, most: u64, shown: usize, limit: usize) -> bool {
    (bytes > most && shown > 0) || shown >= limit
}

/// The order of two values in the direction that was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turned(descending, order)))]
pub fn directed(descending: bool, order: Ordering) -> Ordering {
    if !descending { return order; }
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// Whether a refusal is of the join itself, which would need as much memory again, and not of a host short of it now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exhausted && !by_host))]
pub fn is_over_account(exhausted: bool, by_host: bool) -> bool {
    exhausted && !by_host
}
