//! Comparison of values and ties at an ordered row cursor.

use std::cmp::Ordering;

use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn reversed(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// A comparison of position values so far, after the next pair compares as `next`.
pub open spec fn refined(settled: Ordering, next: Ordering, descending: bool) -> Ordering {
    if settled != Ordering::Equal { settled } else if descending { reversed(next) } else { next }
}

/// Whether a row comes after a position, given how its values compare with the position's.
pub open spec fn comes_after(values: Ordering, place: (Seq<u8>, Option<Seq<u8>>), start: (i64, Option<i64>)) -> bool {
    values == Ordering::Greater || (values == Ordering::Equal && match place.1 {
        None => false,
        Some(at) => lex::before(at, place.0)
            || (place.0 == at && match start.1 { None => false, Some(from) => start.0 > from }),
    })
}
}

/// Extends the comparison of two positions by their next value. The first difference decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == refined(settled, next, descending)))]
pub(crate) fn refine(settled: Ordering, next: Ordering, descending: bool) -> Ordering {
    match settled {
        Ordering::Equal => if descending {
            match next {
                Ordering::Less => Ordering::Greater,
                Ordering::Equal => Ordering::Equal,
                Ordering::Greater => Ordering::Less,
            }
        } else {
            next
        },
        decided => decided,
    }
}

/// Whether a row comes after a row cursor, given how its order values and id compare with the cursor's.
/// Tied rows follow by place and then by valid start, ascending in either page direction.
/// A cursor without a place or without a start excludes the whole tie at that point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == comes_after(values, (place.0@, match place.1 { Some(at) => Some(at@), None => None }), start),
))]
pub(crate) fn row_follows(values: Ordering, place: (&[u8], Option<&[u8]>), start: (i64, Option<i64>)) -> bool {
    match values {
        Ordering::Greater => true,
        Ordering::Less => false,
        Ordering::Equal => match place.1 {
            None => false,
            Some(at) => match lex::compare(place.0, at) {
                Ordering::Greater => true,
                Ordering::Less => false,
                Ordering::Equal => match start.1 {
                    None => false,
                    Some(from) => start.0 > from,
                },
            },
        },
    }
}
