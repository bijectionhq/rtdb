//! Which parts of a filter give an interest its shape, and when it stays with the residual ones.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An interest is listed at least once.
pub(super) open spec fn listings(destinations: int) -> int { if destinations < 1 { 1 } else { destinations } }

}

/// How often an interest is listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == listings(destinations as int), out >= 1))]
pub(super) fn listed(destinations: usize) -> usize {
    if destinations == 0 { 1 } else { destinations }
}

/// The most ids that an interest is filed under, so that over all its destinations it takes no more than four postings.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 4int / listings(destinations as int)))]
pub(super) fn id_limit(destinations: usize) -> usize {
    4 / listed(destinations)
}

/// One end of a range: open where the filter gives none, and `None` where it gives one that no key can hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !given ==> out == Some(None::<T>),
        given && key is Some ==> out == Some(key),
        given && key is None ==> out is None,
))]
pub(super) fn range_end<T>(given: bool, key: Option<T>) -> Option<Option<T>> {
    if !given {
        return Some(None);
    }
    match key {
        Some(key) => Some(Some(key)),
        None => None,
    }
}

/// Both ends of a range. It is filed only where a key can hold each of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        after is Some && through is Some ==> out == Some((after->Some_0, through->Some_0)),
        after is None || through is None ==> out is None,
))]
pub(super) fn range_ends<A, B>(after: Option<A>, through: Option<B>) -> Option<(A, B)> {
    match (after, through) {
        (Some(after), Some(through)) => Some((after, through)),
        (Some(_), None) | (None, Some(_)) | (None, None) => None,
    }
}

/// A term of a filter under the name of its field. A term on another column is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures field is Some ==> out == Some((field->Some_0, value)), field is None ==> out is None,
))]
pub(super) fn field_term<N, V>(field: Option<N>, value: V) -> Option<(N, V)> {
    match field {
        Some(name) => Some((name, value)),
        None => None,
    }
}

/// What the postings pin, where nothing but ids is listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures only_ids ==> out == Some(ids), !only_ids ==> out is None,
))]
pub(super) fn pinned<I>(only_ids: bool, ids: I) -> Option<I> {
    if only_ids { Some(ids) } else { None }
}

/// The shape that a filter is filed under: its own where it has one that the index can use, and the residual one otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures shape is Some ==> out == shape->Some_0, shape is None ==> out == residual,
))]
pub(super) fn filed<S>(shape: Option<S>, residual: S) -> S {
    match shape {
        Some(shape) => shape,
        None => residual,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ids_of_an_interest_share_four_postings_among_its_destinations() {
        assert_eq!([0, 1, 2, 3, 4, 5].map(id_limit), [4, 4, 2, 1, 1, 0]);
    }

    #[test]
    fn a_range_is_filed_only_with_ends_that_a_key_can_hold() {
        assert_eq!((range_end(false, None::<u8>), range_end(true, Some(1)), range_end(true, None::<u8>)), (Some(None), Some(Some(1)), None));
        assert_eq!((range_ends(Some(1), Some(2)), range_ends(Some(1), None::<u8>)), (Some((1, 2)), None));
        assert_eq!((filed(None, 7), filed(Some(1), 7)), (7, 1));
    }
}
