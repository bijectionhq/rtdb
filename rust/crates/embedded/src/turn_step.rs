//! Read, submission and maintenance decisions for one embedded turn.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Delivery<E> {
    Current,
    Recheck(Option<E>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match maintenance {
        Ok(false) => out is Current,
        Ok(true) => out == Delivery::<E>::Recheck(None),
        Err(error) => out == Delivery::Recheck(Some(error)),
    },
))]
pub(crate) fn delivery<E>(maintenance: Result<bool, E>) -> Delivery<E> {
    match maintenance {
        Ok(false) => Delivery::Current,
        Ok(true) => Delivery::Recheck(None),
        Err(error) => Delivery::Recheck(Some(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    now > cut ==> out == now,
    now <= cut && cut < i64::MAX ==> out == cut + 1,
    cut == i64::MAX ==> out == cut,
))]
pub(crate) fn after_cut(now: i64, cut: i64) -> i64 {
    if now > cut { now } else if cut == i64::MAX { cut } else { cut + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (queries == 0 && unasked && !historical)
))]
pub(crate) fn empty_read(queries: usize, unasked: bool, historical: bool) -> bool {
    queries == 0 && unasked && !historical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (asks == 0 && head && unchecked && !record && !versions)
))]
pub(crate) fn cut_only(asks: usize, head: bool, unchecked: bool, record: bool, versions: bool) -> bool {
    asks == 0 && head && unchecked && !record && !versions
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!continuation && !section)))]
pub(crate) fn borrow_query(continuation: bool, section: bool) -> bool {
    !continuation && !section
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (index < number)))]
pub(crate) fn resumed_before(index: usize, number: usize) -> bool {
    index < number
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match candidate {
        Some((index, query)) => if index == number { out == query } else { out == original },
        None => out == original,
    },
))]
pub(crate) fn query_at<T>(number: usize, original: T, candidate: Option<(usize, T)>) -> T {
    match candidate {
        Some((index, query)) if index == number => query,
        Some(_) | None => original,
    }
}

pub(crate) enum QuerySlice {
    Empty,
    Singleton,
    Scattered,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Empty) <==> (count == 0),
    (out is Singleton) <==> (count == 1),
    (out is Scattered) <==> (count > 1),
))]
pub(crate) fn query_slice(count: usize) -> QuerySlice {
    match count {
        0 => QuerySlice::Empty,
        1 => QuerySlice::Singleton,
        _ => QuerySlice::Scattered,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> (starts && prior == usize::MAX),
    out matches Some(count) ==> count == prior + (if starts { 1int } else { 0int }),
))]
pub(crate) fn group_count(prior: usize, starts: bool) -> Option<usize> {
    if starts { prior.checked_add(1) } else { Some(prior) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (expiry <= through && beyond != Some(false))
))]
pub(crate) fn in_window(expiry: i64, through: i64, beyond: Option<bool>) -> bool {
    expiry <= through && !matches!(beyond, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match candidate {
        Some((size, bound)) => if size <= limit { out == Some(bound) } else { out is None },
        None => out is None,
    },
))]
pub(crate) fn usable_bound<T>(candidate: Option<(u64, T)>, limit: u64) -> Option<T> {
    match candidate {
        Some((size, bound)) if size <= limit => Some(bound),
        Some(_) | None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maintenance_rechecks_delivery_even_when_interrupted() {
        assert!(matches!(delivery::<u8>(Ok(false)), Delivery::Current));
        assert!(matches!(delivery::<u8>(Ok(true)), Delivery::Recheck(None)));
        assert!(matches!(delivery(Err(7)), Delivery::Recheck(Some(7))));
        assert_eq!(after_cut(9, 9), 10);
        assert_eq!(after_cut(0, i64::MAX), i64::MAX);
    }

    #[test]
    fn empty_reads_still_honor_recording_versions_and_history() {
        assert!(cut_only(0, true, true, false, false));
        assert!(!cut_only(0, true, true, true, false));
        assert!(!cut_only(0, true, true, false, true));
        assert!(!empty_read(0, true, true));
        assert!(!borrow_query(false, true));
        assert!(!borrow_query(true, false));
    }

    #[test]
    fn page_and_image_limits_include_the_boundary() {
        assert_eq!(group_count(5, false), Some(5));
        assert_eq!(group_count(usize::MAX, true), None);
        assert!(in_window(3, 3, None));
        assert!(!in_window(3, 3, Some(false)));
        assert_eq!(usable_bound(Some((5, 7)), 5), Some(7));
        assert_eq!(usable_bound(Some((6, 7)), 5), None);
    }
}
