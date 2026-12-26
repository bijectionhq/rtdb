//! Evidence a rebuilt file must supply before its head can forget any live version.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Shortfall { File, Sources }

/// Report a short file first, even if its sources are also unsettled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !matches_count { Err(Shortfall::File) } else if !closed { Err(Shortfall::Sources) } else { Ok(()) },
))]
pub(super) fn holds_every_row(matches_count: bool, closed: bool) -> Result<(), Shortfall> {
    if !matches_count { return Err(Shortfall::File); }
    if !closed { return Err(Shortfall::Sources); }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 0))]
pub(super) fn has_no_row(count: u32) -> bool { count == 0 }

/// Saturate the reservation instead of wrapping a large membership set into a small one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count * stride > usize::MAX { usize::MAX } else { (count * stride) as usize },
))]
pub(super) fn set_bytes(count: usize, stride: usize) -> usize {
    count.saturating_mul(stride)
}

/// None is a row above the cut. Only an actual file miss permits a mask lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(lookup, ()),
    ensures
        out is Some <==> owed,
        out matches Some(found) ==> call_ensures(lookup, (), found),
))]
pub(super) fn asks_file<F: FnOnce() -> bool>(owed: bool, lookup: F) -> Option<bool> {
    if owed { Some(lookup()) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> file == Some(false)))]
pub(super) fn asks_mask(file: Option<bool>) -> bool {
    matches!(file, Some(false))
}

/// Give the loss walk the position even when no file lookup was due.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (at, file == Some(true) || (file == Some(false) && erased)),
))]
pub(super) fn counted_at(at: u64, file: Option<bool>, erased: bool) -> (u64, bool) {
    (at, match file { None => false, Some(written) => written || erased })
}

/// Evidence for one row of the oldest-lost walk. A mask refusal must stop the walk unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(mask, ()),
    ensures
        file is None ==> out == Ok((at, false)),
        file == Some(true) ==> out == Ok((at, true)),
        out matches Ok((position, found)) ==> position == at
            && (file == Some(false) ==> call_ensures(mask, (), Ok::<bool, E>(found))),
        out matches Err(error) ==> file == Some(false) && call_ensures(mask, (), Err::<bool, E>(error)),
))]
pub(super) fn oldest_lacking<E, M: FnOnce() -> Result<bool, E>>(at: u64, file: Option<bool>, mask: M) -> Result<(u64, bool), E> {
    let erased = if asks_mask(file) {
        match mask() { Ok(erased) => erased, Err(error) => return Err(error) }
    } else { false };
    Ok(counted_at(at, file, erased))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if written { None } else { Some(at) }))]
pub(super) fn missing_time(at: u64, written: bool) -> Option<u64> {
    if written { None } else { Some(at) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::live::coverage::{lacking, rebuild_row};

    #[test]
    fn both_counts_must_close_before_the_head_is_covered() {
        assert!(matches!(holds_every_row(false, false), Err(Shortfall::File)));
        assert!(matches!(holds_every_row(true, false), Err(Shortfall::Sources)));
        assert!(holds_every_row(true, true).is_ok());
        assert!(has_no_row(0) && !has_no_row(1));
        assert_eq!(set_bytes(3, 8), 24);
        assert_eq!(set_bytes(usize::MAX, 2), usize::MAX);
        assert_eq!(missing_time(0, false), Some(0));
        assert_eq!(missing_time(5, true), None);
    }

    #[test]
    fn only_a_file_miss_through_the_cut_asks_the_mask() {
        let row = |position, written, erased| {
            let (at, owed) = rebuild_row(position, 4);
            let file = asks_file(owed, || { assert!(owed); written });
            oldest_lacking(at, file, || { assert!(owed && !written); erased })
        };
        assert_eq!(row(Some(5), false, Err(9)), Ok((5, false)));
        assert_eq!(row(Some(4), true, Err(9)), Ok((4, true)));
        assert_eq!(row(Some(4), false, Err(9)), Err(9));
        assert_eq!(row(Some(4), false, Ok(true)), Ok((4, true)));
        let (at, found) = row(None, false, Ok(false)).unwrap();
        assert_eq!(lacking(Some(3), at, 4, found), Some(0));
    }
}
