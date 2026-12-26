//! The places in a text, a list or a split text that a call names. Places are counted from one, except where a base says
//! otherwise, and a place outside the value names nothing: it is never cut to a neighbour's.
//!
//! Each number comes from an integer cell of at most 64 bits. Verus area `places` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Beyond every integer cell, below as above.
pub open spec fn cell(number: int) -> bool { -0x1_0000_0000_0000_0000 <= number <= 0x1_0000_0000_0000_0000 }

/// Whether the character at the place `at` is shown after `skip` characters are left out and `take` are taken.
pub open spec fn shown(skip: usize, take: usize, at: int) -> bool { skip < at && at <= skip + take }

/// Whether the place `at` is one that a text can have.
pub open spec fn placed(at: int) -> bool { 1 <= at <= usize::MAX }

}

/// `count`, or the most that a length can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count >= 0,
    ensures out as int == if count > usize::MAX { usize::MAX as int } else { count as int },
))]
fn at_most_all(count: i128) -> usize {
    if count > usize::MAX as i128 { usize::MAX } else { count as usize }
}

/// SUBSTRING: how many characters to leave out and how many to take, or `None` for a negative length. The window starts at
/// `start`, before the text too, and a part of it that lies before the text shows nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        cell(start as int),
        length matches Some(length) ==> cell(length as int),
    ensures
        out is None <==> (length matches Some(length) && length < 0),
        out matches Some(kept) ==> forall|at: int| placed(at) ==>
            (#[trigger] shown(kept.0, kept.1, at) <==> start <= at && (length matches Some(length) ==> at < start + length)),
))]
pub fn window(start: i128, length: Option<i128>) -> Option<(usize, usize)> {
    let skip = at_most_all(if start > 1 { start - 1 } else { 0 });
    let Some(length) = length else { return Some((skip, usize::MAX)) };
    if length < 0 { return None; }
    let taken = if start >= 1 { length } else if length + start > 1 { length + start - 1 } else { 0 };
    Some((skip, at_most_all(taken)))
}

/// OVERLAY: how many characters stand before the new text, and how many of the old text are left out before the rest of it
/// follows. The rest starts at `start + length`, also where that lies before `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        cell(start as int),
        cell(length as int),
        start >= 1,
    ensures
        forall|at: int| #[trigger] placed(at) ==> (at <= out.0 <==> at < start),
        forall|at: int| #[trigger] placed(at) ==> (out.1 < at <==> start + length <= at),
))]
pub fn overlaid(start: i128, length: i128) -> (usize, usize) {
    let rest = start + length;
    (at_most_all(start - 1), at_most_all(if rest > 1 { rest - 1 } else { 0 }))
}

/// SPLIT_PART: the index of the field `field` of `count` fields. A negative number counts from the last field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell(field as int),
    ensures
        out matches Some(index) ==> index < count && index == if field > 0 { field - 1 } else { count + field },
        out is None ==> field == 0 || field > count || field < -count,
))]
pub fn field_index(field: i128, count: usize) -> Option<usize> {
    let fields = count as i128;
    if field > 0 {
        if field <= fields { Some((field - 1) as usize) } else { None }
    } else if field < 0 && field >= -fields {
        Some((fields + field) as usize)
    } else {
        None
    }
}

/// The index in a list of `count` elements that `subscript` names, where the first element has the number `base`.
/// The lower-bound check precedes subtraction, so this also accepts subscripts outside the range of integer cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        0 <= base <= 1,
    ensures
        out matches Some(index) ==> index < count && base + index == subscript,
        out is None ==> subscript < base || base + count <= subscript,
))]
pub fn element_index(subscript: i128, base: i128, count: usize) -> Option<usize> {
    if subscript >= base && subscript - base < count as i128 { Some((subscript - base) as usize) } else { None }
}

/// Why TRIM_ARRAY keeps nothing that it can tell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Untrimmed {
    /// The array has fewer elements than the call takes away.
    PastTheStart,
    /// A negative count makes the array longer than a list can be.
    TooLong,
}

/// TRIM_ARRAY: how many of `length` elements stay after `count` are taken from the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cell(count as int),
    ensures
        out matches Ok(kept) ==> kept == length - count,
        out == Err::<usize, Untrimmed>(Untrimmed::PastTheStart) <==> count > length,
        out == Err::<usize, Untrimmed>(Untrimmed::TooLong) ==> length - count > usize::MAX,
))]
pub fn trimmed_length(length: usize, count: i128) -> Result<usize, Untrimmed> {
    let length = length as i128;
    if count > length { return Err(Untrimmed::PastTheStart); }
    let kept = length - count;
    if kept > usize::MAX as i128 { Err(Untrimmed::TooLong) } else { Ok(kept as usize) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// (Unrun.)
    #[test]
    fn a_window_shows_the_places_that_the_call_names() {
        for start in -4..=7_i128 {
            for length in [None, Some(0), Some(1), Some(3), Some(9), Some(i128::from(i64::MAX))] {
                let (skip, take) = window(start, length).unwrap();
                let shown: Vec<i128> = (1..=5).skip(skip).take(take).collect();
                let named: Vec<i128> = (1..=5).filter(|at| start <= *at && length.is_none_or(|length| *at < start + length)).collect();
                assert_eq!(shown, named, "{start} {length:?}");
            }
        }
        assert_eq!(window(3, Some(-1)), None);
        assert_eq!(window(i128::from(u64::MAX), None), Some((usize::MAX - 1, usize::MAX)));
    }

    /// (Unrun.)
    #[test]
    fn a_place_outside_names_nothing() {
        assert_eq!((-4..=4).map(|field| field_index(field, 3)).collect::<Vec<_>>(),
            [None, Some(0), Some(1), Some(2), None, Some(0), Some(1), Some(2), None]);
        assert_eq!([0, 1, 3, 4].map(|at| element_index(at, 1, 3)), [None, Some(0), Some(2), None]);
        assert_eq!([-1, 0, 2, 3].map(|at| element_index(at, 0, 3)), [None, Some(0), Some(2), None]);
        assert_eq!(element_index(i128::MIN, 1, usize::MAX), None);
        assert_eq!(element_index(i128::MAX, 0, usize::MAX), None);
        assert_eq!([overlaid(1, 0), overlaid(3, 2), overlaid(3, -5)], [(0, 0), (2, 4), (2, 0)]);
        assert_eq!([4, 3, 0, -2].map(|count| trimmed_length(3, count)), [Err(Untrimmed::PastTheStart), Ok(0), Ok(3), Ok(5)]);
        assert_eq!(trimmed_length(usize::MAX, -1), Err(Untrimmed::TooLong));
    }
}
