//! Which neighbours of one date become one file, and which full file is rewritten alone.
//!
//! Without an end to this, neighbours of like size would merge again and again, until one file held all rows of its date. So a
//! file that has reached the target size is full, and is merged with no neighbour again. What a merge would have done for the
//! rows that an erase named in a full file is then done to that file alone. Verus area `merge_target`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// None of the files is full, and none has more than twice the bytes of another.
pub(crate) open spec fn alike_and_not_full(sizes: Seq<u64>, target: u64) -> bool {
    &&& forall|i: int| 0 <= i < sizes.len() ==> #[trigger] sizes[i] < target
    &&& forall|i: int, j: int| 0 <= i < sizes.len() && 0 <= j < sizes.len()
        ==> #[trigger] sizes[i] <= 2 * #[trigger] sizes[j]
}

}

/// Whether neighbours whose data files have `sizes` bytes become one file. Files of unlike size do not, because a growing file
/// would be written again with every small one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alike_and_not_full(sizes@, target)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn merge_together(sizes: &[u64], target: u64) -> bool {
    if sizes.len() == 0 { return true; }
    let (mut smallest, mut largest) = (sizes[0], sizes[0]);
    let mut read = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= read <= sizes@.len(),
            smallest <= largest,
            forall|i: int| 0 <= i < read ==> smallest <= #[trigger] sizes@[i] <= largest,
            exists|i: int| 0 <= i < read && #[trigger] sizes@[i] == smallest,
            exists|i: int| 0 <= i < read && #[trigger] sizes@[i] == largest,
        decreases sizes@.len() - read,
    ))]
    while read < sizes.len() {
        let size = sizes[read];
        if size < smallest { smallest = size; }
        if size > largest { largest = size; }
        read += 1;
    }
    largest < target && largest - smallest <= smallest
}

/// Whether a file that the last erase of its table may still have rows in is rewritten alone. Smaller files wait for a merge or
/// for their cold form, which leave the rows out as well. A full cold file has neither before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (tainted && cold && size >= target)))]
pub(crate) fn rewritten_alone(tainted: bool, cold: bool, size: u64, target: u64) -> bool {
    tainted && cold && size >= target
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbours_merge_while_they_are_alike_and_none_is_full() {
        assert!(merge_together(&[10, 20, 11, 20], 21));
        assert!(!merge_together(&[10, 20, 11, 20], 20), "one is full");
        assert!(!merge_together(&[10, 21, 11, 20], 100), "one has more than twice the bytes of another");
        assert!(merge_together(&[0, 0, 0, 0], 1));
        assert!(!merge_together(&[u64::MAX / 2, u64::MAX, u64::MAX, u64::MAX], u64::MAX));
    }

    #[test]
    fn only_a_full_cold_file_with_erased_rows_is_rewritten_alone() {
        assert!(rewritten_alone(true, true, 20, 20));
        assert!(!rewritten_alone(false, true, 20, 20) && !rewritten_alone(true, false, 20, 20) && !rewritten_alone(true, true, 19, 20));
    }
}
