//! Which neighbours of one date become one file, where a merge ends a dated output, and which full file is rewritten alone.
//!
//! Without an end to this, neighbours of like size would merge again and again, until one file held all rows of its date. So a
//! file that has reached the target size is full, and is merged with no neighbour again. A merge that deals its rows out by date
//! ends an output that has reached the target, and begins another of that date. The erase itself takes its rows out of every
//! file, of whatever size and form. What stays is that the catalog holds the file for older than the erase, and such a file leaves
//! for the cold archive only once every such erase answered that the file holds none of its rows (`offload_step`). A merge ends
//! the wait of a small file that an erase patched, and a full cold one is rewritten alone. Verus area `merge_target`.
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

/// The planner and writer use the same size limit even before a promotion time is available.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    configured matches Some(bytes) ==> out == bytes,
    configured is None ==> out == default_bytes,
))]
pub(crate) fn target_bytes(configured: Option<u64>, default_bytes: u64) -> u64 {
    match configured {
        Some(bytes) => bytes,
        None => default_bytes,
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

/// Whether a dated output whose rows take `bytes` takes the rows of one more task. An empty one always does, so a merge goes on
/// under any target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes == 0 || bytes < target)))]
pub(crate) fn takes_another_task(bytes: u64, target: u64) -> bool {
    bytes == 0 || bytes < target
}

/// Whether a file that is older than the last erase of its table is rewritten alone. Only a file that an erase patched is: the
/// others hold no row that it named, and each erase of the table would have them all written again. A smaller file waits for a
/// merge, and a warm one for its cold form, if the database has a cold tier. Neither holds an erased row while it waits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (older && patched && cold && size >= target)))]
pub(crate) fn rewritten_alone(older: bool, patched: bool, cold: bool, size: u64, target: u64) -> bool {
    older && patched && cold && size >= target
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
    fn only_a_full_cold_file_that_an_erase_patched_is_rewritten_alone() {
        assert!(rewritten_alone(true, true, true, 20, 20));
        assert!(!rewritten_alone(false, true, true, 20, 20) && !rewritten_alone(true, false, true, 20, 20));
        assert!(!rewritten_alone(true, true, false, 20, 20) && !rewritten_alone(true, true, true, 19, 20));
    }

    #[test]
    fn a_dated_output_ends_at_the_target_and_never_before_its_first_row() {
        assert!(takes_another_task(19, 20) && !takes_another_task(20, 20) && !takes_another_task(21, 20));
        assert!(takes_another_task(0, 0) && !takes_another_task(1, 0));
    }
}
