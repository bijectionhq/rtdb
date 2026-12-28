//! The batch that holds a row of a submission, and the row's place in it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The batch and the place in it of the row at `index`. `offsets` hold the first row of each batch and at the end the count of
/// all rows, so an empty batch begins where the next one does and never holds the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some((batch, row)) => {
        &&& batch + 1 < offsets@.len()
        &&& offsets@[batch as int] + row == index
        &&& index < offsets@[batch + 1]
    },
    None => offsets@.len() == 0 || index < offsets@[0] || offsets@[offsets@.len() - 1] <= index,
}))]
pub(super) fn placed(offsets: &[usize], index: usize) -> Option<(usize, usize)> {
    if offsets.is_empty() || index < offsets[0] || offsets[offsets.len() - 1] <= index { return None; }
    let mut low = 0;
    let mut high = offsets.len() - 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            low < high < offsets@.len(),
            offsets@[low as int] <= index,
            index < offsets@[high as int],
        decreases high - low,
    ))]
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        if offsets[middle] <= index { low = middle; } else { high = middle; }
    }
    Some((low, index - offsets[low]))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn an_empty_batch_holds_no_row() {
        let offsets = [0, 0, 3, 3, 3, 5];
        assert_eq!([0, 2, 3, 4, 5].map(|index| placed(&offsets, index)),
            [Some((1, 0)), Some((1, 2)), Some((4, 0)), Some((4, 1)), None]);
        assert_eq!((placed(&[0], 0), placed(&[], 0)), (None, None));
    }
}
