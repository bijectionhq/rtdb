//! Load hints and probe orders.
#![allow(unsafe_code)]

/// Hint that the caller will soon read this element.
#[inline]
pub fn prefetch_read_l1<T>(_slot: &T) {
    // SAFETY: the reference supplies a live address and neither hint writes memory.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(core::ptr::from_ref(_slot).cast());
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: as above.
    unsafe {
        core::arch::asm!("prfm pldl1keep, [{addr}]", addr = in(reg) core::ptr::from_ref(_slot),
            options(readonly, nostack, preserves_flags));
    }
}

/// Original positions in key order, grouping equal keys contiguously.
#[allow(clippy::indexing_slicing, reason = "The order holds the positions of the keys.")]
pub fn permutation<T: Ord>(keys: &[T]) -> Vec<usize> {
    let mut order: Vec<_> = (0..keys.len()).collect();
    order.sort_unstable_by_key(|&index| &keys[index]);
    order
}

#[cfg(test)]
mod tests {
    use crate::{intersects_iids, matching_iid_rows};
    use rtdb_value::id::Iid;

    #[test]
    fn sorted_leaf_merge_matches_scalar_with_gaps_and_multiple_versions() {
        let mut keys: Vec<_> = (0..4096u128).map(|i| (i / 3 * 2).to_be_bytes()).collect();
        keys.extend([[0x7f; 16], [0x80; 16], [255; 16]]);
        for n in [0, 1, 7, 16, 17, 64, 256, 1024] {
            let mut probes: Vec<_> = (0..n).map(|i| Iid(((i * 997 % 2903) as u128).to_be_bytes())).collect();
            probes.sort_unstable();
            for leaf in [&keys[..0], &keys[..1], &keys[..16], &keys[1..]] {
                let actual: Vec<_> = matching_iid_rows(leaf, &probes).collect();
                let mut expected = Vec::new();
                for (index, probe) in probes.iter().enumerate() {
                    let start = leaf.partition_point(|key| *key < probe.0);
                    let end = leaf.partition_point(|key| *key <= probe.0);
                    expected.extend((start..end).map(|row| (index, row)));
                }
                assert_eq!(actual, expected);
                assert_eq!(intersects_iids(leaf, &probes), !expected.is_empty());
            }
        }
        let probes = [Iid([0x7f; 16]), Iid([0x80; 16]), Iid::MAX];
        assert_eq!(matching_iid_rows(&keys, &probes).collect::<Vec<_>>(), [(0, 4096), (1, 4097), (2, 4098)]);
    }
}
