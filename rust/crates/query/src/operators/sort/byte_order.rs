//! Stable most-significant-byte ordering for one large text or binary key.
//! Each pass separates NULL, the end of a value and all 256 possible next bytes.
//! Only values sharing a real byte can need another pass.

use super::flat_order_step::{
    BucketWork, bucket_work, byte_bucket, common_bytes, compare_suffixes, remaining_skew,
    terminal_bucket,
};

/// The caller supplies the rows of one tied group or the entire block.
pub(super) fn reorder<E>(
    cells: &[Option<&[u8]>], order: &mut [usize], scratch: &mut [usize],
    descending: bool, nulls_first: bool, check: impl Fn() -> Result<(), E>,
) -> Result<bool, E> {
    let mut keys = ByteKeys { cells, descending, nulls_first, check, skew_budget: order.len() };
    Ok(matches!(keys.partition(order, scratch, 0)?, Progress::Ordered))
}

struct ByteKeys<'a, C> {
    cells: &'a [Option<&'a [u8]>],
    descending: bool,
    nulls_first: bool,
    check: C,
    skew_budget: usize,
}

enum Progress { Ordered, Skewed }

// Every partition is a permutation of some input ordinals. Its prefix is
// present in every cell, and every scatter writes one slot per counted row.
#[allow(clippy::indexing_slicing, reason = "The initial ordinals and each counted partition stay within the input and scratch slices.")]
impl<E, C: Fn() -> Result<(), E>> ByteKeys<'_, C> {
    #[inline]
    fn bucket(&self, row: usize, prefix: usize) -> usize {
        let next = self.cells[row].map(|bytes| bytes.get(prefix).copied());
        byte_bucket(next, self.descending, self.nulls_first)
    }

    fn skip_common(&self, order: &[usize], start: usize) -> Result<usize, E> {
        let suffix = |row: usize| self.cells[row].and_then(|bytes| bytes.get(start..)).unwrap_or_default();
        let mut common = suffix(order[0]);
        for chunk in order.chunks(1024) {
            (self.check)()?;
            for &row in chunk {
                let value = suffix(row);
                if !value.starts_with(common) {
                    let matched = common_bytes(common, value);
                    common = &common[..matched];
                }
                if common.is_empty() { return Ok(start); }
            }
        }
        Ok(start + common.len())
    }

    fn partition(&mut self, mut order: &mut [usize], mut scratch: &mut [usize], mut prefix: usize) -> Result<Progress, E> {
        let null = byte_bucket(None, self.descending, self.nulls_first);
        let end = byte_bucket(Some(None), self.descending, self.nulls_first);
        let terminal = |slot| terminal_bucket(slot, null, end);
        loop {
            if compare_suffixes(order.len()) {
                (self.check)()?;
                // Only real bytes recurse. Equal suffixes keep their prior order.
                let suffix = |row: usize| self.cells[row].map(|bytes| &bytes[prefix..]);
                super::insertion(order, |a, b| {
                    let by_value = suffix(a).cmp(&suffix(b));
                    Ok(if self.descending { by_value.reverse() } else { by_value })
                })?;
                return Ok(Progress::Ordered);
            }

            let mut offsets = [0usize; 258];
            for chunk in order.chunks(1024) {
                (self.check)()?;
                for &row in chunk { offsets[self.bucket(row, prefix)] += 1; }
            }
            let first = self.bucket(order[0], prefix);
            if offsets[first] == order.len() {
                if terminal(first) { return Ok(Progress::Ordered); }
                prefix = self.skip_common(order, prefix + 1)?;
                continue;
            }

            // Successively longer prefixes can leave almost the entire group to
            // scan again. Bound that extra work across the block so a small
            // unbalanced bucket can finish without restarting the whole sort.
            let mut total = 0;
            let mut largest = 0;
            // Short text partitions often cover only a few adjacent symbols.
            // Neither empty edge of the alphabet can receive a row.
            let low = offsets.iter().position(|&n| n != 0).unwrap_or(first);
            let high = offsets.iter().rposition(|&n| n != 0).unwrap_or(first);
            for (slot, count) in offsets[low..=high].iter_mut().enumerate() {
                let slot = low + slot;
                let size = *count;
                if !terminal(slot) { largest = largest.max(size); }
                *count = total;
                total += size;
            }
            let Some(left) = remaining_skew(self.skew_budget, order.len(), largest) else { return Ok(Progress::Skewed) };
            self.skew_budget = left;
            for chunk in order.chunks(1024) {
                (self.check)()?;
                for &row in chunk {
                    let dest = &mut offsets[self.bucket(row, prefix)];
                    scratch[*dest] = row;
                    *dest += 1;
                }
            }
            order.copy_from_slice(scratch);

            // Recurse only into buckets no larger than half the current slice.
            // Reuse this frame for the one possible larger bucket.
            prefix += 1;
            let mut large = None;
            let mut from = 0;
            for (slot, &to) in offsets[low..=high].iter().enumerate() {
                let slot = low + slot;
                match bucket_work(to - from, order.len(), terminal(slot)) {
                    BucketWork::Done => {}
                    BucketWork::Tail => large = Some(from..to),
                    BucketWork::Recurse => {
                        if let Progress::Skewed = self.partition(&mut order[from..to], &mut scratch[from..to], prefix)? {
                            return Ok(Progress::Skewed);
                        }
                    }
                }
                from = to;
            }
            let Some(tail) = large else { return Ok(Progress::Ordered) };
            order = &mut order[tail.clone()];
            scratch = &mut scratch[tail];
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, cmp::Ordering};

    fn try_order<E>(
        cells: &[Option<&[u8]>], descending: bool, nulls_first: bool, check: impl Fn() -> Result<(), E>,
    ) -> Result<Option<Vec<usize>>, E> {
        let mut order: Vec<_> = (0..cells.len()).collect();
        let mut scratch = vec![0; cells.len()];
        Ok(reorder(cells, &mut order, &mut scratch, descending, nulls_first, check)?.then_some(order))
    }

    #[test]
    fn bytes_preserve_occurrences_prefixes_and_null_placement() {
        let input: Vec<_> = (0..8192usize).map(|i| {
            let code = i.wrapping_mul(4051) % 8192;
            let mut value = vec![b'x'; 128];
            match code % 19 {
                0 => return None,
                1 => value.clear(),
                2 => {}
                3 => value.push(0),
                4 => value.extend([0, 0]),
                5 => value.extend([0, 255]),
                _ => value.extend([code as u8, (code % 3) as u8]),
            }
            Some(value)
        }).collect();
        let cells: Vec<_> = input.iter().map(Option::as_deref).collect();
        for descending in [false, true] {
            for nulls_first in [false, true] {
                let mut expected = (0..cells.len()).collect::<Vec<_>>();
                expected.sort_by(|&a, &b| match (cells[a], cells[b]) {
                    (Some(a), Some(b)) => if descending { b.cmp(a) } else { a.cmp(b) },
                    (None, None) => Ordering::Equal,
                    (None, _) => if nulls_first { Ordering::Less } else { Ordering::Greater },
                    (_, None) => if nulls_first { Ordering::Greater } else { Ordering::Less },
                });
                let actual = try_order(&cells, descending, nulls_first, || Ok::<_, ()>(())).unwrap();
                assert_eq!(actual, Some(expected));
            }
        }
    }

    #[test]
    fn narrow_alphabets_keep_their_absolute_slots_in_both_directions() {
        let input: Vec<_> = (0..4096usize).map(|i| {
            let code = (i * 197) % 521;
            format!("group-{:03}", code)
        }).collect();
        let cells: Vec<_> = input.iter().map(|value| Some(value.as_bytes())).collect();
        for descending in [false, true] {
            let mut expected = (0..cells.len()).collect::<Vec<_>>();
            expected.sort_by(|&a, &b| if descending { input[b].cmp(&input[a]) } else { input[a].cmp(&input[b]) });
            let actual = try_order(&cells, descending, false, || Ok::<_, ()>(())).unwrap();
            assert_eq!(actual, Some(expected));
        }
    }

    #[test]
    fn one_small_group_of_nested_prefixes_fits_the_block_budget() {
        let input: Vec<_> = (0..4096usize).map(|i| {
            if i < 64 { vec![0; i + 1] } else { vec![1 + (i % 255) as u8] }
        }).collect();
        let cells: Vec<_> = input.iter().map(|value| Some(value.as_slice())).collect();
        let mut expected = (0..input.len()).collect::<Vec<_>>();
        expected.sort_by_key(|&row| &input[row]);
        assert_eq!(try_order(&cells, false, false, || Ok::<_, ()>(())), Ok(Some(expected)));
    }

    #[test]
    fn successively_longer_prefixes_return_to_comparison_sort_and_cancellation_stops_the_pass() {
        let text = [0; 256];
        let cells: Vec<_> = (0..4096).map(|i| Some(&text[..i % text.len()])).collect();
        assert_eq!(try_order(&cells, false, false, || Ok::<_, ()>(())), Ok(None));
        let checks = Cell::new(0);
        let stopped = try_order(&cells, false, false, || {
            checks.set(checks.get() + 1);
            if checks.get() == 5 { Err(()) } else { Ok(()) }
        });
        assert_eq!(stopped, Err(()));
        assert_eq!(checks.get(), 5);
    }
}
