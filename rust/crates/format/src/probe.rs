//! Fixed-width probes. Only complete arrays enter the architecture-specific kernels.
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

#[inline]
pub(crate) fn equal16(a: &[u8; 16], b: &[u8; 16]) -> bool {
    // SAFETY: both unaligned loads have exactly 16 readable bytes.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::*;
        let x = _mm_loadu_si128(a.as_ptr().cast());
        let y = _mm_loadu_si128(b.as_ptr().cast());
        _mm_movemask_epi8(_mm_cmpeq_epi8(x, y)) == 0xffff
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    // SAFETY: both loads have exactly 16 readable bytes.
    unsafe {
        use core::arch::aarch64::*;
        vminvq_u8(vceqq_u8(vld1q_u8(a.as_ptr()), vld1q_u8(b.as_ptr()))) == 255
    }
    #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_feature = "neon"))))]
    { a == b }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
// SAFETY: the caller has seen that the processor has AVX2.
unsafe fn equal_avx2(a: &[u8; 32], b: &[u8; 32]) -> bool {
    use core::arch::x86_64::*;
    // SAFETY: each array covers a complete unaligned vector.
    let x = unsafe { _mm256_loadu_si256(a.as_ptr().cast()) };
    // SAFETY: as above.
    let y = unsafe { _mm256_loadu_si256(b.as_ptr().cast()) };
    _mm256_movemask_epi8(_mm256_cmpeq_epi8(x, y)) == -1
}

#[inline]
pub(crate) fn equal_tag(a: &[u8; 32], b: &[u8; 32]) -> bool {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("avx2") {
        // SAFETY: dispatch checks CPU and OS support.
        return unsafe { equal_avx2(a, b) };
    }
    let (a, b) = (a.as_chunks::<16>().0, b.as_chunks::<16>().0);
    equal16(&a[0], &b[0]) && equal16(&a[1], &b[1])
}

#[inline]
fn contains8(values: &[[u8; 2]; 8], low: u16) -> bool {
    // SAFETY: the block holds eight consecutive two-byte values, with no alignment requirement.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::*;
        let x = _mm_loadu_si128(values.as_ptr().cast());
        _mm_movemask_epi8(_mm_cmpeq_epi16(x, _mm_set1_epi16(low as i16))) != 0
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    // SAFETY: the block holds 16 readable bytes.
    unsafe {
        use core::arch::aarch64::*;
        let x = vreinterpretq_u16_u8(vld1q_u8(values.as_ptr().cast()));
        vmaxvq_u16(vceqq_u16(x, vdupq_n_u16(low.to_le()))) != 0
    }
    #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_feature = "neon"))))]
    { values.contains(&low.to_le_bytes()) }
}

pub(crate) fn contains_low(values: &[[u8; 2]], low: u16) -> bool {
    let (blocks, tail) = values.as_chunks::<8>();
    let index = blocks.partition_point(|block| u16::from_le_bytes(block[7]) < low);
    match blocks.get(index) {
        Some(block) => contains8(block, low),
        None => tail.contains(&low.to_le_bytes()),
    }
}

/// Original positions in key order, grouping equal keys contiguously.
pub fn permutation<T: Ord>(keys: &[T]) -> Vec<usize> {
    let mut order: Vec<_> = (0..keys.len()).collect();
    order.sort_unstable_by_key(|&index| &keys[index]);
    order
}

/// Find the first unequal byte before comparing unsigned, big-endian keys.
#[inline]
pub(crate) fn compare16(a: &[u8; 16], b: &[u8; 16]) -> std::cmp::Ordering {
    // SAFETY: all three loads below are bounded by complete 16-byte arrays.
    #[cfg(target_arch = "x86_64")]
    let first = unsafe {
        use core::arch::x86_64::*;
        let x = _mm_loadu_si128(a.as_ptr().cast());
        let y = _mm_loadu_si128(b.as_ptr().cast());
        _mm_movemask_epi8(_mm_cmpeq_epi8(x, y)).trailing_ones() as usize
    };
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    // SAFETY: each load reads one complete 16-byte array.
    let first = unsafe {
        use core::arch::aarch64::*;
        let lanes = [0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
        let eq = vceqq_u8(vld1q_u8(a.as_ptr()), vld1q_u8(b.as_ptr()));
        vminvq_u8(vorrq_u8(eq, vld1q_u8(lanes.as_ptr()))) as usize
    };
    #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_feature = "neon"))))]
    let first = a.iter().zip(b).position(|(x, y)| x != y).unwrap_or(16);
    if first < 16 { a[first].cmp(&b[first]) } else { std::cmp::Ordering::Equal }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{intersects_iids, matching_iid_rows};
    use rtdb_value::id::Iid;

    #[test]
    fn unaligned_unsigned_prefixes_and_tags_match_scalar_order() {
        for offset in 0..32 {
            let buffer = [0x80; 63];
            let a = buffer[offset..].first_chunk::<32>().unwrap();
            for lane in 0..32 {
                for byte in [0, 0x7f, 0x80, 0x81, 255] {
                    let mut b = *a;
                    b[lane] = byte;
                    assert_eq!(equal_tag(a, &b), a == &b);
                    let x = a.first_chunk::<16>().unwrap();
                    let y = b.first_chunk::<16>().unwrap();
                    assert_eq!(compare16(x, y), x.cmp(y));
                    assert_eq!(equal16(x, y), x == y);
                }
            }
        }
    }

    #[test]
    fn bloom_blocks_cover_every_low_word_and_partial_tail() {
        let mut bytes = vec![0];
        for i in 0..4096u16 { bytes.extend_from_slice(&(i * 16 + 15).to_le_bytes()); }
        let values = bytes[1..].as_chunks::<2>().0;
        for low in 0..=u16::MAX {
            assert_eq!(contains_low(values, low), low % 16 == 15);
        }
        for len in 0..=33 {
            for low in 0..=544u16 {
                assert_eq!(contains_low(&values[..len], low), values[..len].contains(&low.to_le_bytes()));
            }
        }
    }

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
