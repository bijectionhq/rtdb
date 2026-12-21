use rtdb_value::id::Iid;

/// How many leading bytes of an `iid` a file's summary records.
pub const IID_PREFIX_BYTES: usize = 4;

/// The `iid` range a file's summary records, each end cut to its first [`IID_PREFIX_BYTES`].
/// The catalog holds a file's descriptor, so it holds only these prefixes; the full `iid`s stay in the sealed meta file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IidPrefixRange {
    first: [u8; IID_PREFIX_BYTES],
    last: [u8; IID_PREFIX_BYTES],
}

fn iid_prefix(iid: Iid) -> [u8; IID_PREFIX_BYTES] {
    iid.0[..IID_PREFIX_BYTES].try_into().expect("an iid is longer than its prefix")
}

impl IidPrefixRange {
    /// The range of a file holding the `iid`s `a` and `b` and none outside them.
    pub fn covering(a: Iid, b: Iid) -> Self { Self { first: iid_prefix(a.min(b)), last: iid_prefix(a.max(b)) } }

    /// The range whose ends are the prefixes `first` and `last`; `None` when `first` is above `last`.
    pub fn from_prefixes(first: [u8; IID_PREFIX_BYTES], last: [u8; IID_PREFIX_BYTES]) -> Option<Self> {
        (first <= last).then_some(Self { first, last })
    }

    /// The prefixes of the range's lowest and highest `iid`.
    pub fn prefixes(self) -> ([u8; IID_PREFIX_BYTES], [u8; IID_PREFIX_BYTES]) { (self.first, self.last) }

    pub fn join(self, other: Self) -> Self { Self { first: self.first.min(other.first), last: self.last.max(other.last) } }

    /// Whether a file of this range may hold `iid`.
    pub fn may_hold(self, iid: Iid) -> bool { (self.first..=self.last).contains(&iid_prefix(iid)) }

    /// The widest inclusive `iid` bounds the prefixes admit.
    pub fn bounds(self) -> (Iid, Iid) {
        let (mut lower, mut upper) = ([0; 16], [u8::MAX; 16]);
        lower[..IID_PREFIX_BYTES].copy_from_slice(&self.first);
        upper[..IID_PREFIX_BYTES].copy_from_slice(&self.last);
        (Iid(lower), Iid(upper))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_is_built_from_ordered_prefixes_and_gives_them_back() {
        let range = IidPrefixRange::from_prefixes([2; IID_PREFIX_BYTES], [9; IID_PREFIX_BYTES]).unwrap();
        assert_eq!(range.prefixes(), ([2; IID_PREFIX_BYTES], [9; IID_PREFIX_BYTES]));
        assert_eq!(range, IidPrefixRange::covering(Iid([9; 16]), Iid([2; 16])));
        assert_eq!(IidPrefixRange::from_prefixes([9; IID_PREFIX_BYTES], [2; IID_PREFIX_BYTES]), None);
    }
}

/// Returns (probe index, leaf row) for every version matching a strictly increasing probe set.
/// Both inputs use unsigned byte order. Skip sparse gaps by bisecting only the unvisited suffix.
pub fn matching_iid_rows<'a>(
    keys: &'a [[u8; 16]], probes: &'a [Iid],
) -> impl Iterator<Item = (usize, usize)> + 'a {
    let mut cursor = 0;
    probes.iter().enumerate().flat_map(move |(index, target)| {
        if keys.len() - cursor > 16 && keys[cursor + 15] < target.0 {
            cursor += 16;
            let mut gap = 16;
            while keys.len() - cursor > gap && keys[cursor + gap] < target.0 {
                cursor += gap + 1;
                gap *= 2;
            }
            let end = keys.len().min(cursor + gap);
            cursor += keys[cursor..end].partition_point(|key| *key < target.0);
        }
        let mut start = cursor;
        while let Some(key) = keys.get(cursor) {
            if let Some(next) = keys.get(cursor + 4) {
                crate::probe::prefetch_read_l1(next);
            }
            match crate::probe::compare16(key, &target.0) {
                std::cmp::Ordering::Less => {
                    cursor += 1;
                    start = cursor;
                }
                std::cmp::Ordering::Equal => {
                    cursor += 1;
                    while keys.get(cursor).is_some_and(|key| crate::probe::equal16(key, &target.0)) {
                        cursor += 1;
                    }
                    break;
                }
                std::cmp::Ordering::Greater => break,
            }
        }
        (start..cursor).map(move |row| (index, row))
    })
}

/// Intersect a sorted membership block with a sorted selection spanning multiple leaves.
pub fn intersects_iids(keys: &[[u8; 16]], probes: &[Iid]) -> bool {
    let Some((first, last)) = keys.first().zip(keys.last()) else { return false };
    let start = probes.partition_point(|iid| iid.0 < *first);
    let end = start + probes[start..].partition_point(|iid| iid.0 <= *last);
    matching_iid_rows(keys, &probes[start..end]).next().is_some()
}
