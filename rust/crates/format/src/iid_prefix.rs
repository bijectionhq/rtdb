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
