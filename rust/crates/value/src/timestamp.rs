#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Signed microseconds since the Unix epoch, with the extrema reserved as unbounded endpoints.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: witnessed_floor
// lean-link: window_opening
// lean-link: head_compaction
// lean-link: key_admission
pub struct Timestamp(pub i64);

impl Timestamp {
    /// Full forward distance in microseconds, zero at or past the endpoint.
    /// The two signed extrema are exactly `u64::MAX` microseconds apart.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.0 < end.0 { end.0 - self.0 } else { 0 },
    ))]
    pub fn micros_until(self, end: Self) -> u64 {
        if self.0 < end.0 { (end.0 as i128 - self.0 as i128) as u64 } else { 0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Timestamp {
    /// The microsecond after this one, or what `refuse` says of the last one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(refuse, ()),
        ensures
            self.0 < i64::MAX ==> (out matches Ok(next) && next.0 == self.0 + 1),
            self.0 == i64::MAX ==> (out matches Err(refusal) && call_ensures(refuse, (), refusal)),
    ))]
    pub fn following<E, F: FnOnce() -> E>(self, refuse: F) -> Result<Self, E> {
        if self.0 == i64::MAX { return Err(refuse()); }
        Ok(Self(self.0 + 1))
    }

    /// The microsecond after this one. The last one is the unbounded end and stays itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 < i64::MAX { self.0 + 1 } else { i64::MAX as int },
    ))]
    pub fn following_or_last(self) -> Self {
        if self.0 == i64::MAX { self } else { Self(self.0 + 1) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distance_covers_the_entire_signed_line() {
        assert_eq!(Timestamp::MIN.micros_until(Timestamp::MAX), u64::MAX);
        assert_eq!(Timestamp::MAX.micros_until(Timestamp::MIN), 0);
        assert_eq!(Timestamp::MIN.micros_until(Timestamp::MIN), 0);
        assert_eq!(Timestamp(-2).micros_until(Timestamp(1)), 3);
    }

    #[test]
    fn only_the_last_timestamp_has_none_after_it() {
        assert_eq!(Timestamp(-1).following(|| ()), Ok(Timestamp(0)));
        assert_eq!(Timestamp::MAX.following(|| ()), Err(()));
        assert_eq!(Timestamp(-1).following_or_last(), Timestamp(0));
        assert_eq!(Timestamp::MAX.following_or_last(), Timestamp::MAX);
    }
}
