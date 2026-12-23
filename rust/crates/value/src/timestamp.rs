#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Signed microseconds since the Unix epoch, with the extrema reserved as unbounded endpoints.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
// lean-link: witnessed_floor
// lean-link: window_opening
// lean-link: head_compaction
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
}
