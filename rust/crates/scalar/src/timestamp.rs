#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Signed microseconds since the Unix epoch, with the extrema reserved as unbounded endpoints. `timestamp_order.rs` orders them.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the number alone.")]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash))]
#[cfg_attr(all(feature = "serde", any(not(verus_keep_ghost), feature = "verus")), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, not(all(feature = "verus", feature = "serde"))), vstd::prelude::verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus", feature = "serde"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: witnessed_floor
// lean-link: window_opening
// lean-link: head_compaction
// lean-link: key_admission
pub struct Timestamp(pub i64);

/// The last timestamp has no successor.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct NoFollowingChronon;

impl Timestamp {
    #[cfg_attr(verus_keep_ghost, verus_verify)]
    pub const MIN: Self = Self(i64::MIN);
    #[cfg_attr(verus_keep_ghost, verus_verify)]
    pub const MAX: Self = Self(i64::MAX);
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default timestamp.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Timestamp {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0))]
    fn default() -> Self { Self(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum EpochError { InvalidNanos, Overflow }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Timestamp {
    /// The microsecond holding this instant, including fractions before the epoch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out == Err(EpochError::InvalidNanos)) == !(0 <= nanos < 1_000_000_000),
        (out == Err(EpochError::Overflow)) == (0 <= nanos < 1_000_000_000
            && !(i64::MIN <= seconds * 1_000_000 + nanos / 1_000 <= i64::MAX)),
        out matches Ok(at) ==> at.0 * 1_000 <= seconds * 1_000_000_000 + nanos < (at.0 + 1) * 1_000,
    ))]
    pub fn epoch_micros(seconds: i64, nanos: i32) -> Result<Self, EpochError> {
        if nanos < 0 || nanos >= 1_000_000_000 { return Err(EpochError::InvalidNanos); }
        let micros = (seconds as i128) * 1_000_000 + (nanos as u32 / 1_000) as i128;
        if micros < i64::MIN as i128 || micros > i64::MAX as i128 { return Err(EpochError::Overflow); }
        Ok(Self(micros as i64))
    }

    /// Whole seconds and a nonnegative nanosecond offset.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        0 <= out.1 < 1_000_000_000,
        self.0 * 1_000 == out.0 * 1_000_000_000 + out.1,
    ))]
    pub fn epoch_parts(self) -> (i64, i32) {
        // Count backwards from the last microsecond before the epoch so even i64::MIN fits.
        let distance = if self.0 < 0 { (-1 - self.0) as u64 } else { self.0 as u64 };
        let seconds = (distance / 1_000_000) as i64;
        let micros = (distance % 1_000_000) as i32;
        if self.0 < 0 { (-1 - seconds, (999_999 - micros) * 1_000) }
        else { (seconds, micros * 1_000) }
    }
}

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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.0 < i64::MAX ==> (out matches Ok(next) && next.0 == self.0 + 1),
        self.0 == i64::MAX ==> out is Err,
    ))]
    pub fn next(self) -> Result<Self, NoFollowingChronon> {
        self.following(|| NoFollowingChronon)
    }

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

    /// The microsecond before this one. The first one is the unbounded start and stays itself.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 > i64::MIN { self.0 - 1 } else { i64::MIN as int },
    ))]
    pub fn preceding_or_first(self) -> Self {
        if self.0 == i64::MIN { self } else { Self(self.0 - 1) }
    }

    /// `micros` after this instant, or none where the range holds no such instant. A claim with no end that can be told
    /// never lapses.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.0 + micros <= i64::MAX),
        out matches Some(at) ==> at.0 == self.0 + micros,
    ))]
    pub fn after_or_never(self, micros: u64) -> Option<Self> {
        let at = self.0 as i128 + micros as i128;
        if at > i64::MAX as i128 { None } else { Some(Self(at as i64)) }
    }

    /// `micros` after this instant, at the latest the last instant. For the time to look again, where too early only costs
    /// a look. A deadline that protects something is [`Self::after_or_never`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 + micros <= i64::MAX { self.0 + micros } else { i64::MAX as int },
    ))]
    pub fn after_at_the_latest(self, micros: u64) -> Self {
        let at = self.0 as i128 + micros as i128;
        if at > i64::MAX as i128 { Self(i64::MAX) } else { Self(at as i64) }
    }

    /// `micros` before this instant, or none where the range holds no such instant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (self.0 - micros >= i64::MIN),
        out matches Some(at) ==> at.0 == self.0 - micros,
    ))]
    pub fn before_or_never(self, micros: u64) -> Option<Self> {
        let at = self.0 as i128 - micros as i128;
        if at < i64::MIN as i128 { None } else { Some(Self(at as i64)) }
    }

    /// `micros` before this instant, at the earliest the first instant. The start of a window that looks back: what is
    /// kept can be older than asked, never younger.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == if self.0 - micros >= i64::MIN { self.0 - micros } else { i64::MIN as int },
    ))]
    pub fn before_at_the_earliest(self, micros: u64) -> Self {
        let at = self.0 as i128 - micros as i128;
        if at < i64::MIN as i128 { Self(i64::MIN) } else { Self(at as i64) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_timestamp_is_the_unix_epoch() {
        assert_eq!(Timestamp::default().epoch_parts(), (0, 0));
    }

    #[test]
    fn distance_covers_the_entire_signed_line() {
        assert_eq!(Timestamp::MIN.micros_until(Timestamp::MAX), u64::MAX);
        assert_eq!(Timestamp::MAX.micros_until(Timestamp::MIN), 0);
        assert_eq!(Timestamp::MIN.micros_until(Timestamp::MIN), 0);
        assert_eq!(Timestamp(-2).micros_until(Timestamp(1)), 3);
    }

    #[test]
    fn only_the_last_timestamp_has_none_after_it() {
        assert_eq!(Timestamp(-1).next().unwrap(), Timestamp(0));
        assert!(Timestamp::MAX.next().is_err());
        assert_eq!(Timestamp(-1).following(|| ()), Ok(Timestamp(0)));
        assert_eq!(Timestamp::MAX.following(|| ()), Err(()));
        assert_eq!(Timestamp(-1).following_or_last(), Timestamp(0));
        assert_eq!(Timestamp::MAX.following_or_last(), Timestamp::MAX);
    }

    #[test]
    fn the_caller_chooses_what_the_ends_of_time_answer() {
        let (first, last) = (Timestamp(i64::MIN), Timestamp(i64::MAX));
        assert_eq!((Timestamp(-2).after_or_never(5), last.after_or_never(0), last.after_or_never(1)), (Some(Timestamp(3)), Some(last), None));
        assert_eq!((first.after_or_never(u64::MAX), Timestamp(-2).after_at_the_latest(5)), (Some(last), Timestamp(3)));
        assert_eq!((last.after_at_the_latest(1), Timestamp(0).after_at_the_latest(u64::MAX)), (last, last));
        assert_eq!((last.before_or_never(u64::MAX), first.before_or_never(1)), (Some(first), None));
        assert_eq!((Timestamp(3).before_at_the_earliest(5), first.before_at_the_earliest(1)), (Timestamp(-2), first));
        assert_eq!((Timestamp(3).preceding_or_first(), first.preceding_or_first()), (Timestamp(2), first));
    }
}
