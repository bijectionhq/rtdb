//! The database head’s internal clock for expiry checks.

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The order time of the head that gave an answer: no batch of the history that head has applied is later, those that an
/// in-place restore took back included. An in-place restore does not lower it.
///
/// It is not the time of the data, which goes back with a restore, and it is not a keeper witness: a commit can be timed
/// ahead of true time, so nothing may be released or destroyed by it (`rtdb_domain::lapse`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct OrderTime(Timestamp);

#[cfg(verus_keep_ghost)]
verus! {
    impl OrderTime {
        pub closed spec fn head_time(self) -> Timestamp { self.0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OrderTime {
    /// `time` is the order time of a head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.head_time() == time))]
    pub const fn of_head(time: Timestamp) -> Self { Self(time) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.head_time()))]
    pub const fn timestamp(self) -> Timestamp { self.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.head_time().0))]
    pub const fn as_micros(self) -> i64 { self.0.0 }
}
