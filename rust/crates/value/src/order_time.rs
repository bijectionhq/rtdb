//! The time at which a client judges an expiry over an answer of the database.

use crate::timestamp::Timestamp;

/// The order time of the head that gave an answer: no batch of the history that head has applied is later, those that an
/// in-place restore took back included. An in-place restore does not lower it.
///
/// It is not the time of the data, which goes back with a restore, and it is not a keeper witness: a commit can be timed
/// ahead of true time, so nothing may be released or destroyed by it (`rtdb_domain::lapse`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderTime(Timestamp);

impl OrderTime {
    /// `time` is the order time of a head.
    pub const fn of_head(time: Timestamp) -> Self { Self(time) }

    pub const fn timestamp(self) -> Timestamp { self.0 }

    pub const fn as_micros(self) -> i64 { self.0.0 }
}
